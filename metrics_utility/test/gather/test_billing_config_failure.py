"""Billing: a failing config collector aborts the gather before shipping.

Instead of ``json.loads(None)`` the billing gather must stop at the config collection:
no shipping, no last-gathered timestamp advancement, a fixed abort log (the underlying
diagnostic is logged by Collection.gather), and removal of the staging created by the
invocation — a caller-supplied dest directory and its unrelated files are never deleted.
"""

import logging
import os
import tempfile
import types

from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest

from metrics_utility.automation_controller_billing.collector import Collector
from metrics_utility.base import CollectionJSON, register
from metrics_utility.base.collector import Collector as BaseCollector


SECRET = 'bucket-secret-key-that-must-not-leak'
DIAGNOSTIC = 'conf_setting query failed: connection refused'
SPY_CALLS = []


@register('config', '2.0', format='json', config=True)
def _failing_config(since, until, output):
    raise RuntimeError(DIAGNOSTIC)


@register('spy_json', '1.0', format='json')
def _spy_json(since, until, output):
    SPY_CALLS.append('spy_json')
    return {'ok': True}


def _fake_module():
    module = types.ModuleType('fake_billing_collectors')
    module.failing_config = _failing_config
    module.spy_json = _spy_json
    return module


def _billing_params():
    return {'ship_path': 'metrics-utility/shipped_data', 'bucket_secret_key': SECRET}


def _make_unit_collector():
    collector = Collector(ship_target='s3', billing_provider_params=_billing_params())
    collector.last_gathered_entries = {}
    collector.gather_dir = None
    collector.gather_until = datetime.now(UTC)
    collector.gather_since = collector.gather_until - timedelta(days=1)
    collector.collections['config'] = CollectionJSON(collector, _failing_config)
    return collector


def _full_gather_collector():
    return Collector(
        collector_module=_fake_module(),
        collection_type=BaseCollector.SCHEDULED_COLLECTION,
        ship_target='s3',
        billing_provider_params=_billing_params(),
    )


def _gather_with_mocks(collector, caplog, **kwargs):
    with (
        patch('metrics_utility.automation_controller_billing.collector.lock') as lock,
        patch.object(collector, '_load_last_gathered_entries', return_value={}),
        patch.object(collector, '_process_packages') as process_packages,
        patch.object(collector, '_gather_finalize') as finalize,
        caplog.at_level(logging.DEBUG, logger='metrics_utility.logger'),
    ):
        lock.return_value.__enter__.return_value = True
        result = collector.gather(**kwargs)
    return result, process_packages, finalize


@pytest.fixture
def unit_collector():
    return _make_unit_collector()


class TestFailingConfigCollector:
    def test_gather_config_returns_false_instead_of_raising(self, unit_collector, caplog):
        with caplog.at_level(logging.DEBUG, logger='metrics_utility.logger'):
            assert unit_collector._gather_config() is False

        config = unit_collector.collections['config']
        assert config.gathering_successful is False
        assert config.data is None

    def test_abort_log_is_fixed_and_base_logs_the_diagnostic(self, unit_collector, caplog):
        with caplog.at_level(logging.DEBUG, logger='metrics_utility.logger'):
            unit_collector._gather_config()

        messages = [record.getMessage() for record in caplog.records]
        abort = next(m for m in messages if 'could not be gathered' in m)
        assert 'config.json' in abort
        assert 'preceding error' in abort
        # the billing log must not repeat the exception message; Collection.gather already did
        assert DIAGNOSTIC not in abort
        assert any(DIAGNOSTIC in m for m in messages)

    def test_credentials_never_appear_in_logs(self, unit_collector, caplog):
        with caplog.at_level(logging.DEBUG, logger='metrics_utility.logger'):
            unit_collector._gather_config()

        assert SECRET not in caplog.text

    def test_full_gather_aborts_and_keeps_caller_dest(self, tmp_path, caplog):
        SPY_CALLS.clear()
        dest = tmp_path / 'gather'
        dest.mkdir()
        sentinel = dest / 'sentinel.txt'
        sentinel.write_text('keep me')

        collector = _full_gather_collector()
        result, process_packages, finalize = _gather_with_mocks(collector, caplog, dest=str(dest))

        assert result is None
        process_packages.assert_not_called()
        finalize.assert_not_called()
        # the failing config aborts the pipeline before other collectors are gathered
        assert SPY_CALLS == []
        assert collector.packages == {}
        # timestamps were not advanced
        assert collector.last_gathered_entries == {}
        # the caller-supplied dest and its unrelated files survive; only our staging dir is gone
        assert sentinel.read_text() == 'keep me'
        assert not (dest / 'stage').exists()

        messages = [record.getMessage() for record in caplog.records]
        assert any(DIAGNOSTIC in m for m in messages)
        assert any('could not be gathered' in m for m in messages)
        assert SECRET not in caplog.text

    def test_full_gather_removes_invocation_owned_temp_dir(self, tmp_path, caplog):
        SPY_CALLS.clear()
        created = []
        real_mkdtemp = tempfile.mkdtemp

        def spy_mkdtemp(*args, **kwargs):
            kwargs.setdefault('dir', tmp_path)
            path = real_mkdtemp(*args, **kwargs)
            created.append(path)
            return path

        collector = _full_gather_collector()
        with patch('metrics_utility.base.collector.tempfile.mkdtemp', side_effect=spy_mkdtemp):
            result, process_packages, finalize = _gather_with_mocks(collector, caplog)

        assert result is None
        process_packages.assert_not_called()
        finalize.assert_not_called()
        assert len(created) == 1
        assert not os.path.exists(created[0])


class TestCleanupFailedGather:
    """An abort before staging exists must leave nothing behind and never raise."""

    def test_cleanup_is_noop_when_temp_dir_was_never_created(self, unit_collector):
        unit_collector.tmp_dir = None
        with patch('metrics_utility.automation_controller_billing.collector.shutil.rmtree') as rmtree:
            unit_collector._cleanup_failed_gather(None)
        rmtree.assert_not_called()

    def test_cleanup_leaves_caller_dest_alone_when_staging_was_never_created(self, unit_collector, tmp_path):
        dest = tmp_path / 'gather'
        dest.mkdir()
        sentinel = dest / 'sentinel.txt'
        sentinel.write_text('keep me')

        unit_collector.gather_dir = None
        with patch('metrics_utility.automation_controller_billing.collector.shutil.rmtree') as rmtree:
            unit_collector._cleanup_failed_gather(str(dest))
        rmtree.assert_not_called()
        assert sentinel.read_text() == 'keep me'


class TestUnusableConfigPayload:
    # super()._gather_config() re-runs the collector, so stub it to preserve the staged state
    def test_undecodable_payload_returns_false_without_logging_raw_data(self, unit_collector, caplog):
        config = unit_collector.collections['config']
        config.gathering_successful = True
        config.data = '{"bucket_secret_key": "' + SECRET + '"'  # truncated JSON containing the secret

        with patch.object(config, 'gather'), caplog.at_level(logging.DEBUG, logger='metrics_utility.logger'):
            assert unit_collector._gather_config() is False

        assert 'could not be decoded' in caplog.text
        assert SECRET not in caplog.text

    def test_non_object_payload_returns_false(self, unit_collector, caplog):
        config = unit_collector.collections['config']
        config.gathering_successful = True
        config.data = '[1, 2]'

        with patch.object(config, 'gather'), caplog.at_level(logging.DEBUG, logger='metrics_utility.logger'):
            assert unit_collector._gather_config() is False

        assert 'did not decode to an object' in caplog.text
