"""PackageS3.ship failure handling and multi-slice gather pipeline tests.

S3Handler.upload_file returns None on success and False on an explicit failure.
PackageS3.ship must raise FailedToUploadPayload on an explicit False so the
gather stops before timestamps are persisted (otherwise later slices would
skip the already-gathered window on the next run).
"""

import datetime

from unittest.mock import ANY

import pytest

from django.utils.timezone import now, timedelta

import base.functional.collector_module4_slicing

from base.classes.analytics_collector import AnalyticsCollector
from metrics_utility.automation_controller_billing.package.package_s3 import PackageS3
from metrics_utility.exceptions import FailedToUploadPayload


class S3AnalyticsCollector(AnalyticsCollector):
    """AnalyticsCollector that ships via PackageS3."""

    @staticmethod
    def _package_class():
        return PackageS3


@pytest.fixture
def collector(mocker):
    # Stub the PostgreSQL advisory lock so the pipeline runs without a database;
    # timestamps are still exercised via _save_last_gathered_entries mocks.
    lock_mock = mocker.patch('metrics_utility.base.collector.lock')
    lock_mock.return_value.__enter__.return_value = True
    collector = S3AnalyticsCollector(
        collector_module=base.functional.collector_module4_slicing,
        collection_type=AnalyticsCollector.MANUAL_COLLECTION,
    )
    collector.billing_provider_params = {'ship_path': 'test-prefix'}
    return collector


@pytest.fixture
def package(tmp_path):
    collector = S3AnalyticsCollector(
        collector_module=base.functional.collector_module4_slicing,
        collection_type=AnalyticsCollector.DRY_RUN,
    )
    collector.last_gathered_entries = {}
    collector.billing_provider_params = {'ship_path': 'test-prefix'}
    package = PackageS3(collector)
    tar = tmp_path / 'pkg.tar.gz'
    tar.touch()
    package.tar_path = str(tar)
    since = datetime.datetime(2024, 1, 1, tzinfo=datetime.UTC)
    until = datetime.datetime(2024, 1, 2, tzinfo=datetime.UTC)
    package.collections = [type('FakeCollection', (), {'since': since, 'until': until})()]
    return package


def _mock_s3(mocker, upload_return):
    return mocker.patch(
        'metrics_utility.automation_controller_billing.package.package_s3.S3Handler.upload_file',
        return_value=upload_return,
    )


def test_ship_success_returns_true(package, mocker):
    upload = _mock_s3(mocker, None)

    assert package.ship() is True
    assert package.shipping_successful is True
    upload.assert_called_once_with(package.tar_path, object_name=ANY)


def test_ship_explicit_false_raises_and_never_marks_success(package, mocker):
    _mock_s3(mocker, False)

    with pytest.raises(FailedToUploadPayload):
        package.ship()

    assert package.shipping_successful is False
    # A failed package must not contribute timestamps to the update dict.
    updates = {'keys': {}, 'locked': set()}
    package.update_last_gathered_entries(updates)
    assert updates['keys'] == {}


def test_ship_not_configured_returns_false_without_upload(package, mocker):
    upload = _mock_s3(mocker, None)
    package.tar_path = None

    assert package.ship() is False
    assert package.shipping_successful is False
    upload.assert_not_called()


def test_sliced_gather_success_persists_timestamps(collector, mocker, tmp_path):
    upload = _mock_s3(mocker, None)
    save = mocker.patch.object(collector, '_save_last_gathered_entries')

    dest = tmp_path / 'gather'
    dest.mkdir()

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=3)

    tgz_files = collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    assert len(tgz_files) == 3
    assert upload.call_count == 3
    save.assert_called_once()
    assert save.call_args[0][0]['csv_one_day_slicing_1'] == until


def test_sliced_gather_failure_stops_pipeline_and_skips_timestamps(collector, mocker, tmp_path):
    upload = _mock_s3(mocker, False)
    save = mocker.patch.object(collector, '_save_last_gathered_entries')

    dest = tmp_path / 'gather'
    dest.mkdir()

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=3)

    with pytest.raises(FailedToUploadPayload):
        collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    # Gather stopped at the first failing slice; later slices were not shipped ...
    assert upload.call_count == 1
    # ... and timestamps were not persisted, so the next run re-gathers the window.
    save.assert_not_called()
    assert collector.last_gathered_entries == {}


def test_sliced_gather_failure_on_later_slice_does_not_persist_timestamps(collector, mocker, tmp_path):
    upload = mocker.patch(
        'metrics_utility.automation_controller_billing.package.package_s3.S3Handler.upload_file',
        side_effect=[None, False, None],
    )
    save = mocker.patch.object(collector, '_save_last_gathered_entries')

    dest = tmp_path / 'gather'
    dest.mkdir()

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=3)

    with pytest.raises(FailedToUploadPayload):
        collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    # First slice shipped, second failed; the third was never attempted.
    assert upload.call_count == 2
    save.assert_not_called()
    assert collector.last_gathered_entries == {}
