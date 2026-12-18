"""PackageS3.ship failure handling and multi-slice gather pipeline tests.

S3Handler.upload_file returns None on success and False on an explicit failure.
PackageS3.ship must raise FailedToUploadPayload on an explicit False so the
gather stops before timestamps are persisted (otherwise later slices would
skip the already-gathered window on the next run).
"""

import datetime
import pathlib
import tarfile
import tempfile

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


def _fail_first_archive(mocker):
    """Make the first tarfile.open call fail; delegate the rest to the real tarfile module."""
    real_open = tarfile.open
    calls = {'count': 0}

    def flaky_open(*args, **kwargs):
        calls['count'] += 1
        if calls['count'] == 1:
            raise OSError('disk full')
        return real_open(*args, **kwargs)

    mocker.patch('metrics_utility.base.package.tarfile.open', side_effect=flaky_open)
    return calls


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


def test_sliced_gather_failure_removes_invocation_owned_paths_keeps_caller_files(collector, mocker, tmp_path):
    _mock_s3(mocker, False)
    save = mocker.patch.object(collector, '_save_last_gathered_entries')

    dest = tmp_path / 'gather'
    dest.mkdir()
    caller_file = dest / 'caller-notes.txt'
    caller_file.write_text('keep me')
    caller_tarball = tmp_path / 'preexisting-bundle.tar.gz'
    caller_tarball.write_text('keep me too')

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=3)

    with pytest.raises(FailedToUploadPayload):
        collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    # the invocation-owned staging directory (and the CSVs inside it) is removed ...
    assert not (dest / 'stage').exists()
    # ... the caller-provided dest itself and its unrelated files survive ...
    assert dest.exists()
    assert caller_file.read_text() == 'keep me'
    # ... and pre-existing tarballs next to dest survive
    assert caller_tarball.read_text() == 'keep me too'
    # ... but tarballs created by this invocation do not linger
    assert list(tmp_path.glob('*.tar.gz')) == [caller_tarball]
    # ... and timestamps were not persisted
    save.assert_not_called()
    assert collector.last_gathered_entries == {}


def test_retry_into_same_dest_after_failure_gather_succeeds(collector, mocker, tmp_path):
    upload = mocker.patch(
        'metrics_utility.automation_controller_billing.package.package_s3.S3Handler.upload_file',
        side_effect=[False, None, None, None],
    )
    save = mocker.patch.object(collector, '_save_last_gathered_entries')

    dest = tmp_path / 'gather'
    dest.mkdir()
    caller_file = dest / 'caller-notes.txt'
    caller_file.write_text('keep me')
    caller_csv = dest / 'caller.csv'
    caller_csv.write_text('not,ours')
    caller_tarball = tmp_path / 'preexisting-bundle.tar.gz'
    caller_tarball.write_text('keep me too')

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=3)

    # First attempt: the first slice fails to upload; no watermark is persisted.
    with pytest.raises(FailedToUploadPayload):
        collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    assert upload.call_count == 1
    save.assert_not_called()
    assert collector.last_gathered_entries == {}

    # Retry into the same dest: staging from the failed run is gone, so mkdir succeeds.
    tgz_files = collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    assert len(tgz_files) == 3
    assert upload.call_count == 4
    save.assert_called_once()
    assert save.call_args[0][0]['csv_one_day_slicing_1'] == until
    # caller-provided dest, files and pre-existing tarball survive a successful gather too
    assert dest.exists()
    assert caller_file.read_text() == 'keep me'
    assert caller_csv.read_text() == 'not,ours'
    assert caller_tarball.read_text() == 'keep me too'
    assert not (dest / 'stage').exists()
    assert list(tmp_path.glob('*.tar.gz')) == [caller_tarball]


def test_sliced_gather_first_slice_archive_failure_prevents_upload_and_timestamps(collector, mocker, tmp_path):
    upload = _mock_s3(mocker, None)
    save = mocker.patch.object(collector, '_save_last_gathered_entries')
    _fail_first_archive(mocker)

    dest = tmp_path / 'gather'
    dest.mkdir()
    caller_file = dest / 'caller-notes.txt'
    caller_file.write_text('keep me')
    caller_tarball = tmp_path / 'preexisting-bundle.tar.gz'
    caller_tarball.write_text('keep me too')

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=2)  # two one-day slices

    with pytest.raises(RuntimeError, match='Failed to create analytics archive'):
        collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    # the upload never happened ...
    upload.assert_not_called()
    # ... and no timestamps were persisted, so the window is re-gathered on retry
    save.assert_not_called()
    assert collector.last_gathered_entries == {}
    # the invocation-owned staging directory and tarballs are removed ...
    assert not (dest / 'stage').exists()
    assert list(tmp_path.glob('*.tar.gz')) == [caller_tarball]
    # ... but caller-provided dest, its files and pre-existing tarballs survive
    assert dest.exists()
    assert caller_file.read_text() == 'keep me'
    assert caller_tarball.read_text() == 'keep me too'


def test_retry_into_same_dest_after_archive_failure_gather_succeeds(collector, mocker, tmp_path):
    upload = _mock_s3(mocker, None)
    save = mocker.patch.object(collector, '_save_last_gathered_entries')
    _fail_first_archive(mocker)

    dest = tmp_path / 'gather'
    dest.mkdir()
    caller_file = dest / 'caller-notes.txt'
    caller_file.write_text('keep me')
    caller_csv = dest / 'caller.csv'
    caller_csv.write_text('not,ours')
    caller_tarball = tmp_path / 'preexisting-bundle.tar.gz'
    caller_tarball.write_text('keep me too')

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=2)  # two one-day slices

    # First attempt: the first slice fails to archive; no upload and no watermark.
    with pytest.raises(RuntimeError, match='Failed to create analytics archive'):
        collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    upload.assert_not_called()
    save.assert_not_called()
    assert collector.last_gathered_entries == {}

    # Retry into the same dest: the missed window is shipped now.
    tgz_files = collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    assert len(tgz_files) == 2
    assert upload.call_count == 2
    save.assert_called_once()
    assert save.call_args[0][0]['csv_one_day_slicing_1'] == until
    assert dest.exists()
    assert caller_file.read_text() == 'keep me'
    assert caller_csv.read_text() == 'not,ours'
    assert caller_tarball.read_text() == 'keep me too'
    assert not (dest / 'stage').exists()
    assert list(tmp_path.glob('*.tar.gz')) == [caller_tarball]


def test_sliced_gather_archive_failure_in_dry_run_does_not_abort(mocker, tmp_path):
    lock_mock = mocker.patch('metrics_utility.base.collector.lock')
    lock_mock.return_value.__enter__.return_value = True
    upload = _mock_s3(mocker, None)
    save = mocker.patch.object(AnalyticsCollector, '_save_last_gathered_entries')
    dry_run = S3AnalyticsCollector(
        collector_module=base.functional.collector_module4_slicing,
        collection_type=AnalyticsCollector.DRY_RUN,
    )
    mocker.patch('metrics_utility.base.package.tarfile.open', side_effect=OSError('disk full'))

    dest = tmp_path / 'gather'
    dest.mkdir()

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=2)

    # dry-run tolerates a failed archive: no exception, nothing shipped, no timestamps saved
    dry_run.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    upload.assert_not_called()
    save.assert_not_called()


def test_sliced_gather_failure_on_later_slice_removes_all_invocation_owned_paths(collector, mocker, tmp_path):
    upload = mocker.patch(
        'metrics_utility.automation_controller_billing.package.package_s3.S3Handler.upload_file',
        side_effect=[None, False, None],
    )
    save = mocker.patch.object(collector, '_save_last_gathered_entries')

    dest = tmp_path / 'gather'
    dest.mkdir()
    caller_file = dest / 'caller-notes.txt'
    caller_file.write_text('keep me')
    caller_tarball = tmp_path / 'preexisting-bundle.tar.gz'
    caller_tarball.write_text('keep me too')

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=3)

    with pytest.raises(FailedToUploadPayload):
        collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    assert upload.call_count == 2
    # nothing invocation-owned survives, even though an earlier slice shipped successfully
    assert not (dest / 'stage').exists()
    assert list(tmp_path.glob('*.tar.gz')) == [caller_tarball]
    assert caller_file.read_text() == 'keep me'
    save.assert_not_called()


def test_sliced_gather_failure_on_missing_preexisting_stage_keeps_it(collector, mocker, tmp_path):
    upload = _mock_s3(mocker, None)
    save = mocker.patch.object(collector, '_save_last_gathered_entries')

    dest = tmp_path / 'gather'
    dest.mkdir()
    preexisting_stage = dest / 'stage'
    preexisting_stage.mkdir()
    sentinel = preexisting_stage / 'not-ours.txt'
    sentinel.write_text('keep me')

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=3)

    # Setup fails because ``stage`` already exists; the pre-existing path must not be removed.
    with pytest.raises(FileExistsError):
        collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    upload.assert_not_called()
    save.assert_not_called()
    assert sentinel.read_text() == 'keep me'
    assert preexisting_stage.exists()


def test_sliced_gather_failure_without_dest_removes_invocation_temp_root(collector, mocker, tmp_path):
    _mock_s3(mocker, False)
    save = mocker.patch.object(collector, '_save_last_gathered_entries')

    created = []
    real_mkdtemp = tempfile.mkdtemp

    def spy_mkdtemp(*args, **kwargs):
        kwargs.setdefault('dir', tmp_path)
        path = real_mkdtemp(*args, **kwargs)
        created.append(path)
        return path

    mocker.patch('metrics_utility.base.collector.tempfile.mkdtemp', side_effect=spy_mkdtemp)

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=1)

    with pytest.raises(FailedToUploadPayload):
        collector.gather(subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    # the invocation-owned temp root and its tarballs are removed
    assert len(created) == 1
    assert not pathlib.Path(created[0]).exists()
    assert list(tmp_path.iterdir()) == []
    save.assert_not_called()


def test_sliced_gather_without_dest_removes_invocation_temp_root(collector, mocker, tmp_path):
    _mock_s3(mocker, None)
    save = mocker.patch.object(collector, '_save_last_gathered_entries')

    created = []
    real_mkdtemp = tempfile.mkdtemp

    def spy_mkdtemp(*args, **kwargs):
        kwargs.setdefault('dir', tmp_path)
        path = real_mkdtemp(*args, **kwargs)
        created.append(path)
        return path

    mocker.patch('metrics_utility.base.collector.tempfile.mkdtemp', side_effect=spy_mkdtemp)

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=1)

    tgz_files = collector.gather(subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    # the invocation-owned temp root is gone and its tarball was shipped-mode deleted
    assert len(created) == 1
    assert not pathlib.Path(created[0]).exists()
    assert tgz_files
    assert list(tmp_path.iterdir()) == []
    save.assert_called_once()


def test_sliced_gather_falsy_dest_treated_as_invocation_temp_root(collector, mocker, tmp_path):
    _mock_s3(mocker, None)
    save = mocker.patch.object(collector, '_save_last_gathered_entries')

    created = []
    real_mkdtemp = tempfile.mkdtemp

    def spy_mkdtemp(*args, **kwargs):
        kwargs.setdefault('dir', tmp_path)
        path = real_mkdtemp(*args, **kwargs)
        created.append(path)
        return path

    mocker.patch('metrics_utility.base.collector.tempfile.mkdtemp', side_effect=spy_mkdtemp)

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=1)

    # an empty dest is falsy, so this gather owns the mkdtemp root it made
    tgz_files = collector.gather(dest='', subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    assert len(created) == 1
    assert not pathlib.Path(created[0]).exists()
    assert tgz_files
    assert list(tmp_path.iterdir()) == []
    save.assert_called_once()


def test_ship_failure_cleanup_error_is_logged_and_upload_exception_preserved(collector, mocker, tmp_path):
    _mock_s3(mocker, False)
    save = mocker.patch.object(collector, '_save_last_gathered_entries')
    mocker.patch.object(collector, '_gather_cleanup', side_effect=OSError('boom'))
    mock_logger = mocker.patch('metrics_utility.base.collector.logger')

    dest = tmp_path / 'gather'
    dest.mkdir()

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=3)

    with pytest.raises(FailedToUploadPayload):
        collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    # the unexpected cleanup error was logged, not raised over the upload exception
    assert any('boom' in str(call) for call in mock_logger.error.call_args_list)
    save.assert_not_called()


def test_sliced_gather_success_cleanup_oserror_propagates(collector, mocker, tmp_path):
    upload = _mock_s3(mocker, None)
    save = mocker.patch.object(collector, '_save_last_gathered_entries')
    mocker.patch.object(collector, 'delete_tarballs', side_effect=OSError('boom'))

    dest = tmp_path / 'gather'
    dest.mkdir()

    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=3)

    # cleanup errors on the success path are surfaced, not silenced
    with pytest.raises(OSError):
        collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    assert upload.call_count == 3
    save.assert_called_once()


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
