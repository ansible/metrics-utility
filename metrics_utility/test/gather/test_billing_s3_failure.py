"""Billing override: an S3 upload failure cleans invocation-owned paths only.

The billing ``Collector.gather`` does not wrap the pipeline in a try, so the
failure cleanup lives in the shared ``_process_package``; these tests pin the
billing path end-to-end: a failed upload leaves no staging, CSVs or tarballs
behind, keeps caller-provided dest contents and pre-existing tarballs, and a
retry into the same dest gathers successfully.
"""

import base.functional.collector_module4_slicing
import pytest

from django.utils.timezone import now, timedelta

from metrics_utility.automation_controller_billing.collector import Collector
from metrics_utility.base.collector import Collector as BaseCollector
from metrics_utility.exceptions import FailedToUploadPayload


LOCK = 'metrics_utility.automation_controller_billing.collector.lock'
GET_ENTRIES = 'metrics_utility.automation_controller_billing.collector.get_last_entries_from_db'
UPLOAD = 'metrics_utility.automation_controller_billing.package.package_s3.S3Handler.upload_file'


def _make_collector():
    return Collector(
        collector_module=base.functional.collector_module4_slicing,
        collection_type=BaseCollector.MANUAL_COLLECTION,
        ship_target='s3',
        billing_provider_params={'ship_path': 'test-prefix'},
    )


def _patched(mocker):
    lock = mocker.patch(LOCK)
    lock.return_value.__enter__.return_value = True
    entries = mocker.patch(GET_ENTRIES, return_value={})
    save = mocker.patch.object(Collector, '_save_last_gathered_entries')
    return lock, entries, save


def _window():
    until = now().replace(hour=0, minute=0, second=0, microsecond=0)
    return until - timedelta(days=3), until


def test_s3_upload_failure_cleans_invocation_owned_paths_only(mocker, tmp_path):
    upload = mocker.patch(UPLOAD, return_value=False)
    _, entries, save = _patched(mocker)
    collector = _make_collector()

    dest = tmp_path / 'gather'
    dest.mkdir()
    caller_file = dest / 'caller-notes.txt'
    caller_file.write_text('keep me')
    caller_tarball = tmp_path / 'preexisting-bundle.tar.gz'
    caller_tarball.write_text('keep me too')

    since, until = _window()
    with pytest.raises(FailedToUploadPayload):
        collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    assert upload.call_count == 1
    # no invocation-owned paths linger: stage (with CSVs) and invocation tarballs are gone
    assert not (dest / 'stage').exists()
    assert list(tmp_path.glob('*.tar.gz')) == [caller_tarball]
    # caller-provided dest and pre-existing files survive
    assert dest.exists()
    assert caller_file.read_text() == 'keep me'
    assert caller_tarball.read_text() == 'keep me too'
    # no watermark was persisted
    save.assert_not_called()
    assert entries.call_count >= 1


def test_retry_into_same_dest_after_failure_gather_succeeds(mocker, tmp_path):
    upload = mocker.patch(UPLOAD, side_effect=[False, None, None, None])
    _, _, save = _patched(mocker)
    collector = _make_collector()

    dest = tmp_path / 'gather'
    dest.mkdir()
    caller_file = dest / 'caller-notes.txt'
    caller_file.write_text('keep me')
    caller_tarball = tmp_path / 'preexisting-bundle.tar.gz'
    caller_tarball.write_text('keep me too')

    since, until = _window()
    with pytest.raises(FailedToUploadPayload):
        collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)
    save.assert_not_called()

    result = collector.gather(dest=str(dest), subset=['config', 'csv_one_day_slicing_1'], since=since, until=until)

    assert len(result) == 3
    assert upload.call_count == 4
    save.assert_called_once()
    assert save.call_args[0][0]['csv_one_day_slicing_1'] == until
    assert caller_file.read_text() == 'keep me'
    assert caller_tarball.read_text() == 'keep me too'
    assert dest.exists()
    assert not (dest / 'stage').exists()
    assert list(tmp_path.glob('*.tar.gz')) == [caller_tarball]
