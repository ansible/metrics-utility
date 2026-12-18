import datetime
import io
import pathlib
import tarfile

import pytest

from metrics_utility.base import Collector, Package


@pytest.fixture
def package(tmp_path):
    collector = Collector()
    collector.last_gathered_entries = {}
    package = Package(collector)
    package.tar_path = tmp_path / 'collection.tar.gz'
    package.tar_path.touch()
    return package


@pytest.mark.parametrize(
    ('missing', 'error'),
    [
        ('get_s3_configured', 'S3 configuration is not set'),
        ('_get_rh_user', 'aws_access_key_id is not set'),
        ('_get_rh_password', 'aws_secret_access_key is not set'),
        ('_get_rh_region', 'aws_region is not set'),
        ('_get_rh_bucket', 'aws_bucket is not set'),
        (None, None),
    ],
)
def test_s3_shipping_requires_each_setting(package, mocker, caplog, missing, error):
    mocker.patch.object(package, 'shipping_auth_mode', return_value=Package.SHIPPING_AUTH_S3_USERPASS)
    for getter in ('get_s3_configured', '_get_rh_user', '_get_rh_password', '_get_rh_region', '_get_rh_bucket'):
        mocker.patch.object(package, getter, return_value=getter != missing)

    assert package.is_shipping_configured() is (missing is None)
    assert caplog.messages == ([error] if error else [])


def test_certificate_shipping_does_not_require_s3_settings(package, mocker):
    mocker.patch.object(package, 'shipping_auth_mode', return_value=Package.SHIPPING_AUTH_CERTIFICATES)

    assert package.is_shipping_configured() is True


GATHER_UNTIL = datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.UTC)


class _FakeCollection:
    """Minimal collection stub for make_tgz; writes one tar member."""

    def __init__(self, key):
        self.key = key
        self.version = '1.0'
        self.filename = f'{key}.json'
        self.since = None
        self.until = None
        self.gathering_started_at = GATHER_UNTIL
        self.gathering_finished_at = GATHER_UNTIL
        self.gathering_successful = True

    def is_empty(self):
        return False

    def add_to_tar(self, tar):
        buf = b'data'
        info = tarfile.TarInfo(f'./{self.filename}')
        info.size = len(buf)
        info.mtime = 0
        tar.addfile(info, io.BytesIO(buf))

    def data_size(self):
        return 4

    def cleanup(self):
        pass


def _make_tgz_package(tmp_path, collections, collection_type=Collector.DRY_RUN):
    collector = Collector(collection_type=collection_type)
    inv_root = tmp_path / 'inv'
    inv_root.mkdir()
    stage = inv_root / 'stage'
    stage.mkdir()
    collector.tmp_dir = inv_root  # tarballs are written to tmp_path (tmp_dir.parent)
    collector.gather_dir = stage
    collector.gather_since = None
    collector.gather_until = GATHER_UNTIL
    collector.last_gather = None
    collector.last_gathered_entries = {}
    collector.last_gathered_entry_for = lambda key: None
    collector.collections = {'config': None}
    package = Package(collector)
    package.collections = collections
    return package


def test_make_tgz_names_archive_after_last_collection(tmp_path):
    package = _make_tgz_package(tmp_path, [_FakeCollection('first'), _FakeCollection('last')])

    assert package.make_tgz() is True

    result = pathlib.Path(package.tar_path)
    assert result == tmp_path / f'{package._tarname_base()}-0-last.tar.gz'
    assert not list(tmp_path.glob('*-unknown.tar.gz'))
    with tarfile.open(result, 'r:gz') as tar:
        assert './last.json' in tar.getnames()


def test_make_tgz_falls_back_to_unknown_basename_without_collections(tmp_path):
    package = _make_tgz_package(tmp_path, [])

    assert package.make_tgz() is True

    assert pathlib.Path(package.tar_path) == tmp_path / f'{package._tarname_base()}-0-unknown.tar.gz'


def test_make_tgz_retries_next_index_on_exact_name_collision(tmp_path):
    package = _make_tgz_package(tmp_path, [_FakeCollection('rollup')])
    base = package._tarname_base()
    # Gap in indices: len(glob) == 2 derives an index that collides with the -2 sentinel.
    gap_sentinel = tmp_path / f'{base}-0-rollup.tar.gz'
    sentinel = tmp_path / f'{base}-2-rollup.tar.gz'
    gap_sentinel.write_bytes(b'sentinel-0')
    sentinel.write_bytes(b'sentinel-2')

    assert package.make_tgz() is True

    assert pathlib.Path(package.tar_path) == tmp_path / f'{base}-3-rollup.tar.gz'
    assert sentinel.read_bytes() == b'sentinel-2'
    assert gap_sentinel.read_bytes() == b'sentinel-0'


def test_make_tgz_on_construction_error_removes_only_invocation_owned_archive(tmp_path, monkeypatch):
    package = _make_tgz_package(tmp_path, [_FakeCollection('rollup')])
    base = package._tarname_base()
    gap_sentinel = tmp_path / f'{base}-0-rollup.tar.gz'
    sentinel = tmp_path / f'{base}-2-rollup.tar.gz'
    gap_sentinel.write_bytes(b'sentinel-0')
    sentinel.write_bytes(b'sentinel-2')

    def fail_construction(tar):
        raise RuntimeError('disk full')

    monkeypatch.setattr(package, '_manifest_to_tar', fail_construction)

    assert package.make_tgz() is False

    # the exclusive-create retry landed on the next index; its partial archive is
    # invocation-owned and must be removed, while the pre-existing sentinels survive
    assert not (tmp_path / f'{base}-3-rollup.tar.gz').exists()
    assert sentinel.read_bytes() == b'sentinel-2'
    assert gap_sentinel.read_bytes() == b'sentinel-0'
    assert package.tar_path is None
    assert not list(tmp_path.glob(f'{base}-*-unknown.tar.gz'))


def test_make_tgz_returns_false_when_archive_naming_fails(tmp_path, monkeypatch, caplog):
    package = _make_tgz_package(tmp_path, [_FakeCollection('rollup')])
    sentinel = tmp_path / 'pre-existing.tar.gz'
    sentinel.write_bytes(b'sentinel')

    def fail_naming():
        raise RuntimeError('timestamp unavailable')

    monkeypatch.setattr(package, '_tarname_base', fail_naming)

    assert package.make_tgz() is False

    assert package.tar_path is None
    assert sentinel.read_bytes() == b'sentinel'
    assert list(tmp_path.glob('analytics-*.tar.gz')) == []
    assert any('Failed to write analytics archive file' in message for message in caplog.messages)


def test_make_tgz_returns_false_on_exclusive_open_permission_error(tmp_path, monkeypatch, caplog):
    package = _make_tgz_package(tmp_path, [_FakeCollection('rollup')])
    base = package._tarname_base()
    sentinel = tmp_path / f'{base}-0-rollup.tar.gz'
    sentinel.write_bytes(b'sentinel-0')

    def fail_open(*args, **kwargs):
        raise PermissionError('exclusive open denied')

    monkeypatch.setattr('metrics_utility.base.package.tarfile.open', fail_open)

    assert package.make_tgz() is False

    assert package.tar_path is None
    assert sentinel.read_bytes() == b'sentinel-0'
    # open failed before creating the file; no partial archive is left behind
    assert not (tmp_path / f'{base}-1-rollup.tar.gz').exists()
    assert any('Failed to write analytics archive file' in message for message in caplog.messages)


def test_make_tgz_keeps_partial_archive_and_logs_when_unlink_fails(tmp_path, monkeypatch, caplog):
    package = _make_tgz_package(tmp_path, [_FakeCollection('rollup')])
    base = package._tarname_base()
    gap_sentinel = tmp_path / f'{base}-0-rollup.tar.gz'
    sentinel = tmp_path / f'{base}-2-rollup.tar.gz'
    gap_sentinel.write_bytes(b'sentinel-0')
    sentinel.write_bytes(b'sentinel-2')

    def fail_manifest(tar):
        raise RuntimeError('disk full')

    monkeypatch.setattr(package, '_manifest_to_tar', fail_manifest)

    real_unlink = pathlib.Path.unlink

    def fail_unlink(self, *args, **kwargs):
        if self.name == f'{base}-3-rollup.tar.gz':
            raise OSError('unlink denied')
        return real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(pathlib.Path, 'unlink', fail_unlink)

    assert package.make_tgz() is False

    # the invocation-owned partial archive could not be removed and is left in place
    assert (tmp_path / f'{base}-3-rollup.tar.gz').exists()
    assert sentinel.read_bytes() == b'sentinel-2'
    assert gap_sentinel.read_bytes() == b'sentinel-0'
    assert package.tar_path is None
    assert any('Failed to remove incomplete analytics archive' in message for message in caplog.messages)


@pytest.mark.parametrize('fail_at', ['collection', 'data_collection_status', 'manifest'])
def test_make_tgz_returns_false_when_add_to_tar_fails(tmp_path, monkeypatch, caplog, fail_at):
    collection = _FakeCollection('rollup')
    package = _make_tgz_package(tmp_path, [collection])

    def fail_add_to_tar(*args, **kwargs):
        raise RuntimeError('disk full')

    if fail_at == 'collection':
        monkeypatch.setattr(collection, 'add_to_tar', fail_add_to_tar)
    elif fail_at == 'data_collection_status':
        monkeypatch.setattr(package.data_collection_status, 'add_to_tar', fail_add_to_tar)
    else:
        monkeypatch.setattr(package.manifest, 'add_to_tar', fail_add_to_tar)

    assert package.make_tgz() is False

    assert package.tar_path is None
    assert list(tmp_path.glob('analytics-*.tar.gz')) == []
    assert any('Failed to write analytics archive file' in message for message in caplog.messages)


def test_make_tgz_fails_when_config_is_missing_and_collector_ships(tmp_path, caplog):
    package = _make_tgz_package(tmp_path, [_FakeCollection('rollup')], collection_type=Collector.MANUAL_COLLECTION)
    assert package.collector.ship is True

    assert package.make_tgz() is False

    assert package.tar_path is None
    assert list(tmp_path.glob('analytics-*.tar.gz')) == []
    assert any("'config' collector data is missing" in message for message in caplog.messages)


def test_make_tgz_tolerates_missing_config_when_collector_does_not_ship(tmp_path, caplog):
    package = _make_tgz_package(tmp_path, [_FakeCollection('rollup')], collection_type=Collector.DRY_RUN)
    assert package.collector.ship is False

    assert package.make_tgz() is True

    assert pathlib.Path(package.tar_path).exists()
    assert any("'config' collector data is missing" in message for message in caplog.messages)
