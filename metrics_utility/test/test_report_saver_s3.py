"""Unit tests for the S3 report saver and the build_report save failure path."""

import json
import logging
import os
import subprocess
import sys
import threading

from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import Mock
from urllib.parse import parse_qs, unquote

import pandas as pd
import pytest

from metrics_utility.automation_controller_billing.report_saver.report_saver_s3 import ReportSaverS3
from metrics_utility.exceptions import FailedToSaveReport
from metrics_utility.management.commands.build_report import Command


@pytest.fixture
def s3_handler(monkeypatch):
    handler = Mock()
    monkeypatch.setattr(
        'metrics_utility.automation_controller_billing.report_saver.report_saver_s3.S3Handler',
        lambda **_: handler,
    )
    return handler


def make_spreadsheet(content=b'rendered-report'):
    spreadsheet = Mock()
    spreadsheet.save.side_effect = lambda path: Path(path).write_bytes(content)
    return spreadsheet


def make_saver():
    return ReportSaverS3({'report_spreadsheet_destination_path': 'reports/sample.ods'})


def test_save_success_returns_none_uploads_and_logs_sent(s3_handler, caplog):
    uploaded = {}

    def upload(path, destination):
        uploaded['destination'] = destination
        uploaded['bytes'] = Path(path).read_bytes()

    s3_handler.upload_file.side_effect = upload
    saver = make_saver()

    with caplog.at_level(logging.INFO, logger='metrics_utility.logger'):
        result = saver.save(make_spreadsheet())

    assert result is None
    assert uploaded == {'destination': 'reports/sample.ods', 'bytes': b'rendered-report'}
    assert 'Report sent into S3 bucket into path: reports/sample.ods' in caplog.text


def test_save_workbook_error_propagates_and_does_not_log_sent(s3_handler, caplog):
    saver = make_saver()
    spreadsheet = Mock()
    spreadsheet.save.side_effect = ValueError('cannot render workbook')

    with caplog.at_level(logging.INFO, logger='metrics_utility.logger'):
        with pytest.raises(ValueError, match='cannot render workbook'):
            saver.save(spreadsheet)

    s3_handler.upload_file.assert_not_called()
    assert 'Report sent' not in caplog.text


def test_save_upload_false_returns_false_and_does_not_log_sent(s3_handler, caplog):
    s3_handler.upload_file.return_value = False
    saver = make_saver()

    with caplog.at_level(logging.INFO, logger='metrics_utility.logger'):
        result = saver.save(make_spreadsheet())

    assert result is False
    assert 'Report sent' not in caplog.text


def test_save_upload_exception_propagates_and_does_not_log_sent(s3_handler, caplog):
    s3_handler.upload_file.side_effect = RuntimeError('connection refused')
    saver = make_saver()

    with caplog.at_level(logging.INFO, logger='metrics_utility.logger'):
        with pytest.raises(RuntimeError, match='connection refused'):
            saver.save(make_spreadsheet())

    assert 'Report sent' not in caplog.text


def fake_saver(save_return=None, save_exc=None):
    saver = Mock()
    saver.report_spreadsheet_destination_path = 'reports/out.xlsx'
    saver.report_exist.return_value = False
    if save_exc is not None:
        saver.save.side_effect = save_exc
    else:
        saver.save.return_value = save_return
    return saver


def patch_report_pipeline(monkeypatch, saver):
    import metrics_utility.management.commands.build_report as br

    monkeypatch.setattr(br, 'handle_env_validation', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(br, 'validate_build_params', lambda *_args, **_kwargs: (None, None))
    monkeypatch.setattr(br, 'ReportSaverFactory', lambda *_args, **_kwargs: Mock(create=Mock(return_value=saver)))
    dataframes = {'ccsp': pd.DataFrame({'x': [1]})}
    monkeypatch.setattr(br, 'ExtractorFactory', lambda *_args, **_kwargs: Mock(create=Mock(return_value=object())))
    monkeypatch.setattr(br, 'DataframeFactory', lambda *_args, **_kwargs: Mock(create=Mock(return_value=dataframes)))
    monkeypatch.setattr(br, 'DedupFactory', lambda *_args, **_kwargs: Mock(create=Mock(return_value=Mock(run=Mock(return_value=dataframes)))))
    report_engine = Mock(build_definition=Mock(return_value=object()))
    monkeypatch.setattr(br, 'ReportFactory', lambda *_args, **_kwargs: Mock(create=Mock(return_value=report_engine)))
    monkeypatch.setattr('metrics_utility.automation_controller_billing.report.renderers.xlsx.render', lambda _definition: Mock())


@pytest.fixture
def s3_env(monkeypatch, tmp_path):
    monkeypatch.setenv('METRICS_UTILITY_REPORT_TYPE', 'CCSP')
    monkeypatch.setenv('METRICS_UTILITY_SHIP_TARGET', 's3')
    monkeypatch.setenv('METRICS_UTILITY_SHIP_PATH', str(tmp_path))
    monkeypatch.setenv('METRICS_UTILITY_BUCKET_NAME', 'bucket')
    monkeypatch.setenv('METRICS_UTILITY_BUCKET_ENDPOINT', 'https://s3.example.com')
    monkeypatch.setenv('METRICS_UTILITY_BUCKET_ACCESS_KEY', 'test-access-key')
    monkeypatch.setenv('METRICS_UTILITY_BUCKET_SECRET_KEY', 'test-secret-key')
    return tmp_path


def test_build_report_succeeds_when_saver_saves(monkeypatch, s3_env, caplog):
    saver = fake_saver(save_return=None)
    patch_report_pipeline(monkeypatch, saver)

    with caplog.at_level(logging.INFO, logger='metrics_utility.logger'):
        Command().handle(month='2024-04', force=True, format='xlsx')

    saver.save.assert_called_once()
    assert 'Report generated into s3: reports/out.xlsx' in caplog.text


def test_build_report_false_save_fails_command(monkeypatch, s3_env, caplog):
    saver = fake_saver(save_return=False)
    patch_report_pipeline(monkeypatch, saver)

    with caplog.at_level(logging.INFO, logger='metrics_utility.logger'):
        with pytest.raises(FailedToSaveReport) as exc_info:
            Command().handle(month='2024-04', force=True, format='xlsx')

    assert 'reports/out.xlsx' in str(exc_info.value)
    assert 'Report generated' not in caplog.text


def test_build_report_raised_save_error_propagates(monkeypatch, s3_env, caplog):
    saver = fake_saver(save_exc=RuntimeError('boom'))
    patch_report_pipeline(monkeypatch, saver)

    with caplog.at_level(logging.INFO, logger='metrics_utility.logger'):
        with pytest.raises(RuntimeError, match='boom'):
            Command().handle(month='2024-04', force=True, format='xlsx')

    assert 'Report generated' not in caplog.text


class _FakeS3Handler(BaseHTTPRequestHandler):
    """Minimal fake S3: serves the test tarballs, lists them, rejects uploads with AccessDenied."""

    SHIP_PREFIX = 'test-data-ship'
    BUCKET = 'bucket'

    # key -> local Path, populated by the test before serving
    objects = {}

    # Keys of all PUT requests received (uploads rejected with AccessDenied), populated while serving
    put_keys = []

    LIST_TEMPLATE = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        '<Name>bucket</Name><Prefix></Prefix><KeyCount>{count}</KeyCount>'
        '<MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{contents}'
        '</ListBucketResult>'
    )
    ERROR_BODY = b'<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>'
    NO_SUCH_KEY_BODY = (
        b'<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>'
    )

    def do_GET(self):
        path, _, query = self.path.partition('?')
        if path == f'/{self.BUCKET}' or path == f'/{self.BUCKET}/':
            self._respond_list(parse_qs(query).get('prefix', [''])[0])
            return
        key = unquote(path.split('/', 2)[2]) if path.startswith(f'/{self.BUCKET}/') else ''
        local = self.objects.get(key)
        if local is None:
            self._respond(404, self.NO_SUCH_KEY_BODY)
            return
        body = local.read_bytes()
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_HEAD(self):
        path, _, _query = self.path.partition('?')
        key = unquote(path.split('/', 2)[2]) if path.startswith(f'/{self.BUCKET}/') else ''
        local = self.objects.get(key)
        if local is None:
            self.send_response(404)
            self.send_header('Content-Length', '0')
            self.end_headers()
            return
        self.send_response(200)
        self.send_header('Content-Length', str(local.stat().st_size))
        self.send_header('Accept-Ranges', 'bytes')
        self.send_header('ETag', '"fake"')
        self.end_headers()

    def do_PUT(self):
        length = int(self.headers.get('Content-Length') or 0)
        if length:
            self.rfile.read(length)
        path, _, _query = self.path.partition('?')
        key = unquote(path.split('/', 2)[2]) if path.startswith(f'/{self.BUCKET}/') else ''
        type(self).put_keys.append(key)
        self._respond(403, self.ERROR_BODY)

    def _respond_list(self, prefix):
        keys = sorted(key for key in self.objects if key.startswith(prefix))
        contents = ''.join(f'<Contents><Key>{key}</Key></Contents>' for key in keys)
        body = self.LIST_TEMPLATE.format(count=len(keys), contents=contents).encode()
        self._respond(200, body)

    def _respond(self, status, body):
        self.send_response(status)
        self.send_header('Content-Type', 'application/xml')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def test_build_report_s3_upload_failure_exits_nonzero_without_sent(tmp_path):
    """The real CLI exits non-zero when the S3 upload is rejected.

    A fake S3 endpoint serves the real test tarballs (so the report is
    built) but rejects the upload with AccessDenied. The command must fail
    through the standard failure path and must not claim the report was sent.
    """
    root = Path(__file__).resolve().parents[2]
    data_root = root / 'metrics_utility/test/test_data/data'
    _FakeS3Handler.objects = {
        f'{_FakeS3Handler.SHIP_PREFIX}/data/{path.relative_to(data_root).as_posix()}': path for path in data_root.rglob('*') if path.is_file()
    }
    _FakeS3Handler.put_keys = []

    server = HTTPServer(('127.0.0.1', 0), _FakeS3Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        snapshot_env = json.loads((root / 'metrics_utility/test/snapshot_tests/CCSP/data/CCSPv2/snapshot_def_2024-04.json').read_text())['env_vars']
        env = {
            'LANG': 'en_US.UTF-8',
            'PYTHONDONTWRITEBYTECODE': '1',
            'TZ': 'UTC',
            'PATH': os.environ.get('PATH', ''),
            # Keep boto3 from reading real credentials from HOME
            'HOME': str(tmp_path),
            'METRICS_UTILITY_REPORT_TYPE': snapshot_env['METRICS_UTILITY_REPORT_TYPE'],
            'METRICS_UTILITY_SHIP_TARGET': 's3',
            'METRICS_UTILITY_SHIP_PATH': _FakeS3Handler.SHIP_PREFIX,
            'METRICS_UTILITY_BUCKET_NAME': _FakeS3Handler.BUCKET,
            'METRICS_UTILITY_BUCKET_ENDPOINT': f'http://127.0.0.1:{server.server_address[1]}',
            'METRICS_UTILITY_BUCKET_REGION': 'us-east-1',
            'METRICS_UTILITY_BUCKET_ACCESS_KEY': 'test-access-key',
            'METRICS_UTILITY_BUCKET_SECRET_KEY': 'test-secret-key',
        }
        result = subprocess.run(
            [sys.executable, 'manage.py', 'build_report', '--month=2024-04', '--force'],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            timeout=900,
        )
    finally:
        server.shutdown()
        thread.join()
        server.server_close()

    expected_report_key = f'{_FakeS3Handler.SHIP_PREFIX}/reports/2024/04/{snapshot_env["METRICS_UTILITY_REPORT_TYPE"]}-2024-04.xlsx'

    assert result.returncode != 0
    # The upload itself must have been attempted against the exact workbook object key,
    # so an early failure before the PUT cannot make this test pass.
    assert _FakeS3Handler.put_keys
    assert expected_report_key in _FakeS3Handler.put_keys
    output = result.stdout + result.stderr
    assert 'Report sent into S3 bucket' not in output
    assert 'test-secret-key' not in output
