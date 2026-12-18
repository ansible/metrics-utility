from argparse import ArgumentParser

import pytest

from metrics_utility.exceptions import (
    BadParameter,
    BadShipTarget,
)
from metrics_utility.management.commands.gather_automation_controller_billing_data import Command
from metrics_utility.management_utility import ManagementUtility


@pytest.fixture
def command_instance():
    return Command()


@pytest.fixture
def parser():
    return ArgumentParser()


def test_add_arguments_adds_expected_arguments(parser):
    cmd = Command()
    cmd.add_arguments(parser)
    args = [a.dest for a in parser._actions]
    expected_args = ['dry-run', 'ship', 'since', 'until']
    for arg in expected_args:
        assert arg in args


def test_command_help(capsys):
    """
    Ensure that --help prints help text and exits cleanly.
    """
    from argparse import ArgumentParser

    from metrics_utility.management.commands.gather_automation_controller_billing_data import (
        Command,
    )

    parser = ArgumentParser(prog='gather_automation_controller_billing_data', add_help=True)
    cmd = Command()
    cmd.add_arguments(parser)
    with pytest.raises(SystemExit) as e:
        parser.parse_args(['--help'])
    out = capsys.readouterr().out
    assert 'usage:' in out
    assert '--dry-run' in out
    assert '--ship' in out
    assert '--since' in out
    assert '--until' in out
    assert e.value.code == 0


def test_handle_ship_and_dry_run_conflict_raises_before_setup(monkeypatch, command_instance):
    """Conflicting --ship/--dry-run must fail fast, before any env/collector setup happens."""
    setup_calls = []
    monkeypatch.setattr(
        'metrics_utility.management.commands.gather_automation_controller_billing_data.handle_env_validation',
        lambda x: setup_calls.append('handle_env_validation'),
    )
    monkeypatch.setattr(
        'metrics_utility.management.commands.gather_automation_controller_billing_data.Collector',
        lambda *a, **kw: setup_calls.append('Collector'),
    )
    monkeypatch.setattr(
        Command,
        '_handle_ship_target',
        lambda self, ship_target: setup_calls.append('_handle_ship_target'),
    )

    with pytest.raises(BadParameter) as excinfo:
        command_instance.handle(**{'ship': True, 'dry-run': True})

    assert '--ship' in excinfo.value.name
    assert '--dry-run' in excinfo.value.name
    assert setup_calls == []


def test_run_subcommand_metrics_exception_logs_error_and_exits(monkeypatch):
    """A MetricsException from the command reaches the wrapper as a clean CLI error (exit 1)."""
    errors = []
    monkeypatch.setattr('metrics_utility.management_utility.logger.error', lambda msg: errors.append(msg))

    argv = ['metrics-utility', 'gather_automation_controller_billing_data', '--ship', '--dry-run']
    utility = ManagementUtility(argv)

    with pytest.raises(SystemExit) as excinfo:
        utility.run_subcommand('gather_automation_controller_billing_data', argv)

    assert excinfo.value.code == 1
    assert len(errors) == 1
    assert '--ship' in errors[0]
    assert '--dry-run' in errors[0]


def test_run_subcommand_unexpected_exception_logs_and_exits(monkeypatch):
    """A non-MetricsException from the command reaches the wrapper as a generic error (exit 1)."""
    exceptions = []
    monkeypatch.setattr('metrics_utility.management_utility.logger.exception', lambda msg: exceptions.append(msg))

    class FakeCommand:
        def run_from_argv(self, argv):
            raise RuntimeError('boom')

    monkeypatch.setattr(ManagementUtility, 'fetch_command', lambda self, subcommand: FakeCommand())

    argv = ['metrics-utility', 'gather_automation_controller_billing_data']
    utility = ManagementUtility(argv)

    with pytest.raises(SystemExit) as excinfo:
        utility.run_subcommand('gather_automation_controller_billing_data', argv)

    assert excinfo.value.code == 1
    assert len(exceptions) == 1


def test_handle_ship_target_crc(monkeypatch, command_instance):
    handle_not_s3 = 'metrics_utility.management.commands.gather_automation_controller_billing_data.handle_not_s3'
    handle_crc_ship_target = 'metrics_utility.management.commands.gather_automation_controller_billing_data.handle_crc_ship_target'
    monkeypatch.setattr(handle_not_s3, lambda: None)
    monkeypatch.setattr(handle_crc_ship_target, lambda: {'ship_path': 'crc'})
    assert command_instance._handle_ship_target('crc') == {'ship_path': 'crc'}


def test_handle_ship_target_directory(monkeypatch, command_instance):
    handle_not_crc = 'metrics_utility.management.commands.gather_automation_controller_billing_data.handle_not_crc'
    handle_not_s3 = 'metrics_utility.management.commands.gather_automation_controller_billing_data.handle_not_s3'
    handle_directory_ship_target = 'metrics_utility.management.commands.gather_automation_controller_billing_data.handle_directory_ship_target'
    monkeypatch.setattr(handle_not_crc, lambda: None)
    monkeypatch.setattr(handle_not_s3, lambda: None)
    monkeypatch.setattr(
        handle_directory_ship_target,
        lambda: {'ship_path': 'directory'},
    )
    assert command_instance._handle_ship_target('directory') == {'ship_path': 'directory'}


def test_handle_ship_target_s3(monkeypatch, command_instance):
    handle_not_crc = 'metrics_utility.management.commands.gather_automation_controller_billing_data.handle_not_crc'
    handle_s3_ship_target = 'metrics_utility.management.commands.gather_automation_controller_billing_data.handle_s3_ship_target'
    monkeypatch.setattr(handle_not_crc, lambda: None)
    monkeypatch.setattr(handle_s3_ship_target, lambda: {'ship_path': 's3'})
    assert command_instance._handle_ship_target('s3') == {'ship_path': 's3'}


def test_handle_ship_target_invalid(command_instance):
    with pytest.raises(BadShipTarget):
        command_instance._handle_ship_target('invalid')
