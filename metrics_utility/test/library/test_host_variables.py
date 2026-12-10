"""Host-variable extraction must match the existing Controller database helpers."""

import pytest


@pytest.mark.parametrize(
    ('raw', 'expected'),
    [
        ('{"ansible_host": "node"}', 'node'),
        ('{"ansible_host": 123}', '123'),
        ('{"ansible_host": true}', 'true'),
        ('{"ansible_host": null}', None),
        ('{"ansible_host": [1, 2]}', '[1, 2]'),
        ('{"ansible_host": {"a": 1, "b": 2}}', '{"a": 1, "b": 2}'),
        ('{"ansible_host": "first", "ansible_host": "second"}', 'second'),
        ('{"ansible_host": 1e-7}', '0.0000001'),
        ('"ansible_host: ignored"', None),
        ('null', None),
        ('[1, 2]', None),
        ('ansible_host: node', 'node'),
        ('other: x\nansible_host: "例😀"\n', '例😀'),
        ('ansible_host:   ', ' '),
        ('ansible_host:', None),
        ('  ansible_host: ignored', None),
        ('ansible_hostname: ignored', None),
        ('ansible_host: first\nansible_host: second', 'first'),
        # The database helper's regex skips an empty first occurrence, so the next line wins.
        ('ansible_host:\nansible_host: target', 'target'),
        ('ansible_host: target\r\nother: x', 'target\r'),
        ('ansible_host:\tvalue', '\tvalue'),
    ],
)
def test_extract_host_variable_matches_postgresql(raw, expected):
    from metrics_utility.library.collectors.controller.host_variables import extract_host_variable

    assert extract_host_variable(raw, 'ansible_host') == expected


def test_large_host_variable_is_not_truncated():
    from metrics_utility.library.collectors.controller.host_variables import extract_host_variable

    value = 'x' * 6000
    assert extract_host_variable('{"ansible_host": "' + value + '"}', 'ansible_host') == value
    assert extract_host_variable('comment: ' + 'a' * 1_100_000 + '\nansible_host: target', 'ansible_host') == 'target'


@pytest.mark.parametrize(
    'raw',
    [
        '{"ansible_host": "\\u0000"}',
        '{"other": "\\u0000", "ansible_host": "x"}',
        '{"ansible_host": "\\ud800"}',
        '{"ansible_host": "\\u0000", "ansible_host": "safe"}',
        '{"ansible_host": 1e131073, "ansible_host": "safe"}',
    ],
)
def test_jsonb_rejects_values_postgresql_cannot_store_without_exposing_input(raw):
    from metrics_utility.library.collectors.controller.host_variables import extract_host_variable

    with pytest.raises(ValueError, match='invalid JSONB value') as error:
        extract_host_variable(raw, 'ansible_host')
    assert raw not in str(error.value)


def test_extract_multiple_host_variables_returns_only_selected_fields():
    from metrics_utility.library.collectors.controller.host_variables import extract_host_variables

    raw = '{"ansible_host":"first","ansible_host":"second","ansible_connection":"ssh","private":"synthetic-secret"}'
    assert extract_host_variables(raw, ('ansible_host', 'ansible_connection', 'ansible_port')) == {
        'ansible_host': 'second',
        'ansible_connection': 'ssh',
        'ansible_port': None,
    }


@pytest.mark.parametrize(
    'raw',
    [
        '{"other": {"secret": "\\u0000"},\nansible_host: target',
        '{"other": {"secret": "\\ud800"}} trailing\nansible_host: target',
        '{"other": {"secret": 1e131073},\nansible_host: target',
        '{"other": {"secret": "\\u0000", "secret": "safe"},\nansible_host: target',
        '{"other": {"secret": 1e999999999999999999999999},\nansible_host: target',
    ],
)
def test_invalid_json_falls_back_to_yaml_even_after_invalid_nested_values(raw):
    from metrics_utility.library.collectors.controller.host_variables import extract_host_variable

    assert extract_host_variable(raw, 'ansible_host') == 'target'


@pytest.mark.parametrize('number', ['0e131073', '-0e1000000000', '0.00e131075'])
def test_jsonb_accepts_zero_with_large_positive_exponent(number):
    from metrics_utility.library.collectors.controller.host_variables import extract_host_variable

    assert extract_host_variable('{"ansible_host": ' + number + '}', 'ansible_host') == '0'


@pytest.mark.parametrize('number', ['1e999999999999999999999999', '0e1073741823'])
def test_jsonb_rejects_extreme_exponents_without_exposing_input(number):
    from metrics_utility.library.collectors.controller.host_variables import extract_host_variable

    raw = '{"private": "synthetic-secret", "ansible_host": ' + number + '}'
    with pytest.raises(ValueError, match='invalid JSONB value') as error:
        extract_host_variable(raw, 'ansible_host')
    assert 'synthetic-secret' not in str(error.value)


def test_jsonb_rejects_invalid_value_in_overwritten_array():
    from metrics_utility.library.collectors.controller.host_variables import extract_host_variable

    raw = '{"other": ["\\u0000"], "other": "safe", "ansible_host": "target"}'
    with pytest.raises(ValueError, match='invalid JSONB value'):
        extract_host_variable(raw, 'ansible_host')
