"""Extract selected Controller host variables without persisting unrelated values."""

import json
import re

from decimal import Decimal, InvalidOperation


class _InvalidJSONB(ValueError):
    pass


def _reject_json_constant(_value):
    raise ValueError('invalid JSON constant')


def _jsonb_number(value):
    """Render a JSON number with PostgreSQL numeric's non-exponent notation."""
    _validate_jsonb_number(value)
    if value == 0:
        if value.as_tuple().exponent >= 0:
            return '0'
        value = value.copy_abs()
    return format(value, 'f')


def _validate_jsonb_number(value):
    if not value.is_finite():
        raise _InvalidJSONB('invalid JSONB value')
    digits = value.as_tuple().digits
    exponent = value.as_tuple().exponent
    if (value != 0 and len(digits) + exponent > 131072) or -exponent > 16383:
        raise _InvalidJSONB('invalid JSONB value')


def _validate_jsonb(value, *, descend_objects=True):
    """Reject values PostgreSQL's JSONB cast cannot represent, without logging them."""
    pending = [value]
    while pending:
        item = pending.pop()
        if isinstance(item, str):
            if '\x00' in item or any(0xD800 <= ord(character) <= 0xDFFF for character in item):
                raise _InvalidJSONB('invalid JSONB value')
        elif isinstance(item, Decimal):
            _validate_jsonb_number(item)
        elif isinstance(item, list):
            pending.extend(item)
        elif descend_objects and isinstance(item, dict):
            pending.extend(item.keys())
            pending.extend(item.values())


def _jsonb_render(value):
    """Render a decoded value in PostgreSQL JSONB's textual shape."""
    if value is None:
        return 'null'
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, Decimal):
        return _jsonb_number(value)
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, list):
        return '[' + ', '.join(_jsonb_render(item) for item in value) + ']'
    if isinstance(value, dict):
        keys = sorted(value, key=lambda key: (len(key.encode('utf-8')), key.encode('utf-8')))
        return '{' + ', '.join(f'{json.dumps(key, ensure_ascii=False)}: {_jsonb_render(value[key])}' for key in keys) + '}'
    raise TypeError('unsupported decoded JSON value')


def extract_host_variables(raw, fields):
    """Return selected JSON/YAML variables with the existing PostgreSQL semantics.

    Only selected values are returned. The original variable text can contain
    unrelated sensitive data and must not be logged or included in collector output.
    """
    fields = tuple(fields)
    if raw is None:
        return dict.fromkeys(fields)

    invalid_jsonb = False

    def parse_number(value):
        nonlocal invalid_jsonb
        # PostgreSQL rejects exponent magnitudes at or above INT_MAX / 2.
        exponent = value.lower().partition('e')[2].lstrip('+-0')
        if len(exponent) > 10 or (len(exponent) == 10 and exponent >= '1073741823'):
            invalid_jsonb = True
            return Decimal(0)
        try:
            return Decimal(value)
        except InvalidOperation:
            invalid_jsonb = True
            return Decimal(0)

    def validated_object(pairs):
        nonlocal invalid_jsonb
        # Check duplicates before collapse, but defer errors until syntax is known.
        # Child objects were already checked by this hook; skip them to avoid
        # repeatedly walking nested objects.
        if not invalid_jsonb:
            try:
                for key, value in pairs:
                    _validate_jsonb(key, descend_objects=False)
                    _validate_jsonb(value, descend_objects=False)
            except _InvalidJSONB:
                invalid_jsonb = True
        return dict(pairs)

    try:
        decoded = json.loads(
            raw, parse_int=parse_number, parse_float=parse_number, parse_constant=_reject_json_constant, object_pairs_hook=validated_object
        )
    except (TypeError, ValueError):
        if not isinstance(raw, str):
            return dict.fromkeys(fields)
        values = {}
        for field in fields:
            # Linear-time equivalent of the PostgreSQL helper's
            # ' *[:=] *(.+?) *$' pattern: a greedy capture avoids rescanning the
            # trailing space run at every position. `(.+)` keeps the helper's
            # rule that an empty occurrence is skipped, so a later duplicate
            # field wins; a whitespace-only value still yields a single space.
            # The PL/pgSQL function is not changed in lockstep: existing
            # installations keep its original definition, so the two must stay
            # behaviourally equivalent.
            match = re.search(r'^' + re.escape(field) + r' *[:=](.+)$', raw, re.MULTILINE)
            if match is None:
                values[field] = None
                continue
            remainder = match.group(1).lstrip(' ')
            values[field] = remainder.rstrip(' ').strip('"') if remainder else ' '
        return values

    if invalid_jsonb:
        raise _InvalidJSONB('invalid JSONB value')
    _validate_jsonb(decoded)
    if not isinstance(decoded, dict):
        return dict.fromkeys(fields)
    result = {}
    for field in fields:
        value = decoded.get(field)
        result[field] = value if value is None or isinstance(value, str) else _jsonb_render(value)
    return result


def parse_port(value):
    """Cast a variable port to a signed 32-bit integer, matching PostgreSQL."""
    if value is not None and re.fullmatch(r'[0-9]+', value):
        normalized = value.lstrip('0') or '0'
        if len(normalized) > 10 or (len(normalized) == 10 and normalized > '2147483647'):
            raise OverflowError('ansible_port is out of range for integer')
        return int(normalized)
    return None


def extract_host_variable(raw, field):
    """Return one selected JSON/YAML variable."""
    return extract_host_variables(raw, (field,))[field]
