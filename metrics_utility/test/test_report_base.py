"""Unit tests for automation_controller_billing/report/base.py helper methods.

All helpers under test are pure or depend only on extra_params / a small
DataFrame – no database or file I/O required.
"""

import pandas as pd

from metrics_utility.automation_controller_billing.report.base import Base
from metrics_utility.automation_controller_billing.report.definition import Workbook
from metrics_utility.metric_utils import INDIRECT as _INDIRECT


# ---------------------------------------------------------------------------
# Minimal concrete subclass
# ---------------------------------------------------------------------------


class ConcreteReport(Base):
    """Instantiable subclass for testing Base helpers."""

    def __init__(self, extra_params=None):
        self.wb = Workbook()
        self.extra_params = extra_params or {}
        self.dataframes = {}


def _report(dedup=False):
    deduplicator = 'ccsp-experimental' if dedup else None
    return ConcreteReport(extra_params={'deduplicator': deduplicator, 'optional_sheets': None})


# ---------------------------------------------------------------------------
# has_dedup_enabled
# ---------------------------------------------------------------------------


class TestHasDedupEnabled:
    def test_returns_true_when_ccsp_experimental(self):
        assert _report(dedup=True).has_dedup_enabled() is True

    def test_returns_false_when_no_deduplicator(self):
        assert _report(dedup=False).has_dedup_enabled() is False

    def test_returns_false_for_other_deduplicator_name(self):
        r = ConcreteReport(extra_params={'deduplicator': 'ccsp', 'optional_sheets': None})
        assert r.has_dedup_enabled() is False


# ---------------------------------------------------------------------------
# convert_cell
# ---------------------------------------------------------------------------


class TestConvertCell:
    def test_scalar_string_returned_unchanged(self):
        assert _report().convert_cell('hello') == 'hello'

    def test_scalar_int_returned_unchanged(self):
        assert _report().convert_cell(42) == 42

    def test_none_returned_unchanged(self):
        assert _report().convert_cell(None) is None

    def test_set_converted_to_sorted_json_array(self):
        import json

        result = _report().convert_cell({'b', 'a', 'c'})
        parsed = json.loads(result)
        assert parsed == ['a', 'b', 'c']

    def test_list_of_strings_sorted_and_json_encoded(self):
        import json

        result = _report().convert_cell(['c', 'a', 'b'])
        parsed = json.loads(result)
        assert parsed == ['a', 'b', 'c']

    def test_list_with_set_items_converted(self):
        import json

        result = _report().convert_cell([{'x', 'y'}])
        parsed = json.loads(result)
        assert isinstance(parsed[0], list)
        assert set(parsed[0]) == {'x', 'y'}

    def test_dict_with_set_values_serialised(self):
        import json

        result = _report().convert_cell({'key': {'b', 'a'}})
        parsed = json.loads(result)
        assert parsed['key'] == ['a', 'b']

    def test_dict_with_mixed_nested_and_scalar_set_values(self):
        """Mixed HashableDict + scalar in one set must not raise TypeError (himdel / AAP-101848)."""
        import json

        from metrics_utility.automation_controller_billing.helpers import HashableDict

        cell = {'tags': {HashableDict({'Name': 'x'}), 'plain'}}
        result = _report().convert_cell(cell)
        parsed = json.loads(result)
        assert isinstance(parsed['tags'], list)
        assert len(parsed['tags']) == 2
        assert 'plain' in parsed['tags']
        assert {'Name': 'x'} in parsed['tags']

    def test_set_with_mixed_nested_and_scalar_values(self):
        import json

        from metrics_utility.automation_controller_billing.helpers import HashableDict

        result = _report().convert_cell({HashableDict({'Env': 'prod'}), 'scalar'})
        parsed = json.loads(result)
        assert isinstance(parsed, list)
        assert len(parsed) == 2
        assert 'scalar' in parsed
        assert {'Env': 'prod'} in parsed

    def test_dict_with_scalar_values_serialised(self):
        import json

        result = _report().convert_cell({'a': 1, 'b': 2})
        parsed = json.loads(result)
        assert parsed == {'a': 1, 'b': 2}

    def test_empty_set_produces_empty_json_array(self):
        import json

        result = _report().convert_cell(set())
        assert json.loads(result) == []

    def test_empty_dict_produces_empty_json_object(self):
        import json

        result = _report().convert_cell({})
        assert json.loads(result) == {}


# ---------------------------------------------------------------------------
# calculate_dedup_count
# ---------------------------------------------------------------------------


class TestCalculateDedupCount:
    def test_counts_elements_in_set(self):
        r = _report()
        series = pd.Series([{1, 2, 3}, {4}])
        result = r.calculate_dedup_count(series)
        assert list(result) == [3, 1]

    def test_counts_elements_in_list(self):
        r = _report()
        series = pd.Series([['a', 'b'], ['c']])
        result = r.calculate_dedup_count(series)
        assert list(result) == [2, 1]

    def test_scalar_counts_as_1(self):
        r = _report()
        series = pd.Series(['hostname'])
        result = r.calculate_dedup_count(series)
        assert list(result) == [1]

    def test_empty_set_counts_as_0(self):
        r = _report()
        series = pd.Series([set()])
        result = r.calculate_dedup_count(series)
        assert list(result) == [0]


# ---------------------------------------------------------------------------
# add_dedup_count_column
# ---------------------------------------------------------------------------


class TestAddDedupCountColumn:
    def test_adds_count_column_when_base_exists(self):
        r = _report()
        df = pd.DataFrame({'host_names_before_dedup': [{'h1', 'h2'}, {'h3'}]})
        result = r.add_dedup_count_column(df, 'host_names_before_dedup', 'host_names_before_dedup_count')
        assert 'host_names_before_dedup_count' in result.columns
        assert list(result['host_names_before_dedup_count']) == [2, 1]

    def test_no_op_when_base_column_absent(self):
        r = _report()
        df = pd.DataFrame({'other_col': [1, 2]})
        result = r.add_dedup_count_column(df, 'host_names_before_dedup', 'host_names_before_dedup_count')
        assert 'host_names_before_dedup_count' not in result.columns


# ---------------------------------------------------------------------------
# add_dedup_labels_if_needed
# ---------------------------------------------------------------------------


class TestAddDedupLabelsIfNeeded:
    def test_adds_labels_for_present_columns_when_dedup_enabled(self):
        r = _report(dedup=True)
        labels = {}
        result = r.add_dedup_labels_if_needed(labels, ['host_names_before_dedup'])
        assert 'host_names_before_dedup' in result

    def test_no_labels_added_when_dedup_disabled(self):
        r = _report(dedup=False)
        labels = {}
        result = r.add_dedup_labels_if_needed(labels, ['host_names_before_dedup'])
        assert result == {}

    def test_only_adds_labels_for_matching_columns(self):
        r = _report(dedup=True)
        labels = {}
        result = r.add_dedup_labels_if_needed(labels, ['host_names_before_dedup_count'])
        assert 'host_names_before_dedup_count' in result
        assert 'host_names_before_dedup' not in result


# ---------------------------------------------------------------------------
# convert_cell – additional branch (empty list)
# ---------------------------------------------------------------------------


class TestConvertCellEmptyList:
    def test_empty_list_produces_empty_json_array(self):
        import json

        result = _report().convert_cell([])
        assert json.loads(result) == []


# ---------------------------------------------------------------------------
# optional_report_sheets
# ---------------------------------------------------------------------------


class TestOptionalReportSheets:
    def test_returns_value_when_set(self):
        r = ConcreteReport(extra_params={'deduplicator': None, 'optional_sheets': ['SheetA', 'SheetB']})
        assert r.optional_report_sheets() == ['SheetA', 'SheetB']

    def test_returns_none_when_not_set(self):
        assert _report().optional_report_sheets() is None


# ---------------------------------------------------------------------------
# handle_dedup_aggregation
# ---------------------------------------------------------------------------


class TestHandleDedupAggregation:
    def test_adds_host_names_key_when_dedup_enabled(self):
        r = _report(dedup=True)
        agg = {}
        result = r.handle_dedup_aggregation(agg)
        assert 'host_names_before_dedup' in result
        assert result is agg  # mutates and returns the same dict

    def test_no_change_when_dedup_disabled(self):
        r = _report(dedup=False)
        agg = {'existing_key': ('col', 'sum')}
        result = r.handle_dedup_aggregation(agg)
        assert list(result.keys()) == ['existing_key']


# ---------------------------------------------------------------------------
# handle_dedup_columns_for_usage
# ---------------------------------------------------------------------------


class TestHandleDedupColumnsForUsage:
    def test_adds_columns_and_convert_when_enabled_and_col_present(self):
        r = _report(dedup=True)
        df = pd.DataFrame({'host_names_before_dedup': [{'h1', 'h2'}]})
        new_cols, new_convert = r.handle_dedup_columns_for_usage(df, ['host_name'], [])
        assert 'host_names_before_dedup' in new_cols
        assert 'host_names_before_dedup_count' in new_cols
        assert 'host_names_before_dedup' in new_convert

    def test_adds_columns_but_not_convert_when_enabled_and_col_absent(self):
        r = _report(dedup=True)
        df = pd.DataFrame({'other': [1]})
        new_cols, new_convert = r.handle_dedup_columns_for_usage(df, ['host_name'], [])
        assert 'host_names_before_dedup' in new_cols
        assert 'host_names_before_dedup' not in new_convert

    def test_no_change_when_dedup_disabled(self):
        r = _report(dedup=False)
        df = pd.DataFrame({'host_names_before_dedup': [{'h1'}]})
        new_cols, new_convert = r.handle_dedup_columns_for_usage(df, ['host_name'], [])
        assert new_cols == ['host_name']
        assert new_convert == []


# ---------------------------------------------------------------------------
# _safe_sheet_title
# ---------------------------------------------------------------------------


class TestSafeSheetTitle:
    """Tests for Base._safe_sheet_title truncation and deduplication."""

    def test_short_title_unchanged(self):
        """Titles within the 31-char limit are returned as-is."""
        assert Base._safe_sheet_title('ShortName') == 'ShortName'

    def test_exactly_31_chars_unchanged(self):
        """A title exactly at the limit is not modified."""
        title = 'a' * 31
        assert Base._safe_sheet_title(title) == title

    def test_title_over_31_chars_truncated(self):
        """Titles exceeding 31 characters are truncated."""
        title = 'a' * 40
        result = Base._safe_sheet_title(title)
        assert len(result) == 31
        assert result == 'a' * 31

    def test_supplementary_characters_fit_utf16_limit_with_collision_suffix(self):
        title = '\U0001f680' * 16
        first = Base._safe_sheet_title(title)
        second = Base._safe_sheet_title(title, existing_titles={first})
        assert first == '\U0001f680' * 15
        assert second == '\U0001f680' * 14 + '~2'
        assert len(first.encode('utf-16-le')) // 2 <= 31
        assert len(second.encode('utf-16-le')) // 2 <= 31

    def test_truncation_does_not_collide_with_existing(self):
        """When truncation causes a collision, a ~N suffix is appended."""
        long_name_1 = 'cba-v-np-101005454-iac-tst-vmpprdtst1'
        long_name_2 = 'cba-v-np-101005454-iac-tst-vmpprdtst2'
        first = Base._safe_sheet_title(long_name_1)
        second = Base._safe_sheet_title(long_name_2, existing_titles={first})
        assert first != second
        assert len(second) <= 31
        assert second.endswith('~2')

    def test_multiple_collisions_increment_suffix(self):
        """Successive collisions produce ~2, ~3, ~4 etc., all unique."""
        base = 'x' * 35
        existing = set()
        titles = []
        for _ in range(5):
            t = Base._safe_sheet_title(base, existing)
            assert len(t) <= 31
            assert t not in existing
            existing.add(t)
            titles.append(t)
        assert len(set(titles)) == 5

    def test_empty_string_unchanged(self):
        """Empty string is returned as-is (no crash)."""
        assert Base._safe_sheet_title('') == ''

    def test_no_existing_titles_short_circuit(self):
        """Without existing titles, a long name is simply truncated."""
        title = 'z' * 50
        result = Base._safe_sheet_title(title)
        assert len(result) == 31

    def test_real_world_org_name_37_chars(self):
        """Real customer org name (37 chars) truncates to 31."""
        org_name = 'cba-v-np-101005454-iac-tst-vmpprdtst1'
        assert len(org_name) == 37
        result = Base._safe_sheet_title(org_name)
        assert len(result) == 31
        assert result == 'cba-v-np-101005454-iac-tst-vmpp'

    def test_case_insensitive_collision(self):
        """Excel treats sheet names as case-insensitive, so 'ABC' and 'abc'
        collide.  _safe_sheet_title must disambiguate them."""
        long_upper = 'A' * 35
        long_lower = 'a' * 35
        first = Base._safe_sheet_title(long_upper)
        second = Base._safe_sheet_title(long_lower, existing_titles={first})
        assert first.lower() != second.lower()
        assert len(second) <= 31
        assert second.endswith('~2')

    def test_invalid_chars_replaced(self):
        """Characters forbidden by Excel (\\*?:/[]) are replaced with _."""
        title = 'org:name/with*bad[chars]?here\\now'
        result = Base._safe_sheet_title(title)
        for ch in (':', '/', '*', '[', ']', '?', '\\'):
            assert ch not in result
        assert result == 'org_name_with_bad_chars__here_n'

    def test_invalid_chars_with_short_title(self):
        """Short title with invalid chars is sanitized without truncation."""
        result = Base._safe_sheet_title('a:b/c*d')
        assert result == 'a_b_c_d'
        assert len(result) == 7

    def test_invalid_chars_collision_after_sanitization(self):
        """Two titles that differ only in invalid chars collide after
        sanitization and get disambiguated."""
        first = Base._safe_sheet_title('org:name')
        second = Base._safe_sheet_title('org/name', existing_titles={first})
        assert first != second
        assert second.endswith('~2')

    def test_leading_apostrophe_replaced(self):
        """A title starting with ' gets the apostrophe replaced."""
        result = Base._safe_sheet_title("'Acme Corp'")
        assert not result.startswith("'")
        assert not result.endswith("'")
        assert result == '_Acme Corp_'

    def test_trailing_apostrophe_from_truncation(self):
        """If truncation leaves a trailing ', it is replaced."""
        # 30 chars + apostrophe at position 31 after truncation
        title = 'a' * 30 + "'" + 'bbb'
        result = Base._safe_sheet_title(title)
        assert len(result) <= 31
        assert not result.endswith("'")

    def test_reserved_name_history(self):
        """The reserved name 'History' (case-insensitive) is renamed."""
        for name in ('History', 'history', 'HISTORY'):
            result = Base._safe_sheet_title(name)
            assert result.lower() != 'history'

    def test_history_with_suffix_not_reserved(self):
        """'History_dept' is not the reserved name and passes through."""
        result = Base._safe_sheet_title('History_dept')
        assert result == 'History_dept'


# ---------------------------------------------------------------------------
# add_sheet / set_widths
# ---------------------------------------------------------------------------


class TestAddSheet:
    def test_creates_sheet_and_returns_it(self):
        r = _report()
        ws = r.add_sheet('MySheet', 1)
        assert ws.title == 'MySheet'
        assert r.wb.worksheets[1] is ws

    def test_sets_column_widths_when_provided(self):
        r = _report()
        ws = r.add_sheet('Wide', 1, widths={1: 20, 2: 35})
        assert ws.column_dimensions[1].width == 20
        assert ws.column_dimensions[2].width == 35

    def test_no_widths_argument_does_not_raise(self):
        r = _report()
        ws = r.add_sheet('Plain', 1)
        assert ws is not None

    def test_long_title_truncated_to_31(self):
        """add_sheet truncates titles exceeding 31 characters."""
        r = _report()
        long_name = 'cba-v-np-101005454-iac-tst-vmpprdtst1'
        ws = r.add_sheet(long_name, 1)
        assert len(ws.title) <= 31

    def test_two_long_colliding_names_disambiguated(self):
        """Two long names sharing a 31-char prefix get distinct tab titles."""
        r = _report()
        r.wb.remove(r.wb.active)
        name_a = 'cba-v-np-101005454-iac-tst-vmpprdtst1'
        name_b = 'cba-v-np-101005454-iac-tst-vmpprdtst2'
        ws_a = r.add_sheet(name_a, 0)
        ws_b = r.add_sheet(name_b, 1)
        assert ws_a.title != ws_b.title
        assert len(ws_a.title) <= 31
        assert len(ws_b.title) <= 31


class TestSetWidths:
    def test_sets_multiple_column_widths(self):
        r = _report()
        ws = Workbook().active
        r.set_widths(ws, {1: 15, 3: 25})
        assert ws.column_dimensions[1].width == 15
        assert ws.column_dimensions[3].width == 25


# ---------------------------------------------------------------------------
# _fix_event_host_names
# ---------------------------------------------------------------------------


def _mapping_df(original, install_uuid, job_remote_id, mapped_to):
    return pd.DataFrame(
        {
            'original_host_name': [original],
            'install_uuid': [install_uuid],
            'job_remote_id': [job_remote_id],
            'host_name': [mapped_to],
        }
    )


def _dest_df(host_name, install_uuid, job_remote_id):
    return pd.DataFrame(
        {
            'host_name': [host_name],
            'install_uuid': [install_uuid],
            'job_remote_id': [job_remote_id],
        }
    )


class TestFixEventHostNames:
    def test_returns_none_when_destination_is_none(self):
        r = _report()
        mapping = _mapping_df('old', 'u1', 'j1', 'new')
        assert r._fix_event_host_names(mapping, None) is None

    def test_maps_matching_host_name(self):
        r = _report()
        mapping = _mapping_df('old_host', 'u1', 'j1', 'new_host')
        dest = _dest_df('old_host', 'u1', 'j1')
        result = r._fix_event_host_names(mapping, dest)
        assert result['host_name'].iloc[0] == 'new_host'

    def test_adds_host_composite_id_column(self):
        r = _report()
        mapping = _mapping_df('old_host', 'u1', 'j1', 'new_host')
        dest = _dest_df('old_host', 'u1', 'j1')
        result = r._fix_event_host_names(mapping, dest)
        assert 'host_composite_id' in result.columns

    def test_unmapped_host_keeps_original_name(self):
        r = _report()
        mapping = _mapping_df('other_host', 'u1', 'j1', 'mapped')
        dest = _dest_df('unknown_host', 'u1', 'j1')
        result = r._fix_event_host_names(mapping, dest)
        assert result['host_name'].iloc[0] == 'unknown_host'

    def test_composite_id_is_string_when_install_uuid_is_null(self):
        """Null install_uuid must render as 'None' in the composite key, not NaN."""
        r = _report()
        mapping = _mapping_df('h1', None, 'j1', 'mapped_h1')
        dest = _dest_df('h1', None, 'j1')
        result = r._fix_event_host_names(mapping, dest)
        cid = result['host_composite_id'].iloc[0]
        assert isinstance(cid, str), f'Expected str, got {type(cid)}'
        assert 'None' in cid

    def test_composite_id_is_string_when_job_remote_id_is_nan(self):
        """NaN job_remote_id must render as 'nan' in the composite key, not NaN."""
        import numpy as np

        r = _report()
        mapping = _mapping_df('h1', 'u1', np.nan, 'mapped_h1')
        dest = _dest_df('h1', 'u1', np.nan)
        result = r._fix_event_host_names(mapping, dest)
        cid = result['host_composite_id'].iloc[0]
        assert isinstance(cid, str), f'Expected str, got {type(cid)}'
        assert 'nan' in cid

    def test_null_columns_still_counted_by_nunique(self):
        """Rows with null install_uuid must produce distinct string keys so
        nunique() counts them instead of silently dropping them as NaN."""
        r = _report()
        mapping = pd.DataFrame(
            {
                'original_host_name': ['h1', 'h2', 'h3'],
                'install_uuid': ['u1', None, 'u1'],
                'job_remote_id': [1, 2, 3],
                'host_name': ['h1', 'h2', 'h3'],
            }
        )
        dest = pd.DataFrame(
            {
                'host_name': ['h1', 'h2', 'h3'],
                'install_uuid': ['u1', None, 'u1'],
                'job_remote_id': [1, 2, 3],
            }
        )
        result = r._fix_event_host_names(mapping, dest)
        assert result['host_composite_id'].nunique() == 3

    def test_does_not_mutate_mapping_dataframe(self):
        r = _report()
        mapping = _mapping_df('old_host', 'u1', 'j1', 'new_host')
        original_cols = list(mapping.columns)
        original_values = mapping.copy()
        dest = _dest_df('old_host', 'u1', 'j1')
        r._fix_event_host_names(mapping, dest)
        assert list(mapping.columns) == original_cols
        pd.testing.assert_frame_equal(mapping, original_values)


# ---------------------------------------------------------------------------
# Shared worksheet factory for _build_data_section_* tests
# ---------------------------------------------------------------------------


def _make_ws(r, title='TestSheet'):
    """Create and return a fresh worksheet in r's workbook."""
    r.wb.create_sheet(title=title)
    return r.wb.worksheets[-1]


# ---------------------------------------------------------------------------
# _build_data_section_scope
# ---------------------------------------------------------------------------


def _scope_df(**extra):
    data = {
        'host_name': ['host1', 'host2'],
        'last_automation': ['2024-01-01', '2024-01-02'],
        'organizations': [{'org1'}, {'org2'}],
        'inventories': [{'inv1'}, {'inv2'}],
        'canonical_facts': [{'cf': 'v1'}, {}],
        'facts': [{'f': 'v1'}, {}],
    }
    data.update(extra)
    return pd.DataFrame(data)


class TestBuildDataSectionScope:
    def test_returns_advanced_row_number(self):
        r = _report()
        ws = _make_ws(r)
        end_row = r._build_data_section_scope(1, ws, _scope_df())
        assert end_row > 1

    def test_header_row_is_bold(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_scope(1, ws, _scope_df())
        assert ws.cell(row=1, column=1).font.bold is True

    def test_data_rows_are_not_bold(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_scope(1, ws, _scope_df())
        assert ws.cell(row=2, column=1).font.bold is False

    def test_install_uuid_column_not_in_headers(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_scope(1, ws, _scope_df(install_uuid=['uid1', 'uid2']))
        headers = [ws.cell(row=1, column=c).value for c in range(1, 10)]
        assert 'install_uuid' not in headers

    def test_dedup_column_label_present_when_enabled(self):
        r = _report(dedup=True)
        ws = _make_ws(r)
        df = _scope_df(host_names_before_dedup=[{'h1', 'h2'}, {'h3'}])
        r._build_data_section_scope(1, ws, df)
        headers = [ws.cell(row=1, column=c).value for c in range(1, 10)]
        assert any(h and 'deduplication' in h for h in headers)

    def test_row_advance_equals_header_plus_data_rows(self):
        r = _report()
        ws = _make_ws(r)
        df = _scope_df()
        end_row = r._build_data_section_scope(1, ws, df)
        # dataframe_to_rows yields 1 header + len(df) data rows = 3 total
        assert end_row == 1 + 3

    def test_does_not_mutate_input_dataframe(self):
        r = _report(dedup=True)
        ws = _make_ws(r)
        df = _scope_df(
            host_names_before_dedup=[{'h1', 'h2'}, {'h3'}],
            extra_col=['a', 'b'],
        )
        original_cols = list(df.columns)
        original_values = df.copy()
        r._build_data_section_scope(1, ws, df)
        assert list(df.columns) == original_cols
        pd.testing.assert_frame_equal(df, original_values)


# ---------------------------------------------------------------------------
# _build_data_section_infrastructure_summary
# ---------------------------------------------------------------------------


def _infra_df_with_indirect():
    return pd.DataFrame(
        {
            'managed_node_type': [_INDIRECT, _INDIRECT, 0],
            'host_name': ['h1', 'h2', 'h3'],
            'facts': [
                {'infra_type': 'Cloud', 'infra_bucket': 'AWS', 'device_type': 'VM'},
                {'infra_type': 'Cloud', 'infra_bucket': 'AWS', 'device_type': 'Container'},
                {'infra_type': 'OnPrem', 'infra_bucket': 'Physical', 'device_type': 'Server'},
            ],
        }
    )


def _infra_df_no_indirect():
    return pd.DataFrame(
        {
            'managed_node_type': [0, 0],
            'host_name': ['h1', 'h2'],
            'facts': [{}, {}],
        }
    )


class TestBuildDataSectionInfrastructureSummary:
    def test_no_indirect_nodes_writes_message_and_advances_one_row(self):
        r = _report()
        ws = _make_ws(r)
        end_row = r._build_data_section_infrastructure_summary(1, ws, _infra_df_no_indirect())
        assert end_row == 2
        assert ws.cell(row=1, column=1).value == 'No indirect nodes found'

    def test_indirect_nodes_returns_row_beyond_start(self):
        r = _report()
        ws = _make_ws(r)
        end_row = r._build_data_section_infrastructure_summary(1, ws, _infra_df_with_indirect())
        assert end_row > 1

    def test_indirect_nodes_writes_column_headers(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_infrastructure_summary(1, ws, _infra_df_with_indirect())
        headers = [ws.cell(row=1, column=c).value for c in range(1, 6)]
        assert 'Infrastructure' in headers
        assert 'Device Type' in headers

    def test_facts_as_json_string_are_parsed(self):
        import json

        r = _report()
        ws = _make_ws(r)
        df = pd.DataFrame(
            {
                'managed_node_type': [_INDIRECT],
                'host_name': ['h1'],
                'facts': [json.dumps({'infra_type': 'Cloud', 'infra_bucket': 'GCP', 'device_type': 'VM'})],
            }
        )
        end_row = r._build_data_section_infrastructure_summary(1, ws, df)
        assert end_row > 1


# ---------------------------------------------------------------------------
# _build_data_section_usage_by_node
# ---------------------------------------------------------------------------


def _usage_by_node_df(**extra):
    data = {
        'host_name': ['host1', 'host1', 'host2'],
        'organization_name': ['org1', 'org1', 'org2'],
        'task_runs': [5, 3, 7],
        'first_automation': ['2024-01-01', '2024-01-02', '2024-01-03'],
        'last_automation': ['2024-01-02', '2024-01-03', '2024-01-04'],
        'managed_node_types_set': [['direct'], ['direct'], ['indirect']],
        'events': [['ev1'], ['ev2'], None],
        'canonical_facts': [{}, {}, {}],
        'facts': [{}, {}, {}],
    }
    data.update(extra)
    return pd.DataFrame(data)


class TestBuildDataSectionUsageByNode:
    def test_returns_advanced_row_number(self):
        r = _report()
        ws = _make_ws(r)
        end_row = r._build_data_section_usage_by_node(1, ws, _usage_by_node_df())
        assert end_row > 1

    def test_header_is_bold(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_node(1, ws, _usage_by_node_df())
        assert ws.cell(row=1, column=1).font.bold is True

    def test_mode_by_organization_excludes_organizations_column(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_node(1, ws, _usage_by_node_df(), mode='by_organization')
        headers = [ws.cell(row=1, column=c).value for c in range(1, 10)]
        assert 'Automated by\norganizations' not in headers

    def test_managed_node_type_indirect_adds_extra_columns(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_node(1, ws, _usage_by_node_df(), managed_node_type='indirect')
        headers = [ws.cell(row=1, column=c).value for c in range(1, 12)]
        assert 'Events' in headers

    def test_managed_node_type_direct_with_dedup_adds_facts_columns(self):
        r = _report(dedup=True)
        ws = _make_ws(r)
        df = _usage_by_node_df(host_names_before_dedup=[{'h1'}, {'h1'}, {'h2'}])
        r._build_data_section_usage_by_node(1, ws, df, managed_node_type='direct')
        headers = [ws.cell(row=1, column=c).value for c in range(1, 12)]
        assert 'Facts' in headers

    def test_dedup_label_present_when_dedup_enabled(self):
        r = _report(dedup=True)
        ws = _make_ws(r)
        df = _usage_by_node_df(host_names_before_dedup=[{'h1'}, {'h1'}, {'h2'}])
        r._build_data_section_usage_by_node(1, ws, df)
        headers = [ws.cell(row=1, column=c).value for c in range(1, 12)]
        assert any(h and 'deduplication' in h for h in headers)


# ---------------------------------------------------------------------------
# _build_data_section_usage_by_node – exact headers/values for every combination
# ---------------------------------------------------------------------------

_USAGE_NODE_BASE_HEADERS = [
    'Host name',
    'Automated by\norganizations',
    'Job runs',
    'Number of task\nruns',
    'First\nautomation',
    'Last\nautomation',
]
_USAGE_NODE_FACTS_HEADERS = ['Canonical\nFacts', 'Facts']
_USAGE_NODE_INDIRECT_HEADERS = ['Manage\nNode\nTypes', 'Events']
_USAGE_NODE_DEDUP_HEADERS = [
    'Host names\nbefore\ndeduplication',
    'Host names\nbefore\ndeduplication\ncount',
]


def _usage_by_node_values_df(dedup=False):
    """Dataframe with two hosts, distinct orgs/facts/events and (optionally) dedup sets."""
    data = {
        'host_name': ['host1', 'host1', 'host2'],
        'organization_name': ['org1', 'org2', 'org2'],
        'task_runs': [5, 3, 7],
        'first_automation': ['2024-01-01', '2024-01-02', '2024-01-03'],
        'last_automation': ['2024-01-02', '2024-01-03', '2024-01-04'],
        'managed_node_types_set': [['direct'], ['indirect'], ['indirect']],
        'events': [['ev2'], ['ev1', 'ev2'], None],
        'canonical_facts': [{'a': '1'}, {'a': '2'}, {}],
        'facts': [{'f': 'x'}, {'f': 'y'}, {}],
    }
    if dedup:
        data['host_names_before_dedup'] = [{'h2', 'h1'}, {'h1'}, {'h9'}]
    return pd.DataFrame(data)


def _usage_node_headers(include_orgs, include_facts, include_indirect, dedup):
    headers = ['Host name']
    if include_orgs:
        headers.append(_USAGE_NODE_BASE_HEADERS[1])
    headers += _USAGE_NODE_BASE_HEADERS[2:]
    if include_facts:
        headers += _USAGE_NODE_FACTS_HEADERS
    if include_indirect:
        headers += _USAGE_NODE_INDIRECT_HEADERS
    if dedup:
        headers += _USAGE_NODE_DEDUP_HEADERS
    return headers


def _header_values(ws, max_cols=20):
    """Read the (contiguous) non-empty header values from row 1."""
    values = []
    for c in range(1, max_cols + 1):
        value = ws.cell(row=1, column=c).value
        if value is None:
            break
        values.append(value)
    return values


class TestBuildDataSectionUsageByNodeColumns:
    """Output must stay identical while discarded columns are no longer aggregated."""

    def test_direct_without_dedup(self):
        r = _report(dedup=False)
        ws = _make_ws(r)
        end_row = r._build_data_section_usage_by_node(1, ws, _usage_by_node_values_df(), managed_node_type='direct')
        assert _header_values(ws) == _usage_node_headers(True, False, False, False)
        assert _sheet_rows(ws, 6) == [
            tuple(_usage_node_headers(True, False, False, False)),
            ('host1', 2, 2, 8, '2024-01-01', '2024-01-03'),
            ('host2', 1, 1, 7, '2024-01-03', '2024-01-04'),
        ]
        assert end_row == 4

    def test_direct_with_dedup(self):
        r = _report(dedup=True)
        ws = _make_ws(r)
        r._build_data_section_usage_by_node(1, ws, _usage_by_node_values_df(dedup=True), managed_node_type='direct')
        headers = _usage_node_headers(True, True, False, True)
        assert _header_values(ws) == headers
        assert _sheet_rows(ws, len(headers)) == [
            tuple(headers),
            ('host1', 2, 2, 8, '2024-01-01', '2024-01-03', '{"a": ["1", "2"]}', '{"f": ["x", "y"]}', '["h1", "h2"]', 2),
            ('host2', 1, 1, 7, '2024-01-03', '2024-01-04', '{}', '{}', '["h9"]', 1),
        ]

    def test_indirect_without_dedup(self):
        r = _report(dedup=False)
        ws = _make_ws(r)
        r._build_data_section_usage_by_node(1, ws, _usage_by_node_values_df(), managed_node_type='indirect')
        headers = _usage_node_headers(True, True, True, False)
        assert _header_values(ws) == headers
        assert _sheet_rows(ws, len(headers)) == [
            tuple(headers),
            (
                'host1',
                2,
                2,
                8,
                '2024-01-01',
                '2024-01-03',
                '{"a": ["1", "2"]}',
                '{"f": ["x", "y"]}',
                '["direct", "indirect"]',
                '["ev1", "ev2"]',
            ),
            ('host2', 1, 1, 7, '2024-01-03', '2024-01-04', '{}', '{}', '["indirect"]', '[]'),
        ]

    def test_indirect_with_dedup(self):
        r = _report(dedup=True)
        ws = _make_ws(r)
        r._build_data_section_usage_by_node(1, ws, _usage_by_node_values_df(dedup=True), managed_node_type='indirect')
        headers = _usage_node_headers(True, True, True, True)
        assert _header_values(ws) == headers
        rows = _sheet_rows(ws, len(headers))
        assert rows[0] == tuple(headers)
        assert rows[1][0] == 'host1'
        assert rows[1][-2:] == ('["h1", "h2"]', 2)
        assert rows[2][0] == 'host2'
        assert rows[2][-2:] == ('["h9"]', 1)

    def test_by_organization_without_dedup(self):
        r = _report(dedup=False)
        ws = _make_ws(r)
        r._build_data_section_usage_by_node(1, ws, _usage_by_node_values_df(), mode='by_organization')
        headers = _usage_node_headers(False, False, False, False)
        assert _header_values(ws) == headers
        assert _sheet_rows(ws, len(headers)) == [
            tuple(headers),
            ('host1', 2, 8, '2024-01-01', '2024-01-03'),
            ('host2', 1, 7, '2024-01-03', '2024-01-04'),
        ]

    def test_by_organization_with_dedup(self):
        r = _report(dedup=True)
        ws = _make_ws(r)
        r._build_data_section_usage_by_node(1, ws, _usage_by_node_values_df(dedup=True), mode='by_organization')
        headers = _usage_node_headers(False, False, False, True)
        assert _header_values(ws) == headers
        assert _sheet_rows(ws, len(headers)) == [
            tuple(headers),
            ('host1', 2, 8, '2024-01-01', '2024-01-03', '["h1", "h2"]', 2),
            ('host2', 1, 7, '2024-01-03', '2024-01-04', '["h9"]', 1),
        ]

    def test_empty_dataframe_writes_header_row_only(self):
        for mode, mnt in [
            (None, 'direct'),
            (None, 'indirect'),
            ('by_organization', None),
        ]:
            for dedup in (False, True):
                r = _report(dedup=dedup)
                ws = _make_ws(r, title=f'Empty{mode}{mnt}{dedup}')
                df = _usage_by_node_values_df(dedup=dedup).iloc[0:0]
                end_row = r._build_data_section_usage_by_node(1, ws, df, mode=mode, managed_node_type=mnt)
                include_indirect = mnt == 'indirect'
                headers = _usage_node_headers(
                    include_orgs=mode != 'by_organization',
                    include_facts=include_indirect or (mnt == 'direct' and dedup),
                    include_indirect=include_indirect,
                    dedup=dedup,
                )
                assert end_row == 2
                assert _header_values(ws) == headers
                assert _sheet_rows(ws, len(headers)) == [tuple(headers)]


class TestBuildDataSectionUsageByNodeSkipsDiscardedAggregations:
    """merge_arrays/merge_json_sets must only run for columns that are rendered."""

    def _spy(self, monkeypatch, name):
        from metrics_utility.automation_controller_billing.report import base as base_module

        calls = []
        real = getattr(base_module, name)

        def wrapper(values):
            calls.append(values)
            return real(values)

        monkeypatch.setattr(base_module, name, wrapper)
        return calls

    def test_by_organization_skips_both_merges(self, monkeypatch):
        arrays = self._spy(monkeypatch, 'merge_arrays')
        jsons = self._spy(monkeypatch, 'merge_json_sets')
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_node(1, ws, _usage_by_node_values_df(), mode='by_organization')
        assert arrays == []
        assert jsons == []

    def test_by_organization_with_dedup_skips_both_merges(self, monkeypatch):
        arrays = self._spy(monkeypatch, 'merge_arrays')
        jsons = self._spy(monkeypatch, 'merge_json_sets')
        r = _report(dedup=True)
        ws = _make_ws(r)
        r._build_data_section_usage_by_node(1, ws, _usage_by_node_values_df(dedup=True), mode='by_organization')
        assert arrays == []
        assert jsons == []

    def test_direct_without_dedup_skips_both_merges(self, monkeypatch):
        arrays = self._spy(monkeypatch, 'merge_arrays')
        jsons = self._spy(monkeypatch, 'merge_json_sets')
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_node(1, ws, _usage_by_node_values_df(), managed_node_type='direct')
        assert arrays == []
        assert jsons == []

    def test_direct_with_dedup_calls_json_sets_only(self, monkeypatch):
        arrays = self._spy(monkeypatch, 'merge_arrays')
        jsons = self._spy(monkeypatch, 'merge_json_sets')
        r = _report(dedup=True)
        ws = _make_ws(r)
        r._build_data_section_usage_by_node(1, ws, _usage_by_node_values_df(dedup=True), managed_node_type='direct')
        assert arrays == []
        # canonical_facts + facts, once per host group
        assert len(jsons) == 4

    def test_indirect_calls_both_merges(self, monkeypatch):
        arrays = self._spy(monkeypatch, 'merge_arrays')
        jsons = self._spy(monkeypatch, 'merge_json_sets')
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_node(1, ws, _usage_by_node_values_df(), managed_node_type='indirect')
        # managed_node_types_set + events, once per host group
        assert len(arrays) == 4
        # canonical_facts + facts, once per host group
        assert len(jsons) == 4

    def test_empty_dataframe_never_merges(self, monkeypatch):
        arrays = self._spy(monkeypatch, 'merge_arrays')
        jsons = self._spy(monkeypatch, 'merge_json_sets')
        r = _report()
        ws = _make_ws(r)
        df = _usage_by_node_values_df().iloc[0:0]
        r._build_data_section_usage_by_node(1, ws, df, managed_node_type='indirect')
        assert arrays == []
        assert jsons == []


# ---------------------------------------------------------------------------
# _build_data_section_usage_by_collections
# ---------------------------------------------------------------------------


def _collections_df():
    return pd.DataFrame(
        {
            'collection_name': ['col.a', 'col.b', 'col.a'],
            'host_name': ['h1', 'h2', 'h3'],
            'host_composite_id': ['h1__u1__j1', 'h2__u1__j2', 'h3__u1__j3'],
            'task_runs': [10, 5, 8],
            'duration': [100.0, 50.0, 80.0],
        }
    )


def _indirects_df(**extra):
    # events is the merged, already-parsed list of fully-qualified content names per row
    data = {
        'host_name': ['h1', 'ind_h2'],
        'install_uuid': ['u1', 'u1'],
        'job_remote_id': ['j9', 'j10'],
        'task_runs': [4, 6],
        'events': [['col.a.some_module'], ['col.c.other_module', 'col.a.another_module']],
    }
    data.update(extra)
    return pd.DataFrame(data)


def _sheet_rows(ws, ncols):
    """Read a built worksheet into a list of row tuples, until the first empty first-column cell."""
    rows = []
    r_idx = 1
    while ws.cell(row=r_idx, column=1).value is not None:
        rows.append(tuple(ws.cell(row=r_idx, column=c).value for c in range(1, ncols + 1)))
        r_idx += 1
    return rows


class TestBuildDataSectionUsageByCollections:
    def test_returns_advanced_row_number(self):
        r = _report()
        ws = _make_ws(r)
        end_row = r._build_data_section_usage_by_collections(1, ws, _collections_df())
        assert end_row > 1

    def test_header_is_bold(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_collections(1, ws, _collections_df())
        assert ws.cell(row=1, column=1).font.bold is True

    def test_collection_name_in_headers(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_collections(1, ws, _collections_df())
        headers = [ws.cell(row=1, column=c).value for c in range(1, 6)]
        assert 'Collection name' in headers

    def test_indirect_none_matches_direct_only(self):
        r_direct = _report()
        ws_direct = _make_ws(r_direct)
        r_direct._build_data_section_usage_by_collections(1, ws_direct, _collections_df())

        r_none = _report()
        ws_none = _make_ws(r_none)
        r_none._build_data_section_usage_by_collections(1, ws_none, _collections_df(), indirects=None)

        assert _sheet_rows(ws_direct, 5) == _sheet_rows(ws_none, 5)

    def test_indirect_empty_adds_no_collections(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_collections(1, ws, _collections_df(), indirects=_indirects_df().iloc[0:0])
        collection_names = {row[0] for row in _sheet_rows(ws, 5)[1:]}
        assert collection_names == {'col.a', 'col.b'}

    def test_indirect_merges_and_adds_collections(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_collections(1, ws, _collections_df(), indirects=_indirects_df())

        by_collection = {row[0]: row for row in _sheet_rows(ws, 5)[1:]}

        # col.a gains indirect h1 (same name, new composite id) and ind_h2: unique host
        # names {h1, h3, ind_h2}=3, non-unique composite ids=4, task_runs 10+8+4+6=28
        assert by_collection['col.a'] == ('col.a', 3, 4, 28, 180.0)
        assert by_collection['col.b'] == ('col.b', 1, 1, 5, 50.0)
        # col.c is indirect-only (ind_h2), no duration recorded for indirect
        assert by_collection['col.c'] == ('col.c', 1, 1, 6, 0.0)


class TestBuildIndirectCollectionsLong:
    def test_returns_none_when_indirects_none(self):
        assert _report()._build_indirect_collections_long(None) is None

    def test_returns_none_when_indirects_empty(self):
        assert _report()._build_indirect_collections_long(_indirects_df().iloc[0:0]) is None

    def test_returns_none_when_no_events_resolve_to_collections(self):
        df = _indirects_df(events=[['not_a_fqcn'], []])
        assert _report()._build_indirect_collections_long(df) is None

    def test_returns_none_when_events_empty(self):
        df = _indirects_df(events=[[], None])
        assert _report()._build_indirect_collections_long(df) is None

    def test_explodes_events_into_one_row_per_collection(self):
        result = _report()._build_indirect_collections_long(_indirects_df())
        # h1 -> col.a ; ind_h2 -> col.c, col.a
        assert len(result) == 3
        assert set(result['collection_name']) == {'col.a', 'col.c'}

    def test_computes_composite_id_and_zero_duration(self):
        df = _indirects_df(events=[['col.a.mod'], []])
        result = _report()._build_indirect_collections_long(df)
        assert list(result['host_composite_id']) == ['h1__u1__j9']
        assert list(result['duration']) == [0]

    def test_task_runs_attributed_to_each_collection_in_row(self):
        df = _indirects_df(host_name=['ind_h2'], install_uuid=['u1'], job_remote_id=['j10'], task_runs=[6], events=[['col.a.m1', 'col.c.m2']])
        result = _report()._build_indirect_collections_long(df)
        assert sorted(zip(result['collection_name'], result['task_runs'])) == [('col.a', 6), ('col.c', 6)]

    def test_output_columns_match_long_schema(self):
        result = _report()._build_indirect_collections_long(_indirects_df())
        assert list(result.columns) == Base.COLLECTIONS_LONG_COLUMNS


# ---------------------------------------------------------------------------
# _build_data_section_usage_by_roles
# ---------------------------------------------------------------------------


def _roles_df():
    return pd.DataFrame(
        {
            'role_name': ['role.x', 'role.y', 'role.x'],
            'host_name': ['h1', 'h2', 'h3'],
            'host_composite_id': ['h1__u1__j1', 'h2__u1__j2', 'h3__u1__j3'],
            'task_runs': [4, 6, 2],
            'duration': [40.0, 60.0, 20.0],
        }
    )


class TestBuildDataSectionUsageByRoles:
    def test_returns_advanced_row_number(self):
        r = _report()
        ws = _make_ws(r)
        end_row = r._build_data_section_usage_by_roles(1, ws, _roles_df())
        assert end_row > 1

    def test_header_is_bold(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_roles(1, ws, _roles_df())
        assert ws.cell(row=1, column=1).font.bold is True

    def test_role_name_in_headers(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_roles(1, ws, _roles_df())
        headers = [ws.cell(row=1, column=c).value for c in range(1, 6)]
        assert 'Role name' in headers


# ---------------------------------------------------------------------------
# _build_data_section_usage_by_modules
# ---------------------------------------------------------------------------


def _modules_df():
    return pd.DataFrame(
        {
            'module_name': ['mod.a', 'mod.b', 'mod.a'],
            'host_name': ['h1', 'h2', 'h3'],
            'host_composite_id': ['h1__u1__j1', 'h2__u1__j2', 'h3__u1__j3'],
            'task_runs': [3, 9, 1],
            'duration': [30.0, 90.0, 10.0],
        }
    )


class TestBuildDataSectionUsageByModules:
    def test_returns_advanced_row_number(self):
        r = _report()
        ws = _make_ws(r)
        end_row = r._build_data_section_usage_by_modules(1, ws, _modules_df())
        assert end_row > 1

    def test_header_is_bold(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_modules(1, ws, _modules_df())
        assert ws.cell(row=1, column=1).font.bold is True

    def test_module_name_in_headers(self):
        r = _report()
        ws = _make_ws(r)
        r._build_data_section_usage_by_modules(1, ws, _modules_df())
        headers = [ws.cell(row=1, column=c).value for c in range(1, 6)]
        assert 'Module name' in headers


# ---------------------------------------------------------------------------
# CCSPv2 per-organization sheet: long org name header
# ---------------------------------------------------------------------------


def _ccspv2_extra_params(optional_sheets):
    """Minimal extra_params for a CCSPv2 report."""
    return {
        'price_per_node': 11.55,
        'report_period': '2024-02',
        'report_sku': 'MCT3752MO',
        'report_h1_heading': 'CCSP NA Direct Reporting Template',
        'report_po_number': '123',
        'report_company_name': 'Partner A',
        'report_email': 'email@email.com',
        'report_rhn_login': 'test_login',
        'report_sku_description': 'Test SKU',
        'report_end_user_company_name': 'Customer A',
        'report_end_user_company_city': 'Springfield',
        'report_end_user_company_state': 'TX',
        'report_end_user_company_country': 'US',
        'report_organization_filter': None,
        'opt_since': None,
        'opt_until': None,
        'month_since': None,
        'month_until': None,
        'optional_sheets': optional_sheets,
        'deduplicator': None,
    }


def _jhs_df_with_org(org_name):
    """Minimal job_host_summary dataframe with a single organization."""
    return pd.DataFrame(
        {
            'host_name': ['host1'],
            'organization_name': [org_name],
            'managed_node_type': [1],
            'task_runs': [5],
            'first_automation': ['2024-01-01'],
            'last_automation': ['2024-01-02'],
            'job_remote_id': ['j1'],
            'install_uuid': ['u1'],
            'original_host_name': ['host1'],
            'job_template_name': ['tmpl1'],
            'job_created': ['2024-01-01'],
            'managed_node_types_set': [['direct']],
            'events': [['ev1']],
            'canonical_facts': [{}],
            'facts': [{}],
        }
    )


class TestCCSPv2LongOrgNameHeader:
    """Test that CCSPv2 build_spreadsheet writes a full org name header
    when the organization name is truncated."""

    def test_truncated_org_gets_header_row(self):
        from metrics_utility.automation_controller_billing.report.report_ccsp_v2 import ReportCCSPv2

        long_org = 'cba-v-np-101005454-iac-tst-vmpprdtst1'
        assert len(long_org) > 31
        sheets = ['managed_nodes_by_organizations']
        dataframes = {
            'job_host_summary': _jhs_df_with_org(long_org),
            'main_jobevent': None,
            'main_host': pd.DataFrame(),
            'data_collection_status': pd.DataFrame(),
        }
        report = ReportCCSPv2(dataframes, _ccspv2_extra_params(sheets))
        wb = report.build_spreadsheet()

        ws = wb.worksheets[0]
        assert len(ws.title) <= 31
        assert ws.cell(row=1, column=1).value == long_org
        assert ws.cell(row=1, column=1).font.bold is True
        assert ws.cell(row=1, column=1).data_type == 's'
        assert ws.cell(row=2, column=1).value is not None

    def test_short_org_no_header_row(self):
        from metrics_utility.automation_controller_billing.report.report_ccsp_v2 import ReportCCSPv2

        short_org = 'ShortOrg'
        sheets = ['managed_nodes_by_organizations']
        dataframes = {
            'job_host_summary': _jhs_df_with_org(short_org),
            'main_jobevent': None,
            'main_host': pd.DataFrame(),
            'data_collection_status': pd.DataFrame(),
        }
        report = ReportCCSPv2(dataframes, _ccspv2_extra_params(sheets))
        wb = report.build_spreadsheet()

        ws = wb.worksheets[0]
        assert ws.title == short_org
        assert ws.cell(row=1, column=1).value != short_org

    def test_formula_injection_prevented(self):
        """Org names starting with '=' must not be evaluated as formulas."""
        from metrics_utility.automation_controller_billing.report.report_ccsp_v2 import ReportCCSPv2

        evil_org = '=CMD-injection-padding-to-exceed-31-chars'
        assert len(evil_org) > 31
        sheets = ['managed_nodes_by_organizations']
        dataframes = {
            'job_host_summary': _jhs_df_with_org(evil_org),
            'main_jobevent': None,
            'main_host': pd.DataFrame(),
            'data_collection_status': pd.DataFrame(),
        }
        report = ReportCCSPv2(dataframes, _ccspv2_extra_params(sheets))
        wb = report.build_spreadsheet()

        ws = wb.worksheets[0]
        assert ws.cell(row=1, column=1).data_type == 's'
        assert ws.cell(row=1, column=1).value == evil_org

    def test_organization_names_match_across_saved_formats(self, tmp_path):
        from zipfile import ZipFile

        from defusedxml import ElementTree
        from openpyxl import load_workbook

        from metrics_utility.automation_controller_billing.report.renderers.ods import render as render_ods
        from metrics_utility.automation_controller_billing.report.renderers.xlsx import render as render_xlsx
        from metrics_utility.automation_controller_billing.report.report_ccsp_v2 import ReportCCSPv2

        formula_like = '=organization-' + 'a' * 35
        names = [formula_like, 'org/name', 'org:name', 'History', 'short', '\U0001f680' * 16]
        dataframes = {
            'job_host_summary': pd.concat([_jhs_df_with_org(name) for name in names], ignore_index=True),
            'main_jobevent': None,
            'main_host': pd.DataFrame(),
            'data_collection_status': pd.DataFrame(),
        }
        definition = ReportCCSPv2(dataframes, _ccspv2_extra_params(['managed_nodes_by_organizations'])).build_definition()
        xlsx_path, ods_path = tmp_path / 'report.xlsx', tmp_path / 'report.ods'
        render_xlsx(definition).save(xlsx_path)
        render_ods(definition).save(ods_path)

        workbook = load_workbook(xlsx_path)
        expected_names = [formula_like[:31], 'History_', 'org_name', 'org_name~2', 'short', '\U0001f680' * 15]
        assert workbook.sheetnames == expected_names
        assert workbook[formula_like[:31]]['A1'].value == formula_like
        assert workbook[formula_like[:31]]['A1'].data_type == 's'
        assert workbook['short']['A1'].value != 'short'
        assert workbook['org_name']['A1'].value == 'org/name'
        assert workbook['org_name~2']['A1'].value == 'org:name'

        table_ns = 'urn:oasis:names:tc:opendocument:xmlns:table:1.0'
        office_ns = 'urn:oasis:names:tc:opendocument:xmlns:office:1.0'
        with ZipFile(ods_path) as archive:
            root = ElementTree.fromstring(archive.read('content.xml'))
        tables = root.findall(f'.//{{{table_ns}}}table')
        assert [table.get(f'{{{table_ns}}}name') for table in tables] == expected_names
        first_cell = tables[0].find(f'{{{table_ns}}}table-row/{{{table_ns}}}table-cell')
        assert first_cell.get(f'{{{office_ns}}}value-type') == 'string'
        assert ''.join(first_cell.itertext()) == formula_like


def test_ccspv2_does_not_load_events_when_no_event_sheets_requested():
    from metrics_utility.automation_controller_billing.report.report_ccsp_v2 import ReportCCSPv2

    class TrackingDataframes(dict):
        def __getitem__(self, key):
            if key == 'main_jobevent':
                raise AssertionError('Events should not be loaded')
            return super().__getitem__(key)

    dataframes = TrackingDataframes(
        job_host_summary=_jhs_df_with_org('short'),
        main_jobevent=None,
        main_host=pd.DataFrame(),
        data_collection_status=pd.DataFrame(),
    )
    definition = ReportCCSPv2(dataframes, _ccspv2_extra_params(['managed_nodes_by_organizations'])).build_definition()
    assert [sheet.title for sheet in definition.worksheets] == ['short']


def test_ccspv2_maps_events_using_unfiltered_organizations(monkeypatch):
    from metrics_utility.automation_controller_billing.report.report_ccsp_v2 import ReportCCSPv2

    allowed = _jhs_df_with_org('allowed')
    excluded = _jhs_df_with_org('excluded')
    excluded['original_host_name'] = 'host2'
    excluded['host_name'] = 'mapped-host2'
    events = pd.DataFrame({'host_name': ['host2'], 'install_uuid': ['u1'], 'job_remote_id': ['j1']})
    dataframes = {
        'job_host_summary': pd.concat([allowed, excluded], ignore_index=True),
        'main_jobevent': events,
        'main_host': pd.DataFrame(),
        'data_collection_status': pd.DataFrame(),
    }
    options = _ccspv2_extra_params(['usage_by_roles'])
    options['report_organization_filter'] = 'allowed'
    report = ReportCCSPv2(dataframes, options)
    mapped = []

    def add_event_sheets(sheet_index, frame, indirects):
        mapped.extend(frame['host_name'])
        report.add_sheet('Usage by roles', sheet_index)
        return sheet_index + 1

    monkeypatch.setattr(report, '_add_event_sheets', add_event_sheets)
    report.build_definition()
    assert mapped == ['mapped-host2']


# ---------------------------------------------------------------------------
# CCSPv2 report: missing optional data_collection_status data
# ---------------------------------------------------------------------------


def _realistic_jhs_df():
    """Rows resembling a real job_host_summary extract (direct + indirect)."""
    direct = pd.DataFrame(
        {
            'host_name': ['web-01.example.com', 'web-02.example.com', 'web-01.example.com'],
            'organization_name': ['Alpha', 'Alpha', 'Alpha'],
            'managed_node_type': [0, 0, 0],  # DIRECT
            'task_runs': [12, 7, 5],
            'first_automation': pd.to_datetime(['2025-06-01 08:00:00', '2025-06-03 09:30:00', '2025-06-10 07:15:00']),
            'last_automation': pd.to_datetime(['2025-06-02 18:45:00', '2025-06-04 20:00:00', '2025-06-11 06:30:00']),
            'job_remote_id': [101, 102, 103],
            'install_uuid': ['uuid-install-1', 'uuid-install-1', 'uuid-install-1'],
            'original_host_name': ['web-01.example.com', 'web-02.example.com', 'web-01.example.com'],
            'job_template_name': ['deploy web', 'deploy web', 'patch web'],
            'job_created': pd.to_datetime(['2025-06-01 08:00:00', '2025-06-03 09:30:00', '2025-06-10 07:15:00']),
            'managed_node_types_set': [['direct'], ['direct'], ['direct']],
            'events': [['ansible.builtin.copy'], ['ansible.builtin.yum'], ['ansible.builtin.service']],
            'canonical_facts': [{'ansible_host': ['web-01.example.com']}] * 3,
            'facts': [{'ansible_distribution': ['RedHat']}] * 3,
        }
    )
    indirect = pd.DataFrame(
        {
            'host_name': ['switch-1.example.com'],
            'organization_name': ['Beta'],
            'managed_node_type': [1],  # INDIRECT
            'task_runs': [3],
            'first_automation': pd.to_datetime(['2025-06-05 11:00:00']),
            'last_automation': pd.to_datetime(['2025-06-05 11:30:00']),
            'job_remote_id': [201],
            'install_uuid': ['uuid-install-2'],
            'original_host_name': ['switch-1.example.com'],
            'job_template_name': ['audit switches'],
            'job_created': pd.to_datetime(['2025-06-05 11:00:00']),
            'managed_node_types_set': [['indirect']],
            'events': [['cisco.ios.ios_facts']],
            'canonical_facts': [{'ansible_host': ['switch-1.example.com'], 'ansible_network_os': ['ios']}],
            'facts': [{'ansible_device_type': ['switch']}],
        }
    )
    return pd.concat([direct, indirect], ignore_index=True)


def _ccspv2_status_extra_params(optional_sheets):
    params = _ccspv2_extra_params(optional_sheets)
    params['month_since'] = pd.Timestamp('2025-06-01')
    params['month_until'] = pd.Timestamp('2025-07-01')
    return params


def _ccspv2_missing_status_dataframes(status_dataframe):
    return {
        'job_host_summary': _realistic_jhs_df(),
        'main_jobevent': None,
        'main_host': pd.DataFrame(),
        'data_collection_status': status_dataframe,
    }


def _sheet_text(ws):
    values = []
    for row in ws.iter_rows(values_only=True):
        values.extend(str(value) for value in row if value is not None)
    return '\n'.join(values)


class TestCCSPv2MissingStatusData:
    """The optional data_collection_status data is missing (valid JHS, no status).

    The status sheet must show an explicit unavailable notice, not an empty
    gaps table that reads as 'no gaps'; all other sheets must be unaffected.
    """

    SHEETS = ['ccsp_summary', 'jobs', 'managed_nodes', 'indirectly_managed_nodes', 'usage_by_organizations', 'data_collection_status']

    def test_missing_status_shows_unavailable_notice(self):
        from metrics_utility.automation_controller_billing.report.report_ccsp_v2 import ReportCCSPv2

        dataframes = _ccspv2_missing_status_dataframes(None)
        report = ReportCCSPv2(dataframes, _ccspv2_status_extra_params(self.SHEETS))
        wb = report.build_spreadsheet()

        assert 'Data collection status' in wb.sheetnames
        status_ws = wb['Data collection status']
        notice = status_ws.cell(row=1, column=1).value
        assert notice is not None
        assert notice.startswith('Data collection status unavailable')
        assert 'data_collection_status.csv' in notice
        # No misleading gaps table may be rendered
        assert 'Missing from' not in _sheet_text(status_ws)
        assert 'CSV filename' not in _sheet_text(status_ws)

    def test_empty_status_shows_unavailable_notice(self):
        from metrics_utility.automation_controller_billing.report.report_ccsp_v2 import ReportCCSPv2

        dataframes = _ccspv2_missing_status_dataframes(pd.DataFrame())
        report = ReportCCSPv2(dataframes, _ccspv2_status_extra_params(self.SHEETS))
        wb = report.build_spreadsheet()

        status_ws = wb['Data collection status']
        assert status_ws.cell(row=1, column=1).value.startswith('Data collection status unavailable')
        assert 'Missing from' not in _sheet_text(status_ws)

    def test_other_sheets_unaffected_by_missing_status(self):
        from metrics_utility.automation_controller_billing.report.report_ccsp_v2 import ReportCCSPv2

        dataframes = _ccspv2_missing_status_dataframes(None)
        report = ReportCCSPv2(dataframes, _ccspv2_status_extra_params(self.SHEETS))
        wb = report.build_spreadsheet()

        assert wb.sheetnames == [
            'Usage Reporting',
            'Jobs',
            'Managed nodes',
            'Indirectly Managed nodes',
            'Usage by organizations',
            'Data collection status',
        ]

        usage_text = _sheet_text(wb['Usage Reporting'])
        assert 'Customer A' in usage_text
        assert '2' in usage_text  # quantity consumed: 2 unique direct hosts

        jobs_text = _sheet_text(wb['Jobs'])
        assert 'deploy web' in jobs_text
        assert 'patch web' in jobs_text

        managed_nodes_text = _sheet_text(wb['Managed nodes'])
        assert 'web-01.example.com' in managed_nodes_text
        assert 'web-02.example.com' in managed_nodes_text
        assert 'switch-1.example.com' not in managed_nodes_text

        indirect_text = _sheet_text(wb['Indirectly Managed nodes'])
        assert 'switch-1.example.com' in indirect_text

        org_text = _sheet_text(wb['Usage by organizations'])
        assert 'Alpha' in org_text
        assert 'Beta' in org_text

    def test_status_sheet_with_data_still_renders_tables(self):
        from metrics_utility.automation_controller_billing.report.report_ccsp_v2 import ReportCCSPv2

        status = pd.DataFrame(
            {
                'collection_start_timestamp': pd.to_datetime(['2025-06-15 10:00:00']),
                'since': pd.to_datetime(['2025-06-01 00:00:00']),
                'until': pd.to_datetime(['2025-07-01 00:00:00']),
                'file_name': ['job_host_summary.csv'],
                'status': ['ok'],
                'elapsed': [12],
            }
        )
        dataframes = _ccspv2_missing_status_dataframes(status)
        report = ReportCCSPv2(dataframes, _ccspv2_status_extra_params(self.SHEETS))
        wb = report.build_spreadsheet()

        status_text = _sheet_text(wb['Data collection status'])
        assert 'Data collection status unavailable' not in status_text
        assert 'CSV filename' in status_text
