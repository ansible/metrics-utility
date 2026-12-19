"""Unit tests for DataframeContentUsage static regex helper methods."""

from datetime import date
from unittest.mock import MagicMock

from metrics_utility.automation_controller_billing.dataframe_engine.dataframe_content_usage import (
    DataframeContentUsage,
)
from metrics_utility.automation_controller_billing.extract.base import Base


# ---------------------------------------------------------------------------
# extract_collection_name
# ---------------------------------------------------------------------------


class TestExtractCollectionName:
    def test_fully_qualified_collection_module(self):
        """namespace.collection.module_name -> namespace.collection"""
        assert DataframeContentUsage.extract_collection_name('ansible.builtin.copy') == 'ansible.builtin'

    def test_four_part_fqcn(self):
        """namespace.collection.role.task -> namespace.collection"""
        assert DataframeContentUsage.extract_collection_name('community.general.git_config.subtask') == 'community.general'

    def test_two_part_name_returns_none(self):
        """namespace.collection (no third segment) -> None"""
        assert DataframeContentUsage.extract_collection_name('my_namespace.my_collection') is None

    def test_bare_module_name_returns_none(self):
        """plain module name like 'copy' -> None"""
        assert DataframeContentUsage.extract_collection_name('copy') is None

    def test_none_input_returns_none(self):
        assert DataframeContentUsage.extract_collection_name(None) is None

    def test_empty_string_returns_none(self):
        assert DataframeContentUsage.extract_collection_name('') is None

    def test_redhat_namespace(self):
        assert DataframeContentUsage.extract_collection_name('redhat.rhel_system_roles.selinux') == 'redhat.rhel_system_roles'

    def test_numeric_segments_not_matched(self):
        """Names containing numbers in the right places should still match."""
        assert DataframeContentUsage.extract_collection_name('acme.col1.task') == 'acme.col1'


# ---------------------------------------------------------------------------
# extract_role_name
# ---------------------------------------------------------------------------


class TestExtractRoleName:
    def test_fqcn_role_extracts_three_part_name(self):
        """namespace.collection.role -> namespace.collection.role"""
        result = DataframeContentUsage.extract_role_name('community.general.git_config')
        assert result == 'community.general.git_config'

    def test_four_part_fqcn_uses_role_segment(self):
        """For a.b.c.d the role is the third segment (c), not the trailing one."""
        result = DataframeContentUsage.extract_role_name('ansible.builtin.copy.something')
        assert result == 'ansible.builtin.copy'

    def test_three_part_fqcn_correct(self):
        result = DataframeContentUsage.extract_role_name('ansible.builtin.copy')
        assert result == 'ansible.builtin.copy'

    def test_standalone_two_part_role(self):
        """namespace.role -> namespace.role"""
        result = DataframeContentUsage.extract_role_name('my_ns.my_role')
        assert result == 'my_ns.my_role'

    def test_bare_single_part_returns_none(self):
        """single word -> None"""
        assert DataframeContentUsage.extract_role_name('copy') is None

    def test_none_input_returns_none(self):
        assert DataframeContentUsage.extract_role_name(None) is None

    def test_empty_string_returns_none(self):
        assert DataframeContentUsage.extract_role_name('') is None

    def test_redhat_namespace_role(self):
        result = DataframeContentUsage.extract_role_name('redhat.rhel_system_roles.selinux')
        assert result == 'redhat.rhel_system_roles.selinux'

    def test_deeply_nested_fqcn_uses_role_segment(self):
        """Extra trailing segments are ignored; the role stays the third segment."""
        result = DataframeContentUsage.extract_role_name('a.b.c.d.e')
        assert result == 'a.b.c'

    def test_trailing_junk_returns_none(self):
        """A malformed FQCN with non-word trailing junk no longer matches."""
        assert DataframeContentUsage.extract_role_name('ansible.builtin.copy.more extra') is None


# ---------------------------------------------------------------------------
# collection_regexp / standalone_role_regexp
# ---------------------------------------------------------------------------


class TestRegexpPatterns:
    def test_collection_regexp_is_non_empty_string(self):
        pattern = DataframeContentUsage.collection_regexp()
        assert isinstance(pattern, str)
        assert len(pattern) > 0

    def test_standalone_role_regexp_is_non_empty_string(self):
        pattern = DataframeContentUsage.standalone_role_regexp()
        assert isinstance(pattern, str)
        assert len(pattern) > 0


# ---------------------------------------------------------------------------
# build_dataframe
# ---------------------------------------------------------------------------


MAIN_JOBEVENT_HEADER = 'host_name,task_action,resolved_action,role,resolved_role,job_remote_id,duration'


def _build_main_jobevent_batch(tmp_path, name, rows):
    """Read a main_jobevent CSV through the real extractor read path."""
    directory = tmp_path / name
    directory.mkdir()
    (directory / 'main_jobevent.csv').write_text(
        MAIN_JOBEVENT_HEADER + '\n' + '\n'.join(rows) + '\n',
        encoding='utf-8',
    )
    extractor = Base({'ship_path': str(tmp_path), 'optional_sheets': None})
    return extractor.build_data_batch(str(directory), 'main_jobevent')


def test_numeric_looking_hostnames_merge_across_batches(tmp_path):
    """A numeric-looking host_name must not split when another batch has text."""
    batch_a = _build_main_jobevent_batch(
        tmp_path,
        'batch_a',
        ['001,ansible.builtin.copy,,ns.col.role,,7,1.0'],
    )
    batch_b = _build_main_jobevent_batch(
        tmp_path,
        'batch_b',
        [
            '001,ansible.builtin.copy,,ns.col.role,,7,2.0',
            'server-a,ansible.builtin.copy,,ns.col.role,,7,4.0',
        ],
    )
    extractor = MagicMock()
    extractor.iter_batches.return_value = iter(
        [
            {'main_jobevent': batch_a, 'config': {'install_uuid': 'install-uuid'}},
            {'main_jobevent': batch_b, 'config': {'install_uuid': 'install-uuid'}},
        ]
    )
    engine = DataframeContentUsage(
        extractor=extractor,
        month=date(2026, 9, 1),
        extra_params={'since_date': date(2026, 9, 23), 'until_date': date(2026, 9, 23)},
    )

    result = engine.build_dataframe()

    assert len(result) == 2
    row = result[result['host_name'] == '001'].iloc[0]
    assert row['module_name'] == 'ansible.builtin.copy'
    assert row['collection_name'] == 'ansible.builtin'
    assert row['role_name'] == 'ns.col.role'
    assert row['task_runs'] == 2
    assert row['duration'] == 3.0
    assert set(result['host_name']) == {'001', 'server-a'}
