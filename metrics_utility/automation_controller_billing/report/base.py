"""Base class and shared helpers for building CCSP/CCSPv2 XLSX report spreadsheets."""

######################################
# Code for building the spreadsheet
######################################
import json
import re

import pandas as pd

from openpyxl.utils.dataframe import dataframe_to_rows

from metrics_utility.automation_controller_billing.dataframe_engine.base import merge_sets
from metrics_utility.automation_controller_billing.dataframe_engine.dataframe_content_usage import DataframeContentUsage
from metrics_utility.automation_controller_billing.helpers import merge_arrays, merge_json_sets
from metrics_utility.automation_controller_billing.report.definition import Alignment, Border, Font, Side
from metrics_utility.metric_utils import INDIRECT


def _infra_facts_dict(facts):
    if isinstance(facts, str):
        try:
            facts = json.loads(facts)
        except (ValueError, RecursionError):
            return {}
    return facts if isinstance(facts, dict) else {}


class Base:
    """Shared spreadsheet-building utilities for all billing report types.

    Provides helpers for creating styled worksheet sections, handling
    experimental deduplication columns, and converting complex data types
    (sets, lists, dicts) into Excel-compatible cell values.
    """

    BLACK_COLOR_HEX = '00000000'
    WHITE_COLOR_HEX = '00FFFFFF'
    BLUE_COLOR_HEX = '000000FF'
    RED_COLOR_HEX = 'FF0000'
    LIGHT_BLUE_COLOR_HEX = 'd4eaf3'
    GREEN_COLOR_HEX = '92d050'
    YELLOW_COLOR_HEX = 'ffcc17'

    FONT = 'Arial'
    PRICE_FORMAT = '$#,##0.00'
    HOST_NAME = 'Host name'
    JOB_RUNS = 'Job runs'
    NUM_OF_TASKS_OR_RUNS = 'Number of task\nruns'
    HOST_RUNS_UNIQUE = 'Unique managed nodes\nautomated'
    HOST_RUNS = 'Non-unique managed\nnodes automated'
    DURATION = 'Duration of task\nruns [seconds]'

    def build_spreadsheet(self):
        """Build the existing XLSX workbook for callers of the original interface."""
        from metrics_utility.automation_controller_billing.report.renderers.xlsx import render

        return render(self.build_definition())

    # Deduplication column labels
    DEDUP_COLUMN_LABELS = {
        'host_names_before_dedup': 'Host names\nbefore\ndeduplication',
        'host_names_before_dedup_count': 'Host names\nbefore\ndeduplication\ncount',
    }

    def optional_report_sheets(self):
        return self.extra_params.get('optional_sheets')

    def has_dedup_enabled(self):
        """Check if experimental deduplication is enabled."""
        return self.extra_params.get('deduplicator') == 'ccsp-experimental'

    def calculate_dedup_count(self, series):
        """Calculate count for dedup column more efficiently."""
        return series.map(lambda x: len(x) if isinstance(x, (set, list)) else 1)

    def add_dedup_count_column(self, dataframe, base_col_name, count_col_name):
        """Add deduplication count column if base column exists."""
        if base_col_name in dataframe.columns:
            dataframe[count_col_name] = self.calculate_dedup_count(dataframe[base_col_name])
        return dataframe

    def handle_dedup_aggregation(self, agg_dict):
        """Add deduplication aggregation if experimental dedup is enabled."""
        if self.has_dedup_enabled():
            # Use merge_sets since the data already contains sets from initial aggregation
            agg_dict['host_names_before_dedup'] = ('host_names_before_dedup', merge_sets)
        return agg_dict

    def handle_dedup_columns_for_usage(self, dataframe, columns, convert_cols):
        """Handle deduplication columns for usage tables if experimental dedup is enabled."""
        if self.has_dedup_enabled():
            self.add_dedup_count_column(dataframe, 'host_names_before_dedup', 'host_names_before_dedup_count')
            columns += ['host_names_before_dedup', 'host_names_before_dedup_count']
            if 'host_names_before_dedup' in dataframe.columns:
                convert_cols.append('host_names_before_dedup')
        return columns, convert_cols

    def add_dedup_labels_if_needed(self, labels, column_names):
        """Add deduplication labels for specified columns if experimental dedup is enabled."""
        if self.has_dedup_enabled():
            labels.update({k: v for k, v in self.DEDUP_COLUMN_LABELS.items() if k in column_names})
        return labels

    @staticmethod
    def _sort_cell_values(values):
        """Sort set/list members for Excel JSON cells, with a JSON fallback for mixed types.

        Ordinary ``sorted()`` is preferred so comparable scalars keep their natural
        order. When values are incomparable (e.g. a nested dict and a string in the
        same set after :func:`merge_json_sets`), fall back to ``json.dumps`` keys so
        report generation does not raise ``TypeError`` (AAP-101848 follow-up).
        """
        try:
            return sorted(values)
        except TypeError:
            return sorted(values, key=lambda v: json.dumps(v, sort_keys=True))

    def convert_cell(self, cell):
        """Convert a complex cell value (set/list/dict) to a JSON string for Excel.

        Args:
            cell: The cell value to convert.

        Returns:
            A JSON-encoded string for sets, lists, and dicts; the original
            value unchanged for scalars.
        """
        # If the cell is a dictionary, convert each set value to a sorted list, then dump as a JSON string.
        if isinstance(cell, dict):
            new_cell = {k: self._sort_cell_values(v) if isinstance(v, set) else v for k, v in cell.items()}
            return json.dumps(new_cell)
        # If the cell itself is a set, convert it to a sorted list and then to a JSON string.
        elif isinstance(cell, set):
            return json.dumps(self._sort_cell_values(cell))
        # If the cell is a list, convert any set elements inside to sorted lists and dump as a JSON string.
        elif isinstance(cell, list):
            new_cell = [self._sort_cell_values(item) if isinstance(item, set) else item for item in cell]
            # Sort the list itself if it contains strings
            if new_cell and all(isinstance(item, str) for item in new_cell):
                new_cell = sorted(new_cell)
            return json.dumps(new_cell)
        # Otherwise, return the cell unchanged.
        return cell

    EXCEL_MAX_SHEET_NAME_LENGTH = 31
    # Characters forbidden in Excel/OOXML worksheet names.  openpyxl raises
    # ValueError if any of these appear in the title.
    _INVALID_SHEET_CHAR_RE = re.compile(r'[\\*?:/\[\]]')

    @staticmethod
    def _strip_boundary_apostrophes(value):
        """Replace leading/trailing apostrophes with underscores.

        Excel rejects worksheet names that start or end with ``'``.
        openpyxl does not enforce this rule.
        """
        if value.startswith("'"):
            value = '_' + value[1:]
        if value.endswith("'"):
            value = value[:-1] + '_'
        return value

    @staticmethod
    def _truncate_sheet_title(value, limit):
        """Limit a title by UTF-16 code units without splitting a character."""
        units = 0
        for index, character in enumerate(value):
            units += 2 if ord(character) > 0xFFFF else 1
            if units > limit:
                return value[:index]
        return value

    @staticmethod
    def _safe_sheet_title(title, existing_titles=()):
        """Sanitize, truncate, and disambiguate a worksheet title.

        Processing order:
        1. Replace characters invalid in Excel sheet names
           (``\\ * ? : / [ ]``) with ``_``.
        2. Replace leading/trailing apostrophes with ``_``.
        3. Rename the reserved title ``History`` (case-insensitive).
        4. Truncate to 31 UTF-16 code units (re-checking for
           trailing apostrophes introduced by truncation).
        5. Append a ``~N`` suffix if the result collides (case-insensitive)
           with an entry in *existing_titles*.

        Args:
            title: Desired sheet title (may contain invalid characters and/or
                exceed 31 characters).
            existing_titles: Iterable of titles already used in the workbook so
                that truncation-induced duplicates can be resolved.

        Returns:
            A string of at most 31 UTF-16 code units, free of invalid characters,
            that does not collide with any entry in *existing_titles*
            (case-insensitive).
        """
        max_len = Base.EXCEL_MAX_SHEET_NAME_LENGTH
        title = Base._INVALID_SHEET_CHAR_RE.sub('_', title)
        title = Base._strip_boundary_apostrophes(title)
        # "History" is reserved by Excel for the Track Changes feature.
        if title.lower() == 'history':
            title = title + '_'
        safe = Base._strip_boundary_apostrophes(Base._truncate_sheet_title(title, max_len))

        existing_lower = {t.lower() for t in existing_titles}

        if safe.lower() not in existing_lower:
            return safe

        n = 2
        while True:
            suffix = f'~{n}'
            candidate = Base._truncate_sheet_title(title, max_len - len(suffix)) + suffix
            if candidate.lower() not in existing_lower:
                return candidate
            n += 1

    def add_sheet(self, title, sheet_index, widths=None):
        """Create a new worksheet in the workbook and optionally set column widths.

        Args:
            title: Worksheet tab title.  Automatically truncated to 31
                characters (the Excel/OOXML maximum) and disambiguated if the
                truncation would create a duplicate of an existing sheet name.
            sheet_index: Position (0-based) in the workbook's sheet list.
            widths: Optional dict mapping 1-based column indices to widths in
                Excel units.

        Returns:
            The newly created :class:`openpyxl.worksheet.worksheet.Worksheet`.
        """
        existing = {ws.title for ws in self.wb.worksheets}
        safe_title = self._safe_sheet_title(title, existing)
        self.wb.create_sheet(title=safe_title)
        ws = self.wb.worksheets[sheet_index]
        if widths:
            self.set_widths(ws, widths)
        return ws

    def set_widths(self, ws, widths):
        """Set the width of one or more columns in a worksheet.

        Args:
            ws: An :class:`openpyxl.worksheet.worksheet.Worksheet` instance.
            widths: Dict mapping 1-based column indices to widths in Excel units.
        """
        for key, value in widths.items():
            ws.column_dimensions[key].width = value

    def _build_sku_description(self, current_row, ws):
        # Insert the header
        row_counter = 0
        for header_row in self.config['sku_description']:
            header_font = Font(name=self.FONT, size=11, color=self.BLACK_COLOR_HEX, bold=True)
            header_border = Border(
                left=Side(border_style='thin', color=self.BLACK_COLOR_HEX),
                right=Side(border_style='thin', color=self.BLACK_COLOR_HEX),
                top=Side(border_style='thin', color=self.BLACK_COLOR_HEX),
                bottom=Side(border_style='thin', color=self.BLACK_COLOR_HEX),
            )
            value_font = Font(name=self.FONT, size=11, color=self.BLACK_COLOR_HEX)
            for col_counter, col_value in enumerate(header_row, start=1):
                cell = ws.cell(row=current_row + row_counter, column=col_counter)
                cell.value = col_value

                if row_counter == 0:
                    # header
                    cell.font = header_font
                    cell.border = header_border
                else:
                    # row
                    cell.font = value_font

            row_counter += 1
        current_row = current_row + row_counter
        # make extra 1 row space
        current_row += 1

        return current_row

    def _fix_event_host_names(self, mapping_dataframe, destination_dataframe):
        """Remap host names in *destination_dataframe* using *mapping_dataframe* and recompute composite IDs.

        Does not mutate *mapping_dataframe*.  Returns ``None`` when
        *destination_dataframe* is ``None``.
        """
        if destination_dataframe is None:
            return None

        # Build composite key -> host_name mapping without mutating mapping_dataframe.
        # Uses vectorized string concatenation instead of row-by-row .apply().
        # .astype(object).map(str) renders nulls (None/NaN/NA) as their string
        # representation rather than propagating NaN through the concatenation,
        # matching the behavior of the previous f-string .apply() path.
        mapping_keys = (
            mapping_dataframe['original_host_name'].astype(object).map(str)
            + '__'
            + mapping_dataframe['install_uuid'].astype(object).map(str)
            + '__'
            + mapping_dataframe['job_remote_id'].astype(object).map(str)
        )
        host_name_map = dict(zip(mapping_keys, mapping_dataframe['host_name'].astype(object).map(str)))
        del mapping_keys

        # Build the install_uuid + job_remote_id suffix once and reuse it for
        # both the lookup key and the final host_composite_id column.
        suffix = (
            '__'
            + destination_dataframe['install_uuid'].astype(object).map(str)
            + '__'
            + destination_dataframe['job_remote_id'].astype(object).map(str)
        )

        dest_keys = destination_dataframe['host_name'].astype(object).map(str) + suffix
        mapped = dest_keys.map(host_name_map)
        destination_dataframe['host_name'] = mapped.fillna(destination_dataframe['host_name'])
        del dest_keys, mapped, host_name_map

        # Recompute composite id after remapping, reusing the suffix
        destination_dataframe['host_composite_id'] = destination_dataframe['host_name'].astype(object).map(str) + suffix

        return destination_dataframe

    def _build_data_section_scope(self, current_row, ws, dataframe):
        """Write the inventory-scope section into *ws* starting at *current_row*.

        Copies only the columns needed for the sheet, leaving *dataframe*
        unmodified.  Returns the next available row number.
        """
        header_font = Font(name=self.FONT, size=10, color=self.BLACK_COLOR_HEX, bold=True)
        value_font = Font(name=self.FONT, size=10, color=self.BLACK_COLOR_HEX)

        # Convert arrays and dict fields into string, so they can be rendered into xlsx
        convert_cols = ['organizations', 'inventories', 'canonical_facts', 'facts']
        columns = [
            'host_name',
            'last_automation',
            'organizations',
            'inventories',
            'canonical_facts',
            'facts',
        ]

        # Determine which dedup columns to include (without mutating the original)
        if self.has_dedup_enabled() and 'host_names_before_dedup' in dataframe.columns:
            convert_cols.append('host_names_before_dedup')
            columns += ['host_names_before_dedup']

        # Copy only the columns we need instead of the full DataFrame
        available_columns = [col for col in columns if col in dataframe.columns]
        ccsp_report_dataframe = dataframe[available_columns].copy()

        # Compute the dedup count column on the copy
        if self.has_dedup_enabled() and 'host_names_before_dedup' in ccsp_report_dataframe.columns:
            self.add_dedup_count_column(ccsp_report_dataframe, 'host_names_before_dedup', 'host_names_before_dedup_count')
            columns += ['host_names_before_dedup_count']

        for col in convert_cols:
            if col in ccsp_report_dataframe.columns:
                ccsp_report_dataframe[col] = ccsp_report_dataframe[col].apply(self.convert_cell)

        labels = {
            'host_name': self.HOST_NAME,
            'last_automation': 'Last\nAutomation',
            'organizations': 'Organizations',
            'inventories': 'Inventories',
            'canonical_facts': 'Canonical Facts',
            'facts': 'Facts',
        }

        # Add dedup labels if needed
        self.add_dedup_labels_if_needed(labels, ['host_names_before_dedup', 'host_names_before_dedup_count'])

        # Filter columns that exist
        columns = [col for col in columns if col in ccsp_report_dataframe.columns]
        ccsp_report_dataframe = ccsp_report_dataframe[columns]

        labels = {k: v for k, v in labels.items() if k in columns}
        ccsp_report_dataframe = ccsp_report_dataframe.rename(columns=labels)

        row_counter = 0
        rows = dataframe_to_rows(ccsp_report_dataframe, index=False)
        for r_idx, row in enumerate(rows, current_row):
            for c_idx, value in enumerate(row, 1):
                cell = ws.cell(row=r_idx, column=c_idx)
                cell.value = value

                if row_counter == 0:
                    # set header style
                    cell.font = header_font
                    rd = ws.row_dimensions[r_idx]
                    rd.height = 25
                else:
                    # set value style
                    cell.font = value_font

            row_counter += 1

        return current_row + row_counter

    def _build_data_section_infrastructure_summary(self, current_row, ws, dataframe):
        header_font = Font(name=self.FONT, size=10, color=self.BLACK_COLOR_HEX, bold=True)
        value_font = Font(name=self.FONT, size=10, color=self.BLACK_COLOR_HEX)

        # Extract infrastructure facts from indirect nodes
        indirect_nodes = dataframe[dataframe['managed_node_type'] == INDIRECT].copy()

        if indirect_nodes.empty:
            # If no indirect nodes, show empty message
            cell = ws.cell(row=current_row, column=1)
            cell.value = 'No indirect nodes found'
            cell.font = value_font
            return current_row + 1

        def extract_infra_info(facts):
            def extract_value(value):
                if isinstance(value, set):
                    return next(iter(value), 'Unknown')
                elif isinstance(value, list):
                    return value[0] if value else 'Unknown'
                elif isinstance(value, str):
                    return value
                else:
                    return 'Unknown'

            facts = _infra_facts_dict(facts)
            return {key: extract_value(facts.get(key)) for key in ('infra_type', 'infra_bucket', 'device_type')}

        # Extract infrastructure information
        infra_info = indirect_nodes['facts'].apply(extract_infra_info)
        indirect_nodes['infra_type'] = infra_info.apply(lambda x: x['infra_type'])
        indirect_nodes['infra_bucket'] = infra_info.apply(lambda x: x['infra_bucket'])
        indirect_nodes['device_type'] = infra_info.apply(lambda x: x['device_type'])

        # Group by infra_type, infra_bucket, and device_type
        agg_dict = {
            'indirect_hosts_unique': ('host_name', 'nunique'),
            'indirect_hosts_total': ('host_name', 'count'),
        }

        summary_df = indirect_nodes.groupby(['infra_type', 'infra_bucket', 'device_type'], dropna=False).agg(**agg_dict)
        summary_df = summary_df.reset_index()

        # Sort by infrastructure type, then bucket, then device type
        summary_df = summary_df.sort_values(['infra_type', 'infra_bucket', 'device_type'])

        return self._write_infrastructure_summary(ws, current_row, summary_df, header_font, value_font)

    @staticmethod
    def _write_infrastructure_summary(ws, current_row, summary_df, header_font, value_font):
        # Add all column headers
        headers = ['Infrastructure', 'Device Category', 'Device Type', 'Unique Nodes', 'Total Nodes']
        for c_idx, header in enumerate(headers, 1):
            cell = ws.cell(row=current_row, column=c_idx)
            cell.value = header
            cell.font = header_font
            cell.alignment = Alignment(horizontal='left')

        ws.row_dimensions[current_row].height = 25
        current_row += 1

        # Create hierarchical display
        prev_infra_type = None
        prev_infra_bucket = None

        for _, row in summary_df.iterrows():
            infra_type = row['infra_type']
            infra_bucket = row['infra_bucket']
            device_type = row['device_type']

            # Write infrastructure type header when it changes
            if infra_type != prev_infra_type:
                # Merge cells across three columns for infrastructure type
                ws.merge_cells(start_row=current_row, start_column=1, end_row=current_row, end_column=3)
                cell = ws.cell(row=current_row, column=1)
                cell.value = infra_type
                cell.font = header_font
                cell.alignment = Alignment(horizontal='left')
                ws.row_dimensions[current_row].height = 25
                current_row += 1
                prev_infra_type = infra_type
                prev_infra_bucket = None  # Reset bucket tracking

            # Write infrastructure bucket header when it changes
            if infra_bucket != prev_infra_bucket:
                cell = ws.cell(row=current_row, column=2)
                cell.value = infra_bucket
                cell.font = header_font
                cell.alignment = Alignment(horizontal='left')
                ws.row_dimensions[current_row].height = 25
                current_row += 1
                prev_infra_bucket = infra_bucket

            # Write device type row
            cell = ws.cell(row=current_row, column=3)
            cell.value = device_type
            cell.font = value_font

            cell = ws.cell(row=current_row, column=4)
            cell.value = row['indirect_hosts_unique']
            cell.font = value_font

            cell = ws.cell(row=current_row, column=5)
            cell.value = row['indirect_hosts_total']
            cell.font = value_font

            current_row += 1

        return current_row

    def _build_data_section_usage_by_node(self, current_row, ws, dataframe, mode=None, managed_node_type=None):
        header_font = Font(name=self.FONT, size=10, color=self.BLACK_COLOR_HEX, bold=True)
        value_font = Font(name=self.FONT, size=10, color=self.BLACK_COLOR_HEX)

        # Only aggregate columns rendered for this mode/node type.
        include_orgs = mode != 'by_organization'
        include_indirect = managed_node_type == 'indirect'
        # Add facts and canonical facts for managed nodes (direct) when experimental dedup is enabled
        # or always for indirect nodes
        include_facts = include_indirect or (managed_node_type == 'direct' and self.has_dedup_enabled())

        agg_dict = {
            'host_runs': ('host_name', 'count'),
            'task_runs': ('task_runs', 'sum'),
            'first_automation': ('first_automation', 'min'),
            'last_automation': ('last_automation', 'max'),
        }
        if include_orgs:
            agg_dict['organizations'] = ('organization_name', 'nunique')
        if include_indirect:
            agg_dict['managed_node_types_set'] = ('managed_node_types_set', merge_arrays)
            agg_dict['events'] = ('events', merge_arrays)
        if include_facts:
            agg_dict['canonical_facts'] = ('canonical_facts', merge_json_sets)
            agg_dict['facts'] = ('facts', merge_json_sets)

        # Handle deduplication aggregation if enabled
        self.handle_dedup_aggregation(agg_dict)

        # Now pass this dictionary into .agg()
        ccsp_report_dataframe = dataframe.groupby('host_name', dropna=False).agg(**agg_dict)

        # Convert rendered complex fields into JSON strings for xlsx
        convert_cols = []
        if include_facts:
            convert_cols += ['canonical_facts', 'facts']
        if include_indirect:
            convert_cols += ['managed_node_types_set', 'events']

        ccsp_report_dataframe = ccsp_report_dataframe.reset_index()
        columns = ['host_name']
        if include_orgs:
            columns.append('organizations')
        columns += [
            'host_runs',
            'task_runs',
            'first_automation',
            'last_automation',
        ]

        if include_facts:
            columns += ['canonical_facts', 'facts']

        if include_indirect:
            columns += ['managed_node_types_set', 'events']

        # Handle deduplication columns if enabled
        columns, convert_cols = self.handle_dedup_columns_for_usage(ccsp_report_dataframe, columns, convert_cols)

        for col in convert_cols:
            if col in ccsp_report_dataframe.columns:
                ccsp_report_dataframe[col] = ccsp_report_dataframe[col].apply(self.convert_cell)

        ccsp_report_dataframe = ccsp_report_dataframe.reindex(columns=columns)

        labels = {
            'host_name': self.HOST_NAME,
            'organizations': 'Automated by\norganizations',
            'host_runs': self.JOB_RUNS,  # Job runs is the same as host_runs, Non-unique managed nodes automated
            'task_runs': self.NUM_OF_TASKS_OR_RUNS,
            'first_automation': 'First\nautomation',
            'last_automation': 'Last\nautomation',
            'canonical_facts': 'Canonical\nFacts',
            'facts': 'Facts',
        }
        if managed_node_type == 'indirect':
            labels.update(
                {
                    'managed_node_types_set': 'Manage\nNode\nTypes',
                    'events': 'Events',
                }
            )

        # Add deduplication labels if needed
        self.add_dedup_labels_if_needed(labels, ['host_names_before_dedup', 'host_names_before_dedup_count'])

        labels = {k: v for k, v in labels.items() if k in columns}
        ccsp_report_dataframe = ccsp_report_dataframe.rename(columns=labels)

        return self._write_usage_rows(ws, current_row, ccsp_report_dataframe, header_font, value_font)

    @staticmethod
    def _write_usage_rows(ws, current_row, dataframe, header_font, value_font):
        row_counter = 0
        rows = dataframe_to_rows(dataframe, index=False)
        for r_idx, row in enumerate(rows, current_row):
            for c_idx, value in enumerate(row, 1):
                cell = ws.cell(row=r_idx, column=c_idx)
                cell.value = value

                if row_counter == 0:
                    # set header style
                    cell.font = header_font
                    rd = ws.row_dimensions[r_idx]
                    rd.height = 25
                else:
                    # set value style
                    cell.font = value_font

            row_counter += 1

        return current_row + row_counter

    # Columns used to merge direct and indirect collection usage into one frame
    COLLECTIONS_LONG_COLUMNS = ['collection_name', 'host_name', 'host_composite_id', 'task_runs', 'duration']

    def _build_indirect_collections_long(self, indirects):
        """Normalize indirect managed node rows into per-collection "long" rows.

        Each indirect job-host-summary row carries an ``events`` list of
        fully-qualified content names (e.g. ``["cisco.ios.ios_command"]``). We
        explode that list into one row per collection so indirect host counts
        merge naturally with the direct content-usage frame in the
        'Usage by collections' sheet.

        Note: an indirect row's ``task_runs`` is attributed to every collection
        in its ``events`` list (the audit data does not break task counts down
        per collection). This is imprecise for task counts but preserves the
        host counts, which is what this sheet is primarily about. Indirect rows
        have no duration, so ``duration`` is set to 0.

        Args:
            indirects: DataFrame of INDIRECT job-host-summary rows, or None.

        Returns:
            A DataFrame with :attr:`COLLECTIONS_LONG_COLUMNS`, or None when
            there is no indirect collection data to add.
        """
        if indirects is None or indirects.empty:
            return None

        records = []
        for row in indirects.itertuples(index=False):
            events = getattr(row, 'events', None)
            if not events:
                continue

            collection_names = set()
            for fqcn in events:
                collection_name = DataframeContentUsage.extract_collection_name(fqcn)
                if collection_name is not None:
                    collection_names.add(collection_name)

            if not collection_names:
                continue

            host_composite_id = f'{row.host_name}__{row.install_uuid}__{row.job_remote_id}'
            for collection_name in collection_names:
                records.append(
                    {
                        'collection_name': collection_name,
                        'host_name': row.host_name,
                        'host_composite_id': host_composite_id,
                        'task_runs': row.task_runs,
                        'duration': 0,
                    }
                )

        if not records:
            return None

        return pd.DataFrame.from_records(records, columns=self.COLLECTIONS_LONG_COLUMNS)

    def _build_data_section_usage_by_collections(self, current_row, ws, dataframe, indirects=None):
        header_font = Font(name=self.FONT, size=10, color=self.BLACK_COLOR_HEX, bold=True)
        value_font = Font(name=self.FONT, size=10, color=self.BLACK_COLOR_HEX)

        # Merge indirect managed node usage into the direct content-usage frame so
        # collection-level host counts include indirect nodes. No-op when there is
        # no indirect data (default None), preserving the direct-only behavior.
        indirect_long = self._build_indirect_collections_long(indirects)
        if indirect_long is not None:
            direct_long = dataframe[self.COLLECTIONS_LONG_COLUMNS]
            dataframe = pd.concat([direct_long, indirect_long], ignore_index=True)

        # Take the content explorer dataframe and extract specific group by
        agg_dict = {
            'host_runs_unique': ('host_name', 'nunique'),
            'host_runs': ('host_composite_id', 'nunique'),
            'task_runs': ('task_runs', 'sum'),
            'duration': ('duration', 'sum'),
        }

        ccsp_report_dataframe = dataframe.groupby(['collection_name'], dropna=False).agg(**agg_dict)

        # Rename the columns based on the template
        ccsp_report_dataframe = ccsp_report_dataframe.reset_index()

        rename_columns = {
            'collection_name': 'Collection name',
            'host_runs_unique': self.HOST_RUNS_UNIQUE,
            'host_runs': self.HOST_RUNS,
            'task_runs': self.NUM_OF_TASKS_OR_RUNS,
            'duration': self.DURATION,
        }

        ccsp_report_dataframe = ccsp_report_dataframe.rename(columns=rename_columns)

        row_counter = 0
        rows = dataframe_to_rows(ccsp_report_dataframe, index=False)
        for r_idx, row in enumerate(rows, current_row):
            for c_idx, value in enumerate(row, 1):
                cell = ws.cell(row=r_idx, column=c_idx)
                cell.value = value

                if row_counter == 0:
                    # set header style
                    cell.font = header_font
                    rd = ws.row_dimensions[r_idx]
                    rd.height = 25
                else:
                    # set value style
                    cell.font = value_font

            row_counter += 1

        return current_row + row_counter

    def _build_data_section_usage_by_roles(self, current_row, ws, dataframe):
        header_font = Font(name=self.FONT, size=10, color=self.BLACK_COLOR_HEX, bold=True)
        value_font = Font(name=self.FONT, size=10, color=self.BLACK_COLOR_HEX)

        # Take the content explorer dataframe and extract specific group by
        agg_dict = {
            'host_runs_unique': ('host_name', 'nunique'),
            'host_runs': ('host_composite_id', 'nunique'),
            'task_runs': ('task_runs', 'sum'),
            'duration': ('duration', 'sum'),
        }

        ccsp_report_dataframe = dataframe.groupby(['role_name'], dropna=False).agg(**agg_dict)

        # Rename the columns based on the template
        ccsp_report_dataframe = ccsp_report_dataframe.reset_index()

        rename_columns = {
            'role_name': 'Role name',
            'host_runs_unique': self.HOST_RUNS_UNIQUE,
            'host_runs': self.HOST_RUNS,
            'task_runs': self.NUM_OF_TASKS_OR_RUNS,
            'duration': self.DURATION,
        }

        ccsp_report_dataframe = ccsp_report_dataframe.rename(columns=rename_columns)

        row_counter = 0
        rows = dataframe_to_rows(ccsp_report_dataframe, index=False)
        for r_idx, row in enumerate(rows, current_row):
            for c_idx, value in enumerate(row, 1):
                cell = ws.cell(row=r_idx, column=c_idx)
                cell.value = value
                # cell.border = dotted_border

                if row_counter == 0:
                    # set header style
                    cell.font = header_font
                    rd = ws.row_dimensions[r_idx]
                    rd.height = 25
                else:
                    # set value style
                    cell.font = value_font

            row_counter += 1

        return current_row + row_counter

    def _build_data_section_usage_by_modules(self, current_row, ws, dataframe):
        header_font = Font(name=self.FONT, size=10, color=self.BLACK_COLOR_HEX, bold=True)
        value_font = Font(name=self.FONT, size=10, color=self.BLACK_COLOR_HEX)

        # Take the content explorer dataframe and extract specific group by
        agg_dict = {
            'host_runs_unique': ('host_name', 'nunique'),
            'host_runs': ('host_composite_id', 'nunique'),
            'task_runs': ('task_runs', 'sum'),
            'duration': ('duration', 'sum'),
        }

        ccsp_report_dataframe = dataframe.groupby(['module_name'], dropna=False).agg(**agg_dict)

        # Rename the columns based on the template
        ccsp_report_dataframe = ccsp_report_dataframe.reset_index()

        rename_columns = {
            'module_name': 'Module name',
            'host_runs_unique': self.HOST_RUNS_UNIQUE,
            'host_runs': self.HOST_RUNS,
            'task_runs': self.NUM_OF_TASKS_OR_RUNS,
            'duration': self.DURATION,
        }

        ccsp_report_dataframe = ccsp_report_dataframe.rename(columns=rename_columns)

        row_counter = 0
        rows = dataframe_to_rows(ccsp_report_dataframe, index=False)
        for r_idx, row in enumerate(rows, current_row):
            for c_idx, value in enumerate(row, 1):
                cell = ws.cell(row=r_idx, column=c_idx)
                cell.value = value

                if row_counter == 0:
                    # set header style
                    cell.font = header_font
                    rd = ws.row_dimensions[r_idx]
                    rd.height = 25
                else:
                    # set value style
                    cell.font = value_font

            row_counter += 1

        return current_row + row_counter
