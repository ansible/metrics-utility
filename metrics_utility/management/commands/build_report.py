import datetime
import os

from argparse import RawDescriptionHelpFormatter

from django.core.management.base import BaseCommand

from metrics_utility.automation_controller_billing.dataframe_engine.factory import Factory as DataframeFactory
from metrics_utility.automation_controller_billing.dedup.factory import Factory as DedupFactory
from metrics_utility.automation_controller_billing.extract.factory import Factory as ExtractorFactory
from metrics_utility.automation_controller_billing.report.factory import Factory as ReportFactory
from metrics_utility.automation_controller_billing.report_saver.factory import Factory as ReportSaverFactory
from metrics_utility.exceptions import BadRequiredEnvVar, BadShipTarget, FailedToSaveReport, MissingRequiredEnvVar
from metrics_utility.logger import debug, logger
from metrics_utility.management.validation import (
    date_format_text,
    handle_directory_ship_target,
    handle_env_validation,
    handle_month,
    handle_not_crc,
    handle_not_s3,
    handle_s3_ship_target,
    parse_number_of_days,
    validate_build_params,
)


def get_report_path(ship_path, date):
    """Return the directory path for storing the monthly report.

    Args:
        ship_path: Root data directory (``METRICS_UTILITY_SHIP_PATH``).
        date: A date or datetime object identifying the report month.

    Returns:
        String path ``<ship_path>/reports/<YYYY>/<MM>``.
    """
    year = date.strftime('%Y')
    month = date.strftime('%m')

    return f'{ship_path}/reports/{year}/{month}'


def get_organization_filter():
    """Return the METRICS_UTILITY_ORGANIZATION_FILTER value with a trailing semicolon stripped.

    Returns:
        The filter string, or None if the environment variable is not set or empty.
    """
    # handle None or empty string
    if not os.getenv('METRICS_UTILITY_ORGANIZATION_FILTER'):
        return None
    return os.getenv('METRICS_UTILITY_ORGANIZATION_FILTER').rstrip(';')


def _set_report_destination(extra_params, ship_path, opt_since, opt_until, month, opt_month, output_format):
    """Set the report period and destination, returning any date range."""
    report_type = extra_params['report_type']
    if opt_since is not None:
        since_date = opt_since.date()
        until_date = opt_until.date() if opt_until else datetime.date.today()
        extra_params['since_date'] = since_date
        extra_params['until_date'] = until_date
        extra_params['report_period'] = f'{since_date}, {until_date}'
        extra_params['report_spreadsheet_destination_path'] = os.path.join(
            get_report_path(ship_path, until_date),
            f'{report_type}-{since_date}--{until_date}.{output_format}',
        )
        return since_date, until_date

    extra_params['report_period'] = opt_month
    extra_params['report_spreadsheet_destination_path'] = os.path.join(
        get_report_path(ship_path, month),
        f'{report_type}-{opt_month}.{output_format}',
    )
    return None, None


def _log_no_billing_data(opt_since, opt_month, since_date, until_date):
    if opt_since is not None:
        logger.info(f'No billing data for input date range {since_date}--{until_date}')
    else:
        logger.info(f'No billing data for month {opt_month}')


class Command(BaseCommand):
    """
    Build Report
    """

    help = 'Build Report'
    help_texts = {
        'since': (f'Start date for collection, including. {date_format_text.format(name="since")}'),
        'until': (f'End date for collection, including. {date_format_text.format(name="until")}'),
        'month': (
            'Month the report will be generated for, with format YYYY-MM. '
            "If this parameter is not provided, the previous month's report will be generated if it does not already exist."
        ),
        'ephemeral': (
            'Duration in months or days to determine if host is ephemeral. '
            'Months are considered as 30 days in duration. '
            'Example: --ephemeral=3months, or --ephemeral=3days'
        ),
        'force': ('With this option, the existing reports will be overwritten if running this command again.'),
        'format': 'Report output format: xlsx (default) or ods.',
        'verbose': ('Print debug information to console.'),
    }

    def create_parser(self, prog_name, subcommand, **kwargs):
        return super().create_parser(
            prog_name,
            subcommand,
            # ensure newlines are preserved in descriptions and epilog
            formatter_class=RawDescriptionHelpFormatter,
            epilog='\n'.join(
                [
                    'ENVIRONMENT',
                    '',
                    '  Core Configuration:',
                    "    METRICS_UTILITY_REPORT_TYPE (required): one of 'CCSPv2', 'CCSP', 'RENEWAL_GUIDANCE' - determines which kind of report we're generating",
                    "    METRICS_UTILITY_SHIP_TARGET (required): one of 'directory', 's3', 'controller_db' - input/output mechanism",
                    '    METRICS_UTILITY_SHIP_PATH (required): local or s3 directory path, input tarballs in path/data/, output reports in path/reports/',
                    '',
                    '  Optional Configuration:',
                    "    METRICS_UTILITY_DEDUPLICATOR (optional): one of 'ccsp', 'renewal', 'ccsp-experimental' - choice of deduplication algorithm",
                    '    METRICS_UTILITY_ORGANIZATION_FILTER (optional): CCSPv2 only, semicolon-separated list of org names to filter by',
                    '    METRICS_UTILITY_PRICE_PER_NODE (optional): price per node multiplier for cost calculations',
                    '    METRICS_UTILITY_OPTIONAL_CCSP_REPORT_SHEETS (optional): enables optional report sheets, comma-separated list',
                    '    REPORT_RENEWAL_GUIDANCE_DEDUP_ITERATIONS (optional): max dedup iterations for renewal guidance (default: 3)',
                    '',
                    '  Report Customization (Optional):',
                    '    METRICS_UTILITY_REPORT_SKU (optional): SKU identifier for the report',
                    '    METRICS_UTILITY_REPORT_SKU_DESCRIPTION (optional): SKU description for the report',
                    '    METRICS_UTILITY_REPORT_H1_HEADING (optional): main heading for the report',
                    '    METRICS_UTILITY_REPORT_COMPANY_NAME (optional): company name for the report',
                    '    METRICS_UTILITY_REPORT_EMAIL (optional): contact email for the report',
                    '    METRICS_UTILITY_REPORT_RHN_LOGIN (optional): Red Hat Network login for the report',
                    '    METRICS_UTILITY_REPORT_PO_NUMBER (optional): purchase order number for the report',
                    '    METRICS_UTILITY_REPORT_COMPANY_BUSINESS_LEADER (optional): business leader name for the report',
                    '    METRICS_UTILITY_REPORT_COMPANY_PROCUREMENT_LEADER (optional): procurement leader name for the report',
                    '    METRICS_UTILITY_REPORT_END_USER_COMPANY_NAME (optional): end user company name for the report',
                    '    METRICS_UTILITY_REPORT_END_USER_CITY (optional): end user company city for the report',
                    '    METRICS_UTILITY_REPORT_END_USER_STATE (optional): end user company state for the report',
                    '    METRICS_UTILITY_REPORT_END_USER_COUNTRY (optional): end user company country for the report',
                    '',
                    '  S3 Configuration:',
                    '    METRICS_UTILITY_BUCKET_NAME (optional): S3 bucket name',
                    '    METRICS_UTILITY_BUCKET_ENDPOINT (optional): S3 endpoint URL',
                    '    METRICS_UTILITY_BUCKET_ACCESS_KEY (optional): S3 access key',
                    '    METRICS_UTILITY_BUCKET_SECRET_KEY (optional): S3 secret key',
                    '    METRICS_UTILITY_BUCKET_REGION (optional): S3 region',
                    '',
                ]
            ),
            **kwargs,
        )

    def add_arguments(self, parser):
        parser.add_argument('--month', dest='month', action='store', help=self.help_texts.get('month'))
        parser.add_argument('--since', dest='since', action='store', help=self.help_texts.get('since'))
        parser.add_argument('--until', dest='until', action='store', help=self.help_texts.get('until'))
        parser.add_argument('--ephemeral', dest='ephemeral', action='store', help=self.help_texts.get('ephemeral'))
        parser.add_argument('--force', dest='force', action='store_true', help=self.help_texts.get('force'))
        parser.add_argument('--format', dest='format', choices=('xlsx', 'ods'), default='xlsx', help=self.help_texts.get('format'))
        parser.add_argument('--verbose', dest='verbose', action='store_true', help=self.help_texts.get('verbose'))

    def handle(self, *args, **options):
        """Execute the build_report management command.

        Validates environment, resolves the reporting period, builds the
        appropriate dataframes, runs deduplication, generates the report,
        and saves it via the configured report saver.
        """
        if options.get('verbose'):
            debug()

        handle_env_validation('build')

        opt_since, opt_until = validate_build_params(options, self.help_texts)

        opt_month, month, next_month = handle_month(options.get('month') or None)
        opt_ephemeral = parse_number_of_days(options.get('ephemeral'))
        opt_force = options.get('force')
        output_format = options.get('format') or 'xlsx'
        if output_format not in ('xlsx', 'ods'):
            raise ValueError(f'Unsupported report format: {output_format}')

        ship_target = os.getenv('METRICS_UTILITY_SHIP_TARGET')

        storage_params = self._handle_ship_target(ship_target)
        extra_params = self._report_params()
        extra_params['opt_since'] = opt_since
        extra_params['opt_until'] = opt_until
        extra_params['ephemeral_days'] = opt_ephemeral
        extra_params['month_since'] = month
        extra_params['month_until'] = next_month
        extra_params['deduplicator'] = os.getenv('METRICS_UTILITY_DEDUPLICATOR') or None

        # Determine destination path for generated report and skip processing if it exists
        since_date, until_date = _set_report_destination(
            extra_params, storage_params['ship_path'], opt_since, opt_until, month, opt_month, output_format
        )

        report_saver_engine = ReportSaverFactory(
            ship_target, extra_params={**storage_params, 'report_spreadsheet_destination_path': extra_params['report_spreadsheet_destination_path']}
        ).create()

        if report_saver_engine.report_exist() and not opt_force:
            # If the monthly report already exists, skip the generation
            logger.info(
                'Skipping report generation, report: '
                f'{report_saver_engine.report_spreadsheet_destination_path} already exists. '
                'Use --force option to override the report.'
            )
            return

        extractor_params = {**storage_params, 'optional_sheets': extra_params['optional_sheets'], 'opt_since': opt_since}
        extractor = ExtractorFactory(ship_target, extractor_params).create()

        common = {'report_type': extra_params['report_type'], 'deduplicator': extra_params['deduplicator']}
        dataframe_params = {**common, 'month_since': month, 'since_date': since_date, 'until_date': until_date}
        dataframes = DataframeFactory(extractor=extractor, extra_params=dataframe_params).create()

        dedup_params = {**common, 'report_renewal_guidance_dedup_iterations': extra_params['report_renewal_guidance_dedup_iterations']}
        dedup = DedupFactory(dataframes=dataframes, extra_params=dedup_params).create()
        dataframes = dedup.run()

        if all(dataframe is None or dataframe.empty for _name, dataframe in dataframes.items()):
            _log_no_billing_data(opt_since, opt_month, since_date, until_date)
            return

        report_engine = ReportFactory(dataframes=dataframes, extra_params=extra_params).create()
        report_definition = report_engine.build_definition()
        if output_format == 'ods':
            from metrics_utility.automation_controller_billing.report.renderers.ods import render
        else:
            from metrics_utility.automation_controller_billing.report.renderers.xlsx import render

        report_spreadsheet = render(report_definition)
        if output_format == 'ods':
            # The rendered document no longer needs the builder or its shared
            # definition. Release both before serializing the ODS document.
            del report_engine, report_definition

        # Save the report to the configured destination
        if report_saver_engine.save(report_spreadsheet) is False:
            raise FailedToSaveReport(f'Could not save report into {ship_target}: {report_saver_engine.report_spreadsheet_destination_path}')
        logger.info(f'Report generated into {ship_target}: {report_saver_engine.report_spreadsheet_destination_path}')

    def _handle_ship_target(self, ship_target):
        """Validate and configure the ship target, returning base extra params.

        Args:
            ship_target: Value of METRICS_UTILITY_SHIP_TARGET.

        Returns:
            Dict of base parameters for the extractor and report saver.

        Raises:
            :exc:`~metrics_utility.exceptions.BadShipTarget`: For unrecognised values.
        """
        if ship_target in ['controller_db', 'directory']:
            # controller_db is just directory but with different extractor
            handle_not_crc()
            handle_not_s3()
            return handle_directory_ship_target()
        elif ship_target == 's3':
            handle_not_crc()
            return handle_s3_ship_target()
        else:
            allowed = ', '.join(['controller_db', 'directory', 's3'])
            raise BadShipTarget(f'Unexpected value for METRICS_UTILITY_SHIP_TARGET env var ({ship_target}), allowed values: {allowed}')

    @staticmethod
    def _report_params():
        """Read report configuration without including storage credentials."""
        report_type = os.getenv('METRICS_UTILITY_REPORT_TYPE')
        price_per_node = float(os.getenv('METRICS_UTILITY_PRICE_PER_NODE', 0))

        if not report_type:
            raise MissingRequiredEnvVar('Missing required env variable METRICS_UTILITY_REPORT_TYPE.')

        if report_type not in ['CCSP', 'CCSPv2', 'RENEWAL_GUIDANCE']:
            raise BadRequiredEnvVar(
                "Bad value for required env variable METRICS_UTILITY_REPORT_TYPE, allowed values are: ['CCSP', 'CCSPv2', 'RENEWAL_GUIDANCE']"
            )

        return {
            'report_type': report_type,
            'price_per_node': price_per_node,
            # XLSX specific params
            'report_sku': os.getenv('METRICS_UTILITY_REPORT_SKU', ''),
            'report_sku_description': os.getenv('METRICS_UTILITY_REPORT_SKU_DESCRIPTION', ''),
            'report_h1_heading': os.getenv('METRICS_UTILITY_REPORT_H1_HEADING', ''),
            'report_company_name': os.getenv('METRICS_UTILITY_REPORT_COMPANY_NAME', ''),
            'report_email': os.getenv('METRICS_UTILITY_REPORT_EMAIL', ''),
            'report_rhn_login': os.getenv('METRICS_UTILITY_REPORT_RHN_LOGIN', ''),
            'report_po_number': os.getenv('METRICS_UTILITY_REPORT_PO_NUMBER', ''),
            'report_company_business_leader': os.getenv('METRICS_UTILITY_REPORT_COMPANY_BUSINESS_LEADER', ''),
            'report_company_procurement_leader': os.getenv('METRICS_UTILITY_REPORT_COMPANY_PROCUREMENT_LEADER', ''),
            'report_end_user_company_name': os.getenv('METRICS_UTILITY_REPORT_END_USER_COMPANY_NAME', ''),
            'report_end_user_company_city': os.getenv('METRICS_UTILITY_REPORT_END_USER_CITY', ''),
            'report_end_user_company_state': os.getenv('METRICS_UTILITY_REPORT_END_USER_STATE', ''),
            'report_end_user_company_country': os.getenv('METRICS_UTILITY_REPORT_END_USER_COUNTRY', ''),
            # Renewal guidance specific params
            'report_renewal_guidance_dedup_iterations': os.getenv('REPORT_RENEWAL_GUIDANCE_DEDUP_ITERATIONS', '3'),
            'report_organization_filter': get_organization_filter(),
            # optional bits
            'optional_sheets': os.getenv(
                'METRICS_UTILITY_OPTIONAL_CCSP_REPORT_SHEETS',
                'ccsp_summary,managed_nodes,usage_by_organizations,usage_by_collections,usage_by_roles,usage_by_modules',
            )
            .rstrip(',')
            .split(','),
        }
