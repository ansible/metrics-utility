"""Report saver that uploads a spreadsheet to an S3-compatible object store."""

import os
import tempfile

from metrics_utility.automation_controller_billing.base.s3_handler import S3Handler
from metrics_utility.logger import logger


class ReportSaverS3:
    """Saves the generated report by uploading it to an S3 bucket."""

    LOG_PREFIX = '[ReportSaverS3]'

    def __init__(self, extra_params):
        """Initialise the S3 report saver.

        Args:
            extra_params: Dict containing ``'report_spreadsheet_destination_path'``
                and S3 connection parameters.
        """
        self.extra_params = extra_params

        self.report_spreadsheet_destination_path = self.extra_params['report_spreadsheet_destination_path']

        self.s3_handler = S3Handler(params=self.extra_params)

    def report_exist(self):
        """Check whether the report file already exists in S3.

        Returns:
            True if at least one object is found at the destination key.
        """
        return len(list(self.s3_handler.list_files(self.report_spreadsheet_destination_path))) > 0

    def save(self, report_spreadsheet):
        """Save the rendered spreadsheet to a temporary file and upload it to S3.

        Workbook serialization errors and unexpected upload errors propagate to
        the caller. A known S3 upload failure (the handler returns ``False``)
        is reported as an explicit ``False`` return value.

        Args:
            report_spreadsheet: A rendered spreadsheet with a ``save`` method.

        Returns:
            None on success, False if the upload to S3 failed.
        """
        with tempfile.TemporaryDirectory(prefix='report_saver_billing_data_') as temp_dir:
            local_report_path = os.path.join(temp_dir, 'report')
            report_spreadsheet.save(local_report_path)

            uploaded = self.s3_handler.upload_file(local_report_path, self.report_spreadsheet_destination_path)

        if uploaded is False:
            # S3Handler already logged the underlying error
            return False

        logger.info(f'Report sent into S3 bucket into path: {self.report_spreadsheet_destination_path}')
