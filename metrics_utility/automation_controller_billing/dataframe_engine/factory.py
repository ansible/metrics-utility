"""Factory for creating the set of dataframe engines appropriate for a given report type."""

from metrics_utility.automation_controller_billing.dataframe_engine.dataframe_collection_status import DataframeCollectionStatus
from metrics_utility.automation_controller_billing.dataframe_engine.dataframe_content_usage import DataframeContentUsage
from metrics_utility.automation_controller_billing.dataframe_engine.dataframe_inventory_scope import DataframeInventoryScope
from metrics_utility.automation_controller_billing.dataframe_engine.dataframe_jobhost_summary_usage import DataframeJobhostSummaryUsage
from metrics_utility.automation_controller_billing.dataframe_engine.db_dataframe_host_metric import DBDataframeHostMetric
from metrics_utility.exceptions import NotSupportedFactory


# Per-engine merge strategy defaults. main_host stays on per_batch because the
# accumulate regroup measured a 0.78x regression at 1M rows.
DEFAULT_MERGE_STRATEGIES = {
    'job_host_summary': 'accumulate',
    'main_jobevent': 'accumulate',
    'main_host': 'per_batch',
}


class Factory:  # DataframeFactory
    """Creates the dict of dataframe engines required for the given report type."""

    def __init__(self, extractor, month=None, extra_params=None):
        """Initialise the dataframe factory.

        Args:
            extractor: An extractor instance used to load tarballs.
            month: A :class:`datetime.date` overriding the reporting month from extra_params.
            extra_params: Dict of configuration parameters (report_type, deduplicator, etc.).
        """
        self.extractor = extractor
        self.extra_params = extra_params if extra_params is not None else {}
        self.month = month if month is not None else self.extra_params.get('month_since')

    def _engine_kwargs(self, engine_name, kwargs):
        """Return per-engine kwargs with the default merge strategy applied.

        An explicit caller-provided ``extra_params['merge_strategy']`` wins over
        the per-engine default. Each engine receives its own ``extra_params``
        copy so one engine's strategy cannot leak into another.
        """
        extra_params = kwargs['extra_params'].copy()
        extra_params.setdefault('merge_strategy', DEFAULT_MERGE_STRATEGIES[engine_name])
        return {**kwargs, 'extra_params': extra_params}

    def create(self):
        """Return a dict of dataframe engine instances for the configured report type.

        Returns:
            Dict mapping dataframe names (e.g. ``'job_host_summary'``) to
            :class:`~.base.Base` engine instances.

        Raises:
            :exc:`~metrics_utility.exceptions.NotSupportedFactory`: For unknown report types.
        """
        report_type = self.extra_params['report_type']

        kwargs = {
            'extractor': self.extractor,
            'month': self.month,
            'extra_params': self.extra_params,
        }

        if report_type == 'CCSP':
            return {
                'job_host_summary': DataframeJobhostSummaryUsage(**self._engine_kwargs('job_host_summary', kwargs)),
                'main_jobevent': DataframeContentUsage(**self._engine_kwargs('main_jobevent', kwargs)),
                'main_host': DataframeInventoryScope(**self._engine_kwargs('main_host', kwargs)),
            }

        if report_type == 'CCSPv2':
            return {
                'job_host_summary': DataframeJobhostSummaryUsage(**self._engine_kwargs('job_host_summary', kwargs)),
                'main_jobevent': DataframeContentUsage(**self._engine_kwargs('main_jobevent', kwargs)),
                'main_host': DataframeInventoryScope(**self._engine_kwargs('main_host', kwargs)),
                'data_collection_status': DataframeCollectionStatus(**kwargs),
            }

        if report_type == 'RENEWAL_GUIDANCE':
            return {'host_metric': DBDataframeHostMetric(**kwargs)}

        raise NotSupportedFactory(f'Factory for {report_type} not supported')
