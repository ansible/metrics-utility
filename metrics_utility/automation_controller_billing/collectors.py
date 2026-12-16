import json
import os

from urllib.parse import urlsplit

from django.db import connection
from django.db.utils import ProgrammingError
from django.utils.timezone import now, timedelta

from metrics_utility.automation_controller_billing.helpers import get_last_entries_from_db
from metrics_utility.base import register
from metrics_utility.base.utils import bool_from_env, get_max_gather_period_days, get_optional_collectors
from metrics_utility.exceptions import MetricsException, MissingRequiredEnvVar
from metrics_utility.library.collectors.controller import (
    config,
    config_django,
    controller_version_service,
    credentials_service,
    execution_environments,
    job_host_summary,
    job_host_summary_service,
    main_host,
    main_host_daily,
    main_hostmetric,
    main_indirectmanagednodeaudit,
    main_jobevent,
    main_jobevent_service,
    table_metadata,
    unified_jobs,
)
from metrics_utility.library.collectors.others import total_workers_vcpu
from metrics_utility.logger import logger


try:
    from psycopg.errors import UndefinedTable
except ImportError:

    class UndefinedTable(Exception):
        pass


"""
This module is used to define metrics collected by the gather_automation_controller_billing_data CLI command.
Each function is decorated with a key name, and should return a data structure that can be serialized to JSON,
or a list of CSV filenames.

    @register('something', '1.0')
    def cli_something(since, until, output):
        # either: the generated archive will contain a `something.json` w/ this JSON
        return output.dict({'some': 'json'}))
        # or: the generated archive(s) will contain a `something.csv` (numbered when more than one)
        return output.files(['tempfile.csv', 'tempfile2.csv']))

The since/until arguments are datetimes with timezone,
representing the start (included) and end (excluded) of the desired collection interval.
Some collectors will use them, others will not.
"""


def daily_slicing(key, last_gather, **kwargs):
    """Generate time slices aligned to calendar-day boundaries for hourly collectors.

    Yields ``(start, end)`` pairs that never cross a midnight boundary, each
    spanning at most ``METRICS_UTILITY_GATHER_INTERVAL_HOURS`` hours.

    Args:
        key: Collector key name used to look up the last-gathered entry.
        last_gather: Fallback datetime used when no entry exists for *key*.
        **kwargs: Accepts optional ``since`` and ``until`` datetimes, and an
            optional gather-scoped ``last_entries`` snapshot dict (supplied by
            the collector when opted in via ``uses_last_entries``). When
            ``last_entries`` is absent, the bookkeeping store is read directly
            (public direct-invocation behavior is unchanged).

    Yields:
        Tuple of ``(since, until)`` timezone-aware datetimes.
    """
    since, until = kwargs.get('since'), kwargs.get('until', now())
    if since is not None:
        last_entry = since
    else:
        horizon = until - timedelta(days=get_max_gather_period_days())
        last_entries = kwargs.get('last_entries')
        if last_entries is None:
            last_entries = get_last_entries_from_db()
        try:
            last_entry = max(last_entries.get(key) or last_gather, horizon)
        except TypeError:  # last_entries has a stale non-datetime entry for this collector
            last_entry = max(last_gather, horizon)

    start, end = last_entry, None
    start_beginning_of_next_day = start.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)

    # If the date range is over one day, we want first interval to contain the rest of the day
    # then we'll cycle by full days
    if until > start_beginning_of_next_day:
        yield (start, start_beginning_of_next_day)
        start = start_beginning_of_next_day

    while start < until:
        end = min(start + timedelta(days=1), until)
        yield (start, end)
        start = end


# Opt in to the gather-scoped last-entries snapshot supplied by Collection.slices(),
# so one gather run performs a single bookkeeping lookup shared by all sliced collectors.
daily_slicing.uses_last_entries = True


def until_slicing(_key, _last_gather, **kwargs):
    """Generate a single snapshot slice positioned at ``until - 1 second``.

    Used for snapshot collectors that always perform a full-table scan and
    should be stored in the last-second of the ``until`` partition.

    Args:
        _key: Unused collector key.
        _last_gather: Unused last-gather datetime.
        **kwargs: Accepts optional ``until`` datetime (defaults to now).

    Yields:
        A single ``(last_sec, last_sec)`` tuple.
    """
    # For tables where we always need to do a table full scan, ignoring since & until
    # Always store the inventory snapshot into the last daily partition (until - 1 second)
    until = kwargs.get('until', now())
    last_sec = until - timedelta(seconds=1)
    yield (last_sec, last_sec)


### shared collectors


@register('config', '2.0', format='json', config=True)
def cli_config(since, until, output):
    """Collect shared config once; the billing collector adds its provider metadata."""
    try:
        collector = config_django()
        return output.as_dict(collector)
    except Exception:
        logger.info('config_django unavailable, falling back to DB-based config collector')
        collector = config(db=connection)
        return output.as_dict(collector)


### CCSP & CCSPv2 collectors


@register('job_host_summary', '1.2', format='csv', fnc_slicing=daily_slicing)
def cli_job_host_summary(since, until, output):
    # enabled by default, disable using METRICS_UTILITY_DISABLE_JOB_HOST_SUMMARY_COLLECTOR=true
    if bool_from_env('METRICS_UTILITY_DISABLE_JOB_HOST_SUMMARY_COLLECTOR'):
        return None

    collector = job_host_summary(db=connection, since=since, until=until)
    return output.as_files(collector)


@register('main_host', '1.1', format='csv', fnc_slicing=until_slicing)
def cli_main_host(since, until, output):
    if 'main_host' not in get_optional_collectors():
        return None

    collector = main_host(db=connection)
    return output.as_files(collector)


@register('main_host_daily', '1.1', format='csv', fnc_slicing=daily_slicing)
def cli_main_host_daily(since, until, output):
    if 'main_host_daily' not in get_optional_collectors():
        return None

    collector = main_host_daily(db=connection, since=since, until=until)
    return output.as_files(collector)


@register('main_hostmetric', '1.1', format='csv', fnc_slicing=daily_slicing)
def cli_main_hostmetric(since, until, output):
    if 'main_hostmetric' not in get_optional_collectors():
        return None

    collector = main_hostmetric(db=connection, since=since, until=until)
    return output.as_files(collector)


@register('main_indirectmanagednodeaudit', '1.0', format='csv', fnc_slicing=daily_slicing)
def cli_main_indirectmanagednodeaudit(since, until, output):
    if 'main_indirectmanagednodeaudit' not in get_optional_collectors():
        return None

    # the table does not exist in 2.4, may be 2.6+
    try:
        collector = main_indirectmanagednodeaudit(db=connection, since=since, until=until)
        return output.as_files(collector)
    except (ProgrammingError, UndefinedTable) as e:
        logger.warning(
            'main_indirectmanagednodeaudit table missing in the database schema: %s. '
            'Falling back to behavior without indirect managed node audit data.',
            e,
        )
        return None


@register('main_jobevent', '1.0', format='csv', fnc_slicing=daily_slicing)
def cli_main_jobevent(since, until, output):
    if 'main_jobevent' not in get_optional_collectors():
        return None

    collector = main_jobevent(db=connection, since=since, until=until)
    return output.as_files(collector)


### vcpu prometheus collector


PROMETHEUS_DEFAULT_URL = 'https://prometheus-k8s.openshift-monitoring.svc.cluster.local:9091'
K8S_TOKEN_PATH = '/var/run/secrets/kubernetes.io/serviceaccount/token'
K8S_CA_CERT_PATH = '/var/run/secrets/kubernetes.io/serviceaccount/service-ca.crt'


def prometheus_token():
    """Bearer token for Prometheus - METRICS_UTILITY_PROMETHEUS_TOKEN overrides the in-cluster
    service-account token, so we can gather against a local/mock Prometheus (see ./run-vcpu)."""
    token = os.getenv('METRICS_UTILITY_PROMETHEUS_TOKEN')
    if token is not None:
        token = token.strip()
        if not token:
            raise MetricsException('Unable to retrieve the token from METRICS_UTILITY_PROMETHEUS_TOKEN')
        return token

    if not os.path.exists(K8S_TOKEN_PATH):
        raise MetricsException(f'Service account token not found at {K8S_TOKEN_PATH}')

    with open(K8S_TOKEN_PATH) as f:
        token = f.read().strip()
    if not token:
        raise MetricsException(f'Unable to retrieve the token for the current service account from {K8S_TOKEN_PATH}')

    return token


def prometheus_ca_cert_path():
    """CA cert used to verify Prometheus TLS - METRICS_UTILITY_PROMETHEUS_CA_CERT_PATH overrides
    the in-cluster service CA. An empty string uses the default trust store."""
    ca_cert_path = os.getenv('METRICS_UTILITY_PROMETHEUS_CA_CERT_PATH', K8S_CA_CERT_PATH)
    if ca_cert_path and not os.path.exists(ca_cert_path):
        raise MetricsException(f'CA_CERT not found at {ca_cert_path}')

    return ca_cert_path


def _validate_prometheus_url(url):
    """Require a valid HTTP(S) Prometheus URL.

    The default URL is HTTPS. HTTP is supported when the URL is explicitly
    configured for a trusted internal endpoint, such as the SaaS Prometheus
    service or the local compose mock.
    """
    parsed_url = urlsplit(url.rstrip('/'))
    if not parsed_url.netloc:
        raise ValueError('Prometheus URL must include a valid hostname')

    if parsed_url.scheme not in {'http', 'https'}:
        raise ValueError('Prometheus URL must use HTTP or HTTPS')


def _resolve_prometheus_url(log_info):
    """Return the configured Prometheus URL or the in-cluster default."""
    url = os.getenv('METRICS_UTILITY_PROMETHEUS_URL')
    if url:
        return url

    log_info('environment variable METRICS_UTILITY_PROMETHEUS_URL is not set, default %s will be assigned', PROMETHEUS_DEFAULT_URL)
    return PROMETHEUS_DEFAULT_URL


def _resolve_prometheus_credentials():
    """Return the token and CA path while preserving service-account failure order."""
    if os.getenv('METRICS_UTILITY_PROMETHEUS_TOKEN') is None and not os.path.exists(K8S_TOKEN_PATH):
        raise MetricsException(f'Service account token not found at {K8S_TOKEN_PATH}')

    ca_cert_path = prometheus_ca_cert_path()
    token = prometheus_token()
    return token, ca_cert_path


@register('total_workers_vcpu', '1.0', format='json', fnc_slicing=until_slicing)
def cli_total_workers_vcpu(since, until, output):
    if 'total_workers_vcpu' not in get_optional_collectors():
        return None

    cluster_name = os.getenv('METRICS_UTILITY_CLUSTER_NAME')
    red_hat_org_id = os.getenv('METRICS_UTILITY_RED_HAT_ORG_ID')  # only used for log messages
    metering_enabled = bool_from_env('METRICS_UTILITY_USAGE_BASED_METERING_ENABLED', False)

    log_prefix = f'[METRICS_UTILITY_VCPU]: cluster_name: {cluster_name}, red_hat_org_id: {red_hat_org_id}'

    def log_error(fmt, *data):
        logger.error(f'%s, {fmt}', log_prefix, *data)

    def log_warning(fmt, *data):
        logger.warning(f'%s, {fmt}', log_prefix, *data)

    def log_info(fmt, *data):
        logger.info(f'%s, {fmt}', log_prefix, *data)

    def log_info_data(info):
        # This message must always appear in the log regardless of the log level.
        log_info('info: %s', json.dumps(info))
        data = {
            'timestamp': info['end_timestamp'],
            'cluster_name': info['cluster_name'],
            'total_workers_vcpu': info['total_workers_vcpu'],
        }
        log_info('data: %s', json.dumps(data))
        return data

    if not cluster_name:
        log_error('environment variable METRICS_UTILITY_CLUSTER_NAME is not set')
        raise MissingRequiredEnvVar('environment variable METRICS_UTILITY_CLUSTER_NAME is not set')

    prometheus_url = _resolve_prometheus_url(log_info)

    # only require credentials when intending to talk to prometheus
    token = None
    ca_cert_path = None
    if metering_enabled:
        _validate_prometheus_url(prometheus_url)
        token, ca_cert_path = _resolve_prometheus_credentials()

    collector = total_workers_vcpu(
        cluster_name=cluster_name,
        metering_enabled=metering_enabled,
        prometheus_url=prometheus_url,
        ca_cert_path=ca_cert_path,
        token=token,
    )

    info = collector.gather()
    if info is None:
        log_warning('No data available yet, the cluster is probably running for less than an hour')
        raise MetricsException('No data available yet, the cluster is probably running for less than an hour')

    return output.dict(log_info_data(info))


### anonymized collectors


@register('controller_version_service', '1.4', format='csv', fnc_slicing=until_slicing)
def cli_controller_version_service(since, until, output):
    if 'controller_version_service' not in get_optional_collectors():
        return None

    collector = controller_version_service(db=connection)
    return output.as_files(collector)


@register('credentials_service', '1.4', format='csv', fnc_slicing=daily_slicing)
def cli_credentials_service(since, until, output):
    if 'credentials_service' not in get_optional_collectors():
        return None

    collector = credentials_service(db=connection, since=since, until=until)
    return output.as_files(collector)


@register('execution_environments', '1.4', format='csv', fnc_slicing=until_slicing)
def cli_execution_environments(since, until, output):
    if 'execution_environments' not in get_optional_collectors():
        return None

    collector = execution_environments(db=connection)
    return output.as_files(collector)


@register('job_host_summary_service', '1.4', format='csv', fnc_slicing=daily_slicing)
def cli_job_host_summary_service(since, until, output):
    if 'job_host_summary_service' not in get_optional_collectors():
        return None

    collector = job_host_summary_service(db=connection, since=since, until=until)
    return output.as_files(collector)


@register('main_jobevent_service', '1.4', format='csv', fnc_slicing=daily_slicing)
def cli_main_jobevent_service(since, until, output):
    if 'main_jobevent_service' not in get_optional_collectors():
        return None

    collector = main_jobevent_service(db=connection, since=since, until=until)
    return output.as_files(collector)


@register('table_metadata', '1.4', format='csv', fnc_slicing=until_slicing)
def cli_table_metadata(since, until, output):
    if 'table_metadata' not in get_optional_collectors():
        return None

    collector = table_metadata(db=connection)
    return output.as_files(collector)


@register('unified_jobs', '1.4', format='csv', fnc_slicing=daily_slicing)
def cli_unified_jobs(since, until, output):
    if 'unified_jobs' not in get_optional_collectors():
        return None

    collector = unified_jobs(db=connection, since=since, until=until)
    return output.as_files(collector)
