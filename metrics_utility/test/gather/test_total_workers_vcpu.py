from datetime import UTC, datetime
from unittest.mock import MagicMock, mock_open, patch

import pytest

from metrics_utility.automation_controller_billing.collectors import (
    PROMETHEUS_DEFAULT_URL,
    _validate_prometheus_url,
    cli_total_workers_vcpu,
)
from metrics_utility.exceptions import MetricsException, MissingRequiredEnvVar
from metrics_utility.library.collectors.others.total_workers_vcpu import get_hour_boundaries
from metrics_utility.library.collectors.util import DictOutput
from metrics_utility.test.util import temporary_env, utcdt


class TestTotalWorkersVcpu:
    """Test suite for the cli_total_workers_vcpu collector function."""

    def test_returns_none_when_not_in_optional_collectors(self):
        """Test that the function returns None when total_workers_vcpu is not in optional collectors."""
        with patch('metrics_utility.automation_controller_billing.collectors.get_optional_collectors') as mock_get:
            mock_get.return_value = []
            result = cli_total_workers_vcpu(None, None, DictOutput())
            assert result is None

    def test_raises_missing_required_env_var_when_cluster_name_not_set(self):
        """Test that the function raises MissingRequiredEnvVar when METRICS_UTILITY_CLUSTER_NAME is not set."""
        with patch('metrics_utility.automation_controller_billing.collectors.get_optional_collectors') as mock_get:
            mock_get.return_value = ['total_workers_vcpu']
            with temporary_env({'METRICS_UTILITY_CLUSTER_NAME': None}):
                with pytest.raises(MissingRequiredEnvVar) as exc_info:
                    cli_total_workers_vcpu(None, None, DictOutput())

                assert 'environment variable METRICS_UTILITY_CLUSTER_NAME is not set' in str(exc_info.value)

    def test_returns_hardcoded_value_when_usage_based_billing_disabled(self):
        """Test that the function returns hardcoded value when METRICS_UTILITY_USAGE_BASED_METERING_ENABLED is not set or false (default behavior)."""
        with (
            patch('metrics_utility.automation_controller_billing.collectors.get_optional_collectors') as mock_get,
            patch('metrics_utility.automation_controller_billing.collectors.total_workers_vcpu') as mock_tw_vcpu,
        ):
            mock_get.return_value = ['total_workers_vcpu']

            # Mock the collector
            mock_collector = MagicMock()
            mock_info = {
                'cluster_name': 'test-cluster',
                'total_workers_vcpu': 1,
                'usage_based_billing_enabled': False,
                'collection_timestamp': '2024-01-01T00:00:00.000Z',
                'start_timestamp': '2024-01-01T00:00:00.000Z',
                'end_timestamp': '2024-01-01T00:59:59.999Z',
            }
            mock_collector.gather.return_value = mock_info
            mock_tw_vcpu.return_value = mock_collector

            # Test when not set (default behavior)
            with temporary_env(
                {
                    'METRICS_UTILITY_CLUSTER_NAME': 'test-cluster',
                    'METRICS_UTILITY_PROMETHEUS_URL': None,
                }
            ):
                result = cli_total_workers_vcpu(None, None, DictOutput())
                assert result['cluster_name'] == 'test-cluster'
                assert result['total_workers_vcpu'] == 1
                assert result['timestamp'] == '2024-01-01T00:59:59.999Z'
                assert mock_tw_vcpu.call_args[1]['prometheus_url'] == PROMETHEUS_DEFAULT_URL
                assert mock_tw_vcpu.call_args[1]['token'] is None
                assert mock_tw_vcpu.call_args[1]['ca_cert_path'] is None

    def test_raises_exception_when_total_workers_vcpu_is_none(self):
        """Test that the function raises MetricsException when total_workers_vcpu is None."""
        with (
            patch('metrics_utility.automation_controller_billing.collectors.get_optional_collectors') as mock_get,
            patch('metrics_utility.automation_controller_billing.collectors.total_workers_vcpu') as mock_tw_vcpu,
            patch('metrics_utility.automation_controller_billing.collectors.os.path.exists', return_value=True),
            patch('builtins.open', mock_open(read_data='test-token\n')),
        ):
            mock_get.return_value = ['total_workers_vcpu']

            # Mock the collector to return None for total_workers_vcpu
            mock_collector = MagicMock()
            mock_info = None
            mock_collector.gather.return_value = mock_info
            mock_tw_vcpu.return_value = mock_collector

            with temporary_env({'METRICS_UTILITY_CLUSTER_NAME': 'test-cluster', 'METRICS_UTILITY_USAGE_BASED_METERING_ENABLED': 'true'}):
                with pytest.raises(MetricsException) as exc_info:
                    cli_total_workers_vcpu(None, None, DictOutput())

                assert 'No data available yet' in str(exc_info.value)

    def test_successful_call_with_metering_enabled(self):
        """Test successful call when usage based metering is enabled."""
        with (
            patch('metrics_utility.automation_controller_billing.collectors.get_optional_collectors') as mock_get,
            patch('metrics_utility.automation_controller_billing.collectors.total_workers_vcpu') as mock_tw_vcpu,
            patch('metrics_utility.automation_controller_billing.collectors.os.path.exists', return_value=True),
            patch('builtins.open', mock_open(read_data='test-token\n')),
        ):
            mock_get.return_value = ['total_workers_vcpu']

            # Mock the collector
            mock_collector = MagicMock()
            mock_info = {
                'cluster_name': 'test-cluster',
                'total_workers_vcpu': 16,
                'usage_based_billing_enabled': True,
                'collection_timestamp': '2024-01-01T00:00:00.000Z',
                'start_timestamp': '2024-01-01T00:00:00.000Z',
                'end_timestamp': '2024-01-01T00:59:59.999Z',
                'promql_query': 'max_over_time(...)',
                'timeline': [],
            }
            mock_collector.gather.return_value = mock_info
            mock_tw_vcpu.return_value = mock_collector

            with temporary_env(
                {
                    'METRICS_UTILITY_CLUSTER_NAME': 'test-cluster',
                    'METRICS_UTILITY_USAGE_BASED_METERING_ENABLED': 'true',
                    'METRICS_UTILITY_PROMETHEUS_URL': 'https://prometheus.example.com:9090',
                }
            ):
                result = cli_total_workers_vcpu(None, None, DictOutput())
                assert result['cluster_name'] == 'test-cluster'
                assert result['total_workers_vcpu'] == 16

    @pytest.mark.parametrize('url', ['http://prometheus.example.com:9090', 'http://prometheus:9090', 'http://10.0.0.1:9090'])
    def test_rejects_remote_http_prometheus_url(self, url):
        with patch('metrics_utility.automation_controller_billing.collectors.get_optional_collectors') as mock_get:
            mock_get.return_value = ['total_workers_vcpu']

            with temporary_env(
                {
                    'METRICS_UTILITY_CLUSTER_NAME': 'test-cluster',
                    'METRICS_UTILITY_USAGE_BASED_METERING_ENABLED': 'true',
                    'METRICS_UTILITY_PROMETHEUS_URL': url,
                }
            ):
                output = DictOutput()
                with pytest.raises(ValueError, match='must use HTTPS'):
                    cli_total_workers_vcpu(None, None, output)

    @pytest.mark.parametrize(
        'url',
        [
            'http://localhost:9090',
            'http://mock-prometheus:9090',
            'http://prometheus-server-service.prometheus:80',
            'https://prometheus.example.com:9090',
        ],
    )
    def test_allows_local_http_and_https_prometheus_url(self, url):
        _validate_prometheus_url(url)


class TestGetHourBoundaries:
    """Test suite for the get_hour_boundaries helper function."""

    def test_get_hour_boundaries_calculation(self):
        """Test that get_hour_boundaries correctly calculates previous hour boundaries."""
        # Test with a specific timestamp: 2023-12-25 15:30:45 UTC
        current_ts = utcdt('2023-12-25T15:30:45').timestamp()

        prev_hour_start, prev_hour_end = get_hour_boundaries(current_ts)

        # Previous hour should be 14:00:00 to 14:59:59.999
        expected_prev_hour_start = utcdt('2023-12-25T14:00:00').timestamp()
        expected_prev_hour_end = utcdt('2023-12-25T14:59:59.999').timestamp()

        assert prev_hour_start == pytest.approx(expected_prev_hour_start, rel=0, abs=1e-6)
        assert prev_hour_end == pytest.approx(expected_prev_hour_end, rel=0, abs=1e-6)

    def test_get_hour_boundaries_at_hour_boundary(self):
        """Test get_hour_boundaries when current time is exactly at hour boundary."""
        # Test at exactly 15:00:00
        current_ts = utcdt('2023-12-25T15:00:00').timestamp()

        prev_hour_start, prev_hour_end = get_hour_boundaries(current_ts)

        # Previous hour should be 14:00:00 to 14:59:59.999
        expected_prev_hour_start = utcdt('2023-12-25T14:00:00').timestamp()
        expected_prev_hour_end = utcdt('2023-12-25T14:59:59.999').timestamp()

        assert prev_hour_start == pytest.approx(expected_prev_hour_start, rel=0, abs=1e-6)
        assert prev_hour_end == pytest.approx(expected_prev_hour_end, rel=0, abs=1e-6)

    def test_get_hour_boundaries_different_times(self):
        """Test get_hour_boundaries with different times throughout the day."""
        test_cases = [
            # (hour, expected_prev_hour)
            (1, 0),  # 01:xx -> previous hour is 00:xx
            (12, 11),  # 12:xx -> previous hour is 11:xx
            (23, 22),  # 23:xx -> previous hour is 22:xx
        ]

        for current_hour, expected_prev_hour in test_cases:
            test_datetime = datetime(2023, 12, 25, current_hour, 30, 0, tzinfo=UTC)
            current_ts = test_datetime.timestamp()

            prev_hour_start, prev_hour_end = get_hour_boundaries(current_ts)

            expected_prev_hour_start = datetime(2023, 12, 25, expected_prev_hour, 0, 0, tzinfo=UTC).timestamp()
            expected_prev_hour_end = datetime(2023, 12, 25, expected_prev_hour, 59, 59, 999000, tzinfo=UTC).timestamp()

            assert prev_hour_start == pytest.approx(expected_prev_hour_start, rel=0, abs=1e-6)
            assert prev_hour_end == pytest.approx(expected_prev_hour_end, rel=0, abs=1e-6)
