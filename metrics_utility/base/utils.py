import os

from metrics_utility.logger import logger


def get_max_gather_period_days():
    """
    Get the maximum gather period in days from environment variable.
    Defaults to 28 days if not set or invalid.
    """
    MAX_GATHER_PERIOD_DAYS_DEFAULT = 28

    try:
        return int(os.getenv('METRICS_UTILITY_MAX_GATHER_PERIOD_DAYS', str(MAX_GATHER_PERIOD_DAYS_DEFAULT)))
    except (ValueError, TypeError):
        logger.error('METRICS_UTILITY_MAX_GATHER_PERIOD_DAYS can not be converted to an integer')
        # raise original exception
        raise


def get_optional_collectors():
    """
    Get the list of optional collectors from environment variable.
    Defaults to 'main_jobevent' if not set.
    """
    return list(filter(bool, os.getenv('METRICS_UTILITY_OPTIONAL_COLLECTORS', 'main_jobevent').strip(', \t').split(',')))


_TRUE_VALUES = frozenset({'1', 'true'})
_FALSE_VALUES = frozenset({'0', 'false', 'no', 'off', ''})


def bool_from_env(name, default=None):
    """
    Convert environment variable to boolean.
    Returns True for '1' or 'true', and False for '0', 'false', 'no', 'off',
    or an empty string (all case-insensitive). Unrecognized values return
    False and log a warning. Returns default if environment variable is not set.
    """
    s = os.getenv(name, None)
    if s is None:
        return default

    value = s.lower()
    if value in _TRUE_VALUES:
        return True

    if value not in _FALSE_VALUES:
        logger.warning(
            'Unrecognized boolean value %r for environment variable %s; treating it as False. '
            'Accepted true values: "1", "true". Accepted false values: "0", "false", "no", "off", and empty.',
            s,
            name,
        )

    return False
