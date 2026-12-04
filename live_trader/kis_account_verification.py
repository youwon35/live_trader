"""Public-only preparation envelopes around bounded private account reads."""
from __future__ import annotations

from trading_runtime.portfolio_observation import KIS_US_ACCOUNT_ECHO_STATUSES

from .kis_account_inventory_observation import validate_inventory_summary

SCHEMA = 'kis-account-inventory-preparation/v1'
FLAGS = {'fullAccountReady': False, 'financialReady': False, 'orderAuthorityGranted': False}


def inventory_preparation(summary=None, *, us_account_echo=None):
    checked = validate_inventory_summary(summary) if summary is not None else None
    result = {'schemaVersion': SCHEMA,
        'status': 'OBSERVED_LIMITED_SCOPES' if checked is not None else 'UNAVAILABLE',
        'inventory': checked, **FLAGS}
    if us_account_echo is not None:
        if (checked is None or not isinstance(us_account_echo, str)
                or us_account_echo not in KIS_US_ACCOUNT_ECHO_STATUSES
                or (us_account_echo != 'UNAVAILABLE'
                    and (checked['freshnessStatus'] != 'WITHIN_LOCAL_15_SECOND_BOUNDARY'
                         or checked['scopes'][2]['paginationStatus'] != 'COMPLETE'
                         or checked['scopes'][2]['rowCount'] == 0))):
            raise ValueError('KIS_ACCOUNT_INVENTORY_ECHO_STATUS_INVALID')
        result['usAccountEcho'] = us_account_echo
    return result


def validate_inventory_preparation(value):
    expected_fields = {'schemaVersion', 'status', 'inventory', *FLAGS}
    if (type(value) is not dict or set(value) - {'usAccountEcho'} != expected_fields
            or any(value.get(key) is not False for key in FLAGS)):
        raise ValueError('KIS_ACCOUNT_INVENTORY_PUBLIC_PREPARATION_INVALID')
    expected = inventory_preparation(value['inventory'], us_account_echo=value.get('usAccountEcho'))
    if value != expected:
        raise ValueError('KIS_ACCOUNT_INVENTORY_PUBLIC_PREPARATION_INVALID')
    return expected
