"""Settle a write-ahead row from an account's Hive history.

The LasseCash jobs and the refund job share these helpers. Each one writes a
row before it signs, and each one must decide on the same grounds whether the
history proves a broadcast present or absent.
"""

from datetime import datetime, timedelta, timezone

BLOCK_INTERVAL_S = 3

# Longest transaction expiration in seconds. The LasseCash jobs pass it to
# make_hive. A transaction that no block includes before it expires can never
# be included.
TX_EXPIRATION_S = 300

# Magi applies a Hive-included call within a few blocks. A BROADCAST row still
# without a verdict after this long is settled without one. A PENDING row is
# checked against account history only after this long, so the timeout must
# exceed TX_EXPIRATION_S.
CONFIRM_TIMEOUT = timedelta(minutes=30)

# The account-history search for a PENDING row's broadcast starts this long
# before broadcast_at, and needs irreversible blocks this long past the
# transaction's expiration, to absorb clock skew between this host and Hive.
BROADCAST_SEARCH_MARGIN = timedelta(minutes=10)


def utcnow():
    """Naive UTC at whole seconds, matching the DATETIME columns.

    The columns drop fractional seconds. A value with microseconds therefore
    reads back smaller than itself, and replace_stakers' `checked_at < now`
    cleanup would delete the snapshot it had just written.
    """
    return datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)


class HistoryNotCovered(Exception):
    """The account history cannot prove yet that a broadcast is absent."""


def chain_time(value):
    """Naive UTC datetime of a Hive time string or datetime, as the DATETIME columns hold it."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value.rstrip("Z"))
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def last_irreversible_time(hv):
    """Block time of the node's last irreversible block, as naive UTC.

    The dynamic global properties hold the head block time only, so the time
    is the head time less one block interval per block between the two.
    """
    props = hv.get_dynamic_global_properties()
    behind = props["head_block_number"] - props["last_irreversible_block_num"]
    return chain_time(props["time"]) - timedelta(seconds=BLOCK_INTERVAL_S * behind)


def expiration_margin(attempted):
    """The time past which a transaction sent at `attempted` can no longer be included."""
    return attempted + timedelta(seconds=TX_EXPIRATION_S) + BROADCAST_SEARCH_MARGIN


def tx_expired(hv, attempted):
    """True when the last irreversible block is past the expiration margin of `attempted`."""
    return last_irreversible_time(hv) > expiration_margin(attempted)


def find_in_history(hv, account, attempted, matches, account_history):
    """Return the trx_id of the op that `matches`, or None when history proves it absent.

    account_history(name) yields the account's ops of the wanted type, newest first;
    it is called only once the expiration check passes. None proves that the
    broadcast never reached the chain, so it comes only from a history that
    covers the transaction's whole life:

    - the node's last irreversible block is past the transaction's expiration;
    - the walk reaches an operation older than the search start.

    Otherwise it raises HistoryNotCovered and the row stays as it is. A node
    can answer a lagging history, or an empty one that nectar walks as an
    account without operations.
    """
    since = attempted - BROADCAST_SEARCH_MARGIN
    expired = expiration_margin(attempted)
    irreversible = last_irreversible_time(hv)
    if irreversible <= expired:
        raise HistoryNotCovered(
            f"last irreversible block {irreversible:%Y-%m-%d %H:%M:%S} is not past "
            f"the expiration margin {expired:%Y-%m-%d %H:%M:%S}"
        )
    for op in account_history(account):
        if chain_time(op["timestamp"]) < since:
            return None
        if matches(op):
            return op["trx_id"]
    raise HistoryNotCovered(f"account history ends after {since:%Y-%m-%d %H:%M:%S}")
