"""Broadcast pacing: one transaction per second per account.

hivesbi.settings.make_hive installs pace_broadcasts on every Hive client, so
every transaction of every job passes through it: transfers, votes, replies,
reward claims, Hive Engine operations and Magi calls (ruling of 2026-12-22,
docs/agent/memory/broadcast-pacing-all-transactions.md). Never build a Hive
client without make_hive, or its broadcasts are not paced.

This module imports no nectar code, so the pacing can be tested without it.
"""

import time

from hivesbi.issuance_log import BLOCK_LIMIT_MARKER

# Hive rejects the 6th custom_json an account broadcasts inside one 3-second
# block ("Account hivesbi already submitted 5 custom json operation(s) this
# block"). The budget is per account per block, so no single loop can respect
# it. hsbi_token_snapshot alone drives three independent broadcast loops (pik,
# Pending Balance Conversion, Management), hivesbi/parse_hist_op adds Unit
# Conversion, and a Magi exit sends one custom_json per pool. The pacing
# therefore lives at the one place every broadcast passes through.
#
# One second between broadcast starts puts at most 3 transactions in a block,
# leaving headroom for whatever another process broadcasts from the same
# account.
#
# This is deliberately slower than the limit strictly requires, and the cost is
# real: the scheme it replaced slept 3s every 5 issuances (0.6 s/issuance), so at
# the measured peak (~766 issuances per 144-minute cycle) hsbi_token_snapshot now
# spends ~12.8 min per cycle pacing instead of ~7.7 min, and sbirunner.sh is
# sequential — every downstream job, hsbi_upvote_post_comment included, starts
# that much later. 0.75 would still keep 4 ops/block. The extra margin is kept
# because the ceiling is shared with processes this one cannot see, and losing a
# broadcast to the block limit costs a FAILED row and a step or member that
# waits a cycle.
#
# The interval is measured at finalizeOp, the call that signs and broadcasts,
# not at the start of a job's own helper. nectarengine's Wallet.issue and
# Wallet.transfer first query the Hive Engine API and the recipient's Hive
# account. Before 2026-12, the throttle ran ahead of those lookups, so a slow
# lookup followed by fast lookups put several broadcasts inside one block,
# although the average stayed at one per second.
BROADCAST_MIN_INTERVAL = 1.0

# The 5-op limit counts this account's ops in the node's pending pool that no
# block has included yet. A rejection therefore means 5 ops are still waiting,
# and every broadcast fails the same way until a block includes them. One second
# later is usually the same block. A missed block (6 s) also produces this
# state at one op per second. So after a rejection the account waits two block
# intervals before the next broadcast, and the broadcasts after it go out this
# cycle instead of failing one by one.
BLOCK_LIMIT_HOLD_OFF = 6.0

# Keyed by account name, measured from the START of the previous broadcast so
# the network round trip counts toward the interval instead of being added on
# top of it. Module state, so the pacing survives a rebuilt Hive client.
_last_broadcast_started: dict[str, float] = {}

# Keyed by account name: the monotonic time before which no broadcast starts,
# set by hold_off_after_block_limit.
_hold_off_until: dict[str, float] = {}


def throttle_broadcast(account_name: str) -> None:
    """Block until `account_name` may safely broadcast another transaction."""
    previous = _last_broadcast_started.get(account_name)
    ready_times = [
        t
        for t in (
            None if previous is None else previous + BROADCAST_MIN_INTERVAL,
            _hold_off_until.get(account_name),
        )
        if t is not None
    ]
    if ready_times:
        wait = max(ready_times) - time.monotonic()
        if wait > 0:
            time.sleep(wait)
    _last_broadcast_started[account_name] = time.monotonic()


def hold_off_after_block_limit(account_name: str) -> None:
    """Delay the next broadcast of `account_name` by BLOCK_LIMIT_HOLD_OFF."""
    _hold_off_until[account_name] = time.monotonic() + BLOCK_LIMIT_HOLD_OFF


def pace_broadcasts(hive):
    """Pace every transaction this Hive client broadcasts. Returns the client.

    Every nectar operation (transfer, vote, reply, claim_reward_balance,
    custom_json) signs and broadcasts through `finalizeOp`, so the gate on that
    method covers them all.
    """
    raw_finalize_op = hive.finalizeOp

    def paced_finalize_op(ops, account, permission, **kwargs):
        name = account if isinstance(account, str) else account["name"]
        throttle_broadcast(name)
        try:
            return raw_finalize_op(ops, account, permission, **kwargs)
        except Exception as e:
            if BLOCK_LIMIT_MARKER in str(e):
                hold_off_after_block_limit(name)
            raise

    hive.finalizeOp = paced_finalize_op
    return hive
