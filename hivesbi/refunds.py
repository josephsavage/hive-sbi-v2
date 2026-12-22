"""Write-ahead refunds of HBD for units that a sender's shares do not cover.

An HBD transfer to steembasicincome is a unit transfer request (1 unit per
0.001 HBD), never an enrollment (ruling of 2026-12-22). hivesbi.parse_hist_op
moves the units that the sender's shares cover and refunds the rest from here.

refund_log holds one row per broadcast attempt (docs/agent/money-safety.md):

- record_refund commits a PENDING row before anything is signed. The source op
  (the receiving account and the op's index in that account's history)
  identifies the refund, so an op that is read twice is refunded once.
- send_refund stamps broadcast_at in its own transaction and then broadcasts.
  A PENDING row without broadcast_at was therefore never signed, and a later
  run can send it.
- settle_refunds looks each broadcast up in the refund account's Hive history.
  Found: CONFIRMED. Proven absent: FAILED, and a new row makes the next
  attempt, up to MAX_ATTEMPTS.

The refund account does not hold enough HBD for most refund sizes. A refund it
cannot pay becomes FAILED with manual_due = 1 and prints one ALERT: line. An
operator pays it by hand and records the payment with hsbi_refunds.py.
"""

import logging
from datetime import timedelta

from hivesbi.chain_history import CONFIRM_TIMEOUT, HistoryNotCovered, chain_time, utcnow
from hivesbi.issuance_log import UNCAPTURED_TRX_PLACEHOLDER, issue_trx_id, never_reached_chain
from hivesbi.issue import TokenIssuer

LOG = "refunds"
log = logging.getLogger(__name__)

PENDING = "PENDING"
BROADCAST = "BROADCAST"
CONFIRMED = "CONFIRMED"
FAILED = "FAILED"

# Attempts for one source op before an operator takes over (ruling of 2026-12-22).
MAX_ATTEMPTS = 3

# An unsettled row older than this prints an ALERT line on every run. The age
# matches hsbi_token_snapshot STUCK_PENDING_AGE.
STUCK_REFUND_AGE = timedelta(hours=6)

ABSENT = "broadcast expired without reaching the chain"
MIGRATION = "sql/20261222_refund_log.sql"

_COLUMNS = (
    "id", "source_account", "source_index", "source_trx_id", "attempt", "recipient", "amount",
    "symbol", "memo", "sender_account", "status", "manual_due", "trx_id", "error_message",
    "broadcast_at", "created_at", "updated_at",
)
_SELECT = f"SELECT {', '.join(_COLUMNS)} FROM refund_log"

_issuers = {}


# --- the rule switch -----------------------------------------------------------
def unit_only_from(conf_setup):
    """When HBD became unit transfers only (naive UTC), from the configuration row.

    The migration sets the time. An op before it keeps the old result. Raises
    when the value is missing, so no transfer is processed before the
    migration has run.
    """
    value = (conf_setup or {}).get("hbd_unit_only_from")
    if value is None:
        raise RuntimeError(f"configuration.hbd_unit_only_from is not set; apply {MIGRATION}")
    return chain_time(value)


# --- refund_log ----------------------------------------------------------------
def _rows(result):
    return [dict(zip(_COLUMNS, row)) for row in result.fetchall()]


def get_refund(conn, row_id):
    rows = _rows(conn.exec_driver_sql(f"{_SELECT} WHERE id = %s", (row_id,)))
    return rows[0] if rows else None


def refund_for_source(conn, source_account, source_index):
    """The latest refund row of one source op, or None."""
    rows = _rows(conn.exec_driver_sql(
        f"{_SELECT} WHERE source_account = %s AND source_index = %s "
        "ORDER BY attempt DESC LIMIT 1", (source_account, source_index)))
    return rows[0] if rows else None


def refunds_with_status(conn, statuses):
    marks = ", ".join(["%s"] * len(statuses))
    return _rows(conn.exec_driver_sql(
        f"{_SELECT} WHERE status IN ({marks}) ORDER BY id", tuple(statuses)))


def refunds_to_pay(conn):
    """The refunds that wait for an operator."""
    return _rows(conn.exec_driver_sql(f"{_SELECT} WHERE manual_due = 1 ORDER BY id"))


def _refunds_to_retry(conn):
    """FAILED rows with no later attempt that no operator holds."""
    return _rows(conn.exec_driver_sql(
        f"{_SELECT} r WHERE status = 'FAILED' AND manual_due = 0 AND NOT EXISTS ("
        "SELECT 1 FROM refund_log n WHERE n.source_account = r.source_account "
        "AND n.source_index = r.source_index AND n.attempt > r.attempt) ORDER BY id"))


def _insert_refund(conn, now, **fields):
    names = list(fields) + ["created_at", "updated_at"]
    marks = ", ".join(["%s"] * len(names))
    result = conn.exec_driver_sql(
        f"INSERT INTO refund_log ({', '.join(names)}) VALUES ({marks})",
        (*fields.values(), now, now))
    return result.lastrowid


def _update_refund(conn, row_id, now, **fields):
    assignments = ", ".join(f"{name} = %s" for name in fields)
    conn.exec_driver_sql(
        f"UPDATE refund_log SET {assignments}, updated_at = %s WHERE id = %s",
        (*fields.values(), now, row_id))


# --- alerts --------------------------------------------------------------------
def _describe(row):
    return (f"id={row['id']} to={row['recipient']} amount={row['amount']} {row['symbol']} "
            f"source={row['source_account']}/{row['source_index']} "
            f"source_trx={row['source_trx_id']}")


def _alert_manual(row, reason):
    print(f"ALERT: pay this refund by hand, then record it with hsbi_refunds.py: "
          f"{_describe(row)} reason={reason}")


# --- record and send -----------------------------------------------------------
def record_refund(db2, op, source_account, recipient, units, symbol, nominee, sender_account,
                  manual_reason=None, now=None):
    """Commit the refund of one source op before anything is signed. Returns (row, created).

    An op that already has a refund row gets no second one, whatever the
    status of that row: settle_refunds makes the later attempts. With
    manual_reason, or for an op without a history index, the row goes to an
    operator and the job never signs it.
    """
    now = now or utcnow()
    index = op.get("index") or None
    if index is None and not manual_reason:
        manual_reason = "the source op has no history index, so a second refund cannot be ruled out"
    memo = f"Refund: excess {symbol} for share transfer to {nominee} [ref {source_account}/{index}]"
    with db2.engine.begin() as conn:
        existing = refund_for_source(conn, source_account, index) if index else None
        if existing:
            return existing, False
        row_id = _insert_refund(
            conn, now, source_account=source_account, source_index=index,
            source_trx_id=op.get("trx_id"), attempt=1, recipient=recipient,
            amount=f"{units / 1000:.3f}", symbol=symbol, memo=memo,
            sender_account=sender_account, status=FAILED if manual_reason else PENDING,
            manual_due=int(bool(manual_reason)), error_message=manual_reason)
        row = get_refund(conn, row_id)
    if manual_reason:
        _alert_manual(row, manual_reason)
    return row, True


def get_issuer(account_name):
    """The TokenIssuer of the refund account, or None when it cannot be built (no key, no node)."""
    if account_name not in _issuers:
        try:
            _issuers[account_name] = TokenIssuer(account_name=account_name)
        except Exception as exc:  # noqa: BLE001 - the row stays PENDING and a later run sends it
            log.warning("Unable to initialize TokenIssuer for %s: %s", account_name, exc)
            _issuers[account_name] = None
    return _issuers[account_name]


def _available(issuer, symbol):
    issuer.hive_account.refresh()
    return float(issuer.hive_account.get_balance("available", symbol))


def send_refund(db2, row, now=None):
    """Broadcast one PENDING row that was never signed. Returns the row's new status.

    A balance below the amount signs nothing and hands the row to an operator.
    An error that proves the operation never reached the chain fails the row.
    Any other error keeps the row PENDING until the Hive history settles it.
    """
    if row["status"] != PENDING or row["broadcast_at"] is not None or row["manual_due"]:
        raise ValueError(f"refund id={row['id']} is not an unsent PENDING row")
    now = now or utcnow()
    issuer = get_issuer(row["sender_account"])
    if issuer is None:
        print(f"{LOG}: no issuer for {row['sender_account']}; refund waits: {_describe(row)}")
        return PENDING
    amount = float(row["amount"])
    try:
        available = _available(issuer, row["symbol"])
    except Exception as exc:  # noqa: BLE001 - nothing was signed, so a later run sends the row
        print(f"{LOG}: balance of {row['sender_account']} unreadable; refund waits: "
              f"{_describe(row)}: {exc}")
        return PENDING
    if available < amount:
        reason = f"insufficient balance: {row['sender_account']} holds {available:.3f} {row['symbol']}"
        with db2.engine.begin() as conn:
            _update_refund(conn, row["id"], now, status=FAILED, manual_due=1, error_message=reason)
        _alert_manual(row, reason)
        return FAILED

    with db2.engine.begin() as conn:
        _update_refund(conn, row["id"], now, broadcast_at=now)
    try:
        tx = issuer.transfer(row["recipient"], amount, asset_symbol=row["symbol"], memo=row["memo"])
    except Exception as exc:  # noqa: BLE001 - one failed refund must not stop the job
        error = str(exc)
        if never_reached_chain(error):
            _fail(db2, row, error, now)
            return FAILED
        with db2.engine.begin() as conn:
            _update_refund(conn, row["id"], now, error_message=error[:1000])
        print(f"{LOG}: refund broadcast unclear, the Hive history settles it: "
              f"{_describe(row)}: {error}")
        return PENDING
    trx_id = issue_trx_id(tx or {})
    with db2.engine.begin() as conn:
        _update_refund(conn, row["id"], now, status=BROADCAST,
                       trx_id=None if trx_id == UNCAPTURED_TRX_PLACEHOLDER else trx_id)
    print(f"{LOG}: refund sent: {_describe(row)} trx={trx_id}")
    return BROADCAST


def _fail(db2, row, error, now):
    """Mark a refund that is proven off chain FAILED. The last attempt goes to an operator."""
    last = row["attempt"] >= MAX_ATTEMPTS
    with db2.engine.begin() as conn:
        _update_refund(conn, row["id"], now, status=FAILED, manual_due=int(last),
                       error_message=error[:1000])
    if last:
        _alert_manual(row, f"{MAX_ATTEMPTS} attempts failed, last error: {error}")
    else:
        print(f"ALERT: FAILED refund attempt {row['attempt']} of {MAX_ATTEMPTS}, the job tries "
              f"again: {_describe(row)}: {error}")


# --- settle --------------------------------------------------------------------
def is_refund_op(op, row, parse_amount):
    """True when a Hive history transfer op is the refund in `row`.

    The memo names the source op, so two refunds of the same amount to the
    same member stay apart. parse_amount turns the op's amount into an object
    with a float value and a symbol.
    """
    if op.get("from") != row["sender_account"] or op.get("to") != row["recipient"] or \
            op.get("memo") != row["memo"]:
        return False
    amount = parse_amount(op["amount"])
    return amount.symbol == row["symbol"] and round(float(amount), 3) == round(float(row["amount"]), 3)


def settle_refunds(db2, find, now=None):
    """Settle every open refund row, then make the next attempt of each failed one.

    find(row) returns the trx_id of the row's transfer, returns None when the
    Hive history proves it absent, and raises HistoryNotCovered when the
    history cannot prove either yet. A PENDING row is never retried: only a
    proven FAILED row gets a new attempt.
    """
    now = now or utcnow()
    with db2.engine.begin() as conn:
        rows = refunds_with_status(conn, (PENDING, BROADCAST))
    for row in rows:
        try:
            _settle_refund(db2, row, find, now)
        except HistoryNotCovered as exc:
            print(f"{LOG}: refund {row['id']} stays {row['status']}: {exc}")
        except Exception as exc:  # noqa: BLE001 - one row must not block the others
            print(f"{LOG}: refund {row['id']} could not be settled: {type(exc).__name__}: {exc}")
    with db2.engine.begin() as conn:
        failed = _refunds_to_retry(conn)
    for row in failed:
        with db2.engine.begin() as conn:
            row_id = _insert_refund(
                conn, now, attempt=row["attempt"] + 1, status=PENDING, manual_due=0,
                **{name: row[name] for name in ("source_account", "source_index", "source_trx_id",
                                                "recipient", "amount", "symbol", "memo",
                                                "sender_account")})
            retry = get_refund(conn, row_id)
        send_refund(db2, retry, now)


def _settle_refund(db2, row, find, now):
    if row["broadcast_at"] is None:
        # Committed, never signed: the run that wrote the row ended before the broadcast.
        send_refund(db2, row, now)
        return
    if now - row["broadcast_at"] < CONFIRM_TIMEOUT:
        return
    trx_id = find(row)
    if trx_id is None:
        _fail(db2, row, row["error_message"] or ABSENT, now)
        return
    with db2.engine.begin() as conn:
        _update_refund(conn, row["id"], now, status=CONFIRMED, trx_id=trx_id, error_message=None)
    print(f"{LOG}: refund confirmed: {_describe(row)} trx={trx_id}")


def alert_stuck_refunds(db2, now=None):
    """Print an ALERT line for each unsettled row older than STUCK_REFUND_AGE. Returns the count."""
    now = now or utcnow()
    with db2.engine.begin() as conn:
        rows = refunds_with_status(conn, (PENDING, BROADCAST))
    stuck = [r for r in rows if now - (r["broadcast_at"] or r["created_at"]) >= STUCK_REFUND_AGE]
    for row in stuck:
        print(f"ALERT: stuck {row['status']} refund {_describe(row)} "
              f"broadcast_at={row['broadcast_at']} error={row['error_message']}")
    return len(stuck)


# --- operator ------------------------------------------------------------------
def record_manual_payment(db2, row_id, trx_id, transfers, apply, now=None):
    """Settle a refund that an operator paid by hand. Returns the row. Raises ValueError to refuse.

    transfers lists the transfer ops of transaction trx_id as (sender, recipient,
    amount, symbol). One of them must pay the refund's recipient the exact
    amount. Without apply the checks run and nothing is written.
    """
    now = now or utcnow()
    with db2.engine.begin() as conn:
        row = get_refund(conn, row_id)
        if row is None:
            raise ValueError(f"no refund with id {row_id}")
        if not row["manual_due"]:
            raise ValueError(f"refund {row_id} does not wait for an operator (status {row['status']})")
        used = conn.exec_driver_sql("SELECT id FROM refund_log WHERE trx_id = %s", (trx_id,)).scalar()
        if used:
            raise ValueError(f"transaction {trx_id} already settles refund {used}")
        wanted = (row["recipient"], round(float(row["amount"]), 3), row["symbol"])
        payer = next((s for s, to, amount, symbol in transfers
                      if (to, round(float(amount), 3), symbol) == wanted), None)
        if payer is None:
            raise ValueError(f"transaction {trx_id} holds no transfer of {row['amount']} "
                             f"{row['symbol']} to {row['recipient']}")
        if apply:
            _update_refund(conn, row_id, now, status=CONFIRMED, manual_due=0, trx_id=trx_id,
                           error_message=f"paid by hand from {payer}")
    return row
