"""Write-ahead issuance log helpers for `token_issuance_log`.

Every HSBIDAO issuance path commits an intent row before broadcasting. The
broadcast is the only step that cannot be rolled back, so a row that never
reaches SUCCESS is HELD at PENDING: it keeps blocking a re-issue of the same
thing until something proves the operation's fate. See THE REMIT in
hsbi_token_snapshot for what is allowed to constitute that proof.

rationale is the durable, never-rewritten reason an issuance happened (pik,
Pending Balance Conversion, Unit Conversion, Management). It is always written
by the code that initiates the issuance and is never inferred from the chain.
"""

from datetime import datetime, timezone

PENDING_TRX_PLACEHOLDER = "PENDING"
UNCAPTURED_TRX_PLACEHOLDER = "N/A"

# hivesbi.parse_hist_op issues this rationale. Nothing retries a Unit Conversion,
# because the source transfer op is never reprocessed, so its rows never settle
# as FAILURE automatically (see fail_pending_with_proven_non_inclusion).
UNIT_CONVERSION_RATIONALE = "Unit Conversion"


def utcnow():
    return datetime.now(timezone.utc)


def issue_trx_id(tx):
    return tx.get("trx_id") or tx.get("transaction_id") or UNCAPTURED_TRX_PLACEHOLDER


def insert_pending_issuance(
    conn, recipient, units, rationale, source_trx_id=None, issued_at=None
):
    issued_at = issued_at or utcnow()
    result = conn.exec_driver_sql(
        """
        INSERT INTO token_issuance_log
            (trx_id, recipient, units, issued_at, status, error_message, rationale, source_trx_id)
        VALUES (%s, %s, %s, %s, 'PENDING', NULL, %s, %s)
        """,
        (PENDING_TRX_PLACEHOLDER, recipient, units, issued_at, rationale, source_trx_id),
    )
    return result.lastrowid


def mark_issuance_success(conn, log_id, trx_id):
    conn.exec_driver_sql(
        """
        UPDATE token_issuance_log
        SET status = 'SUCCESS', trx_id = %s, error_message = NULL
        WHERE id = %s
        """,
        (trx_id, log_id),
    )


def mark_issuance_failure(conn, log_id, error_message):
    """Settle a write-ahead row as FAILURE: no transaction exists for it.

    trx_id is reset from the PENDING placeholder insert_pending_issuance wrote to
    UNCAPTURED_TRX_PLACEHOLDER, because a broadcast that failed has no
    transaction. Leaving 'PENDING' on a settled row would break the invariant
    every FAILURE row in prod satisfies today - trx_id = 'N/A' means exactly "no
    transaction" - and audit queries that read it that way would stop seeing
    these rows.
    """
    conn.exec_driver_sql(
        """
        UPDATE token_issuance_log
        SET status = 'FAILURE', trx_id = %s, error_message = %s
        WHERE id = %s
        """,
        (UNCAPTURED_TRX_PLACEHOLDER, error_message, log_id),
    )


def record_pending_error(conn, log_id, error_message):
    """Keep a row PENDING (so it still guards against re-issue) but note the error.

    A broadcast that raised may still have reached the chain, so we do not assume
    failure here. The error is stored rather than acted on: it is the evidence
    fail_pending_with_proven_non_inclusion reads later, and failing a row that did
    reach the chain re-issues tokens that already exist.
    """
    conn.exec_driver_sql(
        "UPDATE token_issuance_log SET error_message = %s WHERE id = %s",
        (error_message, log_id),
    )


# Errors that prove the transaction was rejected during validation and therefore
# can never appear in a block. For these the usual "it might still have landed"
# caution does not apply, and holding the row PENDING is actively harmful: the row
# blocks its (recipient, rationale) in issue_balance_tokens, so the member stops
# being paid while the row waits on an absence that was certain at broadcast time.
#
# The bar for adding a marker here is that the node rejected the operation
# deterministically before inclusion. Anything ambiguous — timeouts, transport
# failures, dropped connections, unknown errors — must stay PENDING, because
# failing a row that did reach the chain re-issues tokens that already exist.
# Hive caps an account at 5 custom_json operations per block. The 6th is
# asserted away when the node applies it, so it is never included.
BLOCK_LIMIT_MARKER = "HIVE_CUSTOM_OP_BLOCK_LIMIT"

NEVER_REACHED_CHAIN_MARKERS = (BLOCK_LIMIT_MARKER,)


# hivesbi.issue.TokenIssuer starts an error message with this prefix when a
# transient error was raised before custom_json was called: in the Hive Engine
# token lookup or the recipient account lookup. No operation was signed, so none
# can reach the chain. A permanent lookup error gets no prefix, so its row stays
# PENDING and alerts (hivesbi.issue.is_transient_lookup_error). The check is a
# prefix check, not a
# substring check, because a node error can echo operation text such as a memo,
# and only TokenIssuer writes this prefix at the start of a message.
NEVER_BROADCAST_PREFIX = "HSBI_NEVER_BROADCAST: "


def never_reached_chain(error_message):
    """True when the broadcast error proves the operation was never included."""
    if not error_message:
        return False
    text = str(error_message)
    if text.startswith(NEVER_BROADCAST_PREFIX):
        return True
    return any(marker in text for marker in NEVER_REACHED_CHAIN_MARKERS)


def record_broadcast_error(conn, log_id, error_message):
    """Record a raised broadcast against its write-ahead row.

    Fails the row outright when the error proves the operation never reached the
    chain, so the next cycle simply re-issues it; otherwise leaves it PENDING,
    where it blocks a re-issue until an operator settles it. Returns the
    resulting status.
    """
    if never_reached_chain(error_message):
        mark_issuance_failure(conn, log_id, error_message)
        return "FAILURE"
    record_pending_error(conn, log_id, error_message)
    return "PENDING"


def fail_pending_with_proven_non_inclusion(conn):
    """Fail every PENDING row whose recorded error already proves non-inclusion.

    record_pending_error stores the raised broadcast error on the row, so a row
    stuck from before record_broadcast_error existed still carries the proof of
    its own rejection in `error_message`. Reading it costs one read and a
    keyed UPDATE and no network, where discovering the same fact from chain
    history costs a scan whose reach has to be stretched over the row's whole age.

    This is the same decision record_broadcast_error makes at broadcast time,
    made late: the marker list is the single bar for both, so adding a marker
    also retroactively clears historical rows carrying that error. It is the only
    thing that clears a stuck row without an operator, which is why the bar for
    adding a marker is proof of rejection before inclusion and nothing weaker.

    The match is made in Python by never_reached_chain, not by SQL LIKE, so the
    two paths are literally the same predicate. A LIKE pattern built from a
    marker would also read `_` and `%` inside it as wildcards, matching messages
    record_broadcast_error would have left PENDING — and failing a row whose
    broadcast did reach the chain re-issues tokens that already exist.

    Rows are then updated by primary key. The alternative — one UPDATE with the
    predicate in its WHERE clause — has no index to use (`status` is not
    indexed on its own) and so takes next-key locks across the whole table
    while the unified webserver is reading it.

    `AND status = 'PENDING'` re-checks the status the SELECT matched on. The
    SELECT reads a snapshot but the UPDATE reads current committed data, so
    without it a row that another connection settled as SUCCESS in between would
    be overwritten to FAILURE — and that row's balance is already debited, so the
    member would lose the tokens and the log would deny they were ever issued.
    The guard makes the transition PENDING -> FAILURE and nothing else.

    Unit Conversion rows are skipped. The next cycle re-issues a pik, Pending
    Balance Conversion or Management FAILURE row from its balance or its cap.
    Nothing re-issues a Unit Conversion, so a FAILURE row there leaves the
    member's converted units unpaid and raises no alert. A PENDING row reaches
    warn_stuck_pending, and an operator settles it.

    Returns the number of rows actually failed, straight from the UPDATE, so a
    row that settled underneath is reported as not-failed rather than counted.
    """
    if not NEVER_REACHED_CHAIN_MARKERS:
        return 0

    rows = conn.exec_driver_sql(
        """
        SELECT id, error_message FROM token_issuance_log
        WHERE status = 'PENDING' AND error_message IS NOT NULL
          AND (rationale IS NULL OR rationale <> %s)
        """,
        (UNIT_CONVERSION_RATIONALE,),
    ).fetchall()

    doomed = [row[0] for row in rows if never_reached_chain(row[1])]
    if not doomed:
        return 0

    placeholders = ", ".join(["%s"] * len(doomed))
    result = conn.exec_driver_sql(
        f"""
        UPDATE token_issuance_log
        SET status = 'FAILURE', trx_id = %s
        WHERE id IN ({placeholders}) AND status = 'PENDING'
        """,
        (UNCAPTURED_TRX_PLACEHOLDER, *doomed),
    )
    return result.rowcount


def has_issuance_for_source(conn, source_trx_id, rationale):
    """True when the origin transaction already has a live issuance row.

    PENDING (in flight, or held because nothing has proved its fate) and SUCCESS
    rows both block a re-issue for the same source transaction; a FAILURE row
    (provably never on chain) does not, so a genuine retry stays possible.
    """
    count = conn.exec_driver_sql(
        """
        SELECT COUNT(*) FROM token_issuance_log
        WHERE source_trx_id = %s AND rationale = %s
          AND status IN ('PENDING', 'SUCCESS')
        """,
        (source_trx_id, rationale),
    ).scalar()
    return bool(count)


def log_issuance(
    conn,
    trx_id,
    recipient,
    units,
    status,
    rationale,
    error_message=None,
    source_trx_id=None,
    issued_at=None,
):
    """Append a terminal (SUCCESS/FAILURE) issuance row.

    Retained for legacy tests and historical compatibility; new issuance paths
    should use insert_pending_issuance followed by mark_issuance_success.
    """
    issued_at = issued_at or utcnow()
    conn.exec_driver_sql(
        """
        INSERT INTO token_issuance_log
            (trx_id, recipient, units, issued_at, status, error_message, rationale, source_trx_id)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (trx_id, recipient, units, issued_at, status, error_message, rationale, source_trx_id),
    )
