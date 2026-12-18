"""Round-trip LASSECASH between the LasseCash core pool and the Altera pool.

Runs last in sbirunner.sh. Each run:

1. settle_trips  - settle earlier PENDING/BROADCAST trips. A BROADCAST trip is
                   settled once Magi has a verdict (or CONFIRM_TIMEOUT passed):
                   the account's HBD and LASSECASH balances show which legs
                   landed, the swaps others made on either pool show whether
                   someone traded ahead of us, and the row gets the actual
                   amounts, failed_legs and an outcome flag. A PENDING trip
                   (the broadcast raised an unclear error) is looked up in the
                   account's Hive history once it has expired.
   alert_stuck_trips - print an ALERT line for each PENDING trip older than
                   STUCK_TRIP_AGE (6 hours).
2. trade         - read both pools and the account, plan one round trip (see
                   hivesbi/lassecash_arb.py for the sizing rules), dry-run it on
                   Magi, and broadcast it as one Hive transaction (buy,
                   allowance, sell) when the dry-run profit clears the floor.
                   No trip goes out while an earlier one is unsettled. After
                   two front-run or sandwich flags in a row, the run writes a
                   PAUSED row and makes no trip; that row ends the streak, so
                   the pause lasts one run.
                   The job never waits for the verdict: the next run settles.

0. safety      - before anything else, the Magi safety check
                   (hivesbi/magi_safety.py) reads the watched contracts, the
                   node release and consensus, and the withdrawal addresses,
                   and decides the cycle's level: none, pause, stop, or an
                   exit. Trading runs only at none. At an exit level the exits
                   phase pulls pool liquidity (and on a full exit sends HBD and
                   HIVE home) before the trade phase is skipped.

A failed phase prints its error and the next phase still runs. A failed
safety check never lets the trade phase run.

One instance at a time (ruling of 2026-12-18, see
docs/agent/memory/lassecash-single-instance.md): the job runs only from
sbirunner.sh. Never run it by hand while the runner loops: the unsettled-trip
check, the PENDING insert and the exit write-ahead take no lock, so two
instances can send two trips on one quote. The operator commands below sign
nothing and return before any phase, so they are safe to run by hand.

Operator commands (run by hand, then exit):
  --accept-baseline  make every value last seen the accepted baseline
  --clear-stop       lift a held stop or exit; the next cycle checks again
  --disable-trading  hold a stop that only --clear-stop lifts; a held
                     contract-upgrade stop then no longer ends by itself

Config (config.json, block `lassecash_arb`): `enabled` turns the job on;
`broadcast` lets it sign. With broadcast off the job records the trip it
would make as a SHADOW row and signs nothing. Broadcast is refused unless
`magi_safety.enabled` is on too. The safety check has its own blocks,
`magi_safety` (with `act`, which lets exits sign) and `magi_risk_assessment`.

LIVE: with broadcast on, this job signs custom_json with the account's ACTIVE
key and moves the account's HBD and LASSECASH on Magi.
"""

import argparse
import dataclasses
import json
import time
from datetime import datetime, timedelta, timezone

from hivesbi.issuance_log import issue_trx_id, never_reached_chain
from hivesbi.lassecash import CUSTOM_JSON_ID, utcnow
from hivesbi.lassecash_arb import (
    ALTERA,
    BROADCAST,
    BROADCAST_SEARCH_MARGIN,
    CONFIRM_TIMEOUT,
    CONFIRMED,
    CORE,
    CORE_BUY_ACTION,
    CORE_SELL_ACTION,
    FAILED,
    LEGS_BOTH,
    LEGS_NONE,
    PAUSED,
    PENDING,
    ROUTER_ACTION,
    SANDWICH_WINDOW_BLOCKS,
    SHADOW,
    STUCK_TRIP_AGE,
    TX_EXPIRATION_S,
    ArbSettings,
    altera_pool_from_state,
    build_call_json,
    build_trip_calls,
    classify_legs,
    core_pool_from_state,
    flag_outcome,
    front_run_streak,
    haircut,
    insert_pause_row,
    insert_trip_row,
    milli_to_hbd,
    other_swaps,
    parse_swap_ret,
    plan_trip,
    price_hbd_per_lc,
    rc_needed,
    recent_flags,
    size_trip_rc,
    trip_rows_with_status,
    unsettled_trip_count,
    units_to_lc,
    update_trip_row,
)
from hivesbi.magi import MagiClient, MagiError

LOG = "hsbi_lassecash_arb"

# Hive produces a block every 3 seconds.
BLOCK_INTERVAL_S = 3

CORE_STATE_KEYS = ["amm_lc", "amm_hbd"]
ALTERA_STATE_KEYS = ["r0", "r1", "fee", "a0n"]


class HistoryNotCovered(Exception):
    """The account history cannot prove yet that a trip's broadcast is absent."""


def chain_time(value):
    """Naive UTC datetime of a Hive time string or datetime, as the DATETIME columns hold it."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value.rstrip("Z"))
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def last_irreversible_time(hv):
    """Block time of the node's last irreversible block, as naive UTC."""
    props = hv.get_dynamic_global_properties()
    behind = props["head_block_number"] - props["last_irreversible_block_num"]
    return chain_time(props["time"]) - timedelta(seconds=BLOCK_INTERVAL_S * behind)


def is_trip_op(op, account, first_call):
    """True when a history op is the account's vsc.call carrying the trip's first call."""
    if op.get("id") != CUSTOM_JSON_ID or account not in (op.get("required_auths") or []):
        return False
    body = op.get("json")
    if isinstance(body, str):
        try:
            body = json.loads(body)
        except ValueError:
            return False
    return (
        isinstance(body, dict)
        and body.get("contract_id") == first_call["contract_id"]
        and body.get("action") == first_call["action"]
        and body.get("payload") == first_call["payload"]
    )


def is_exit_op(op, account, op_id, body):
    """True when a history op is the account's custom_json with this exit's id and body."""
    if op.get("id") != op_id or account not in (op.get("required_auths") or []):
        return False
    sent = op.get("json")
    if isinstance(sent, str):
        try:
            sent = json.loads(sent)
        except ValueError:
            return False
    return sent == body


def expiration_margin(attempted):
    """The time past which a transaction sent at `attempted` can no longer be included."""
    return attempted + timedelta(seconds=TX_EXPIRATION_S) + BROADCAST_SEARCH_MARGIN


def tx_expired(hv, attempted):
    """True when the last irreversible block is past the expiration margin of `attempted`."""
    return last_irreversible_time(hv) > expiration_margin(attempted)


def find_in_history(hv, account, attempted, matches, account_history):
    """Return the trx_id of the op that `matches`, or None when history proves it absent.

    account_history(name) yields the account's custom_json ops, newest first.
    None is returned only from a history that covers the transaction's whole
    life, as in hsbi_lassecash_vote: the last irreversible block is past the
    expiration, and the walk reached an op older than the search start.
    Otherwise HistoryNotCovered is raised and the row stays as it is.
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


def find_broadcast(hv, settings, row, account_history):
    """Return the trx_id that carried a PENDING trip, or None when history proves it absent."""
    first_call = json.loads(row["calls_json"])[0]
    return find_in_history(hv, settings.account, row["broadcast_at"] or row["updated_at"],
                           lambda op: is_trip_op(op, settings.account, first_call),
                           account_history)


def find_exit_broadcast(hv, settings, row, account_history):
    """Return the trx_id that carried an unsettled Magi exit row, or None when history proves it absent.

    run_exits writes the row's updated_at at the broadcast.
    """
    body = json.loads(row["body_json"])
    return find_in_history(hv, settings.account, row["updated_at"],
                           lambda op: is_exit_op(op, settings.account, row["op_id"], body),
                           account_history)


def read_balances(magi, settings):
    """The account's HBD (milli) and LASSECASH (1e8 units) on Magi."""
    return {
        "hbd": magi.account_hbd(settings.account),
        "lc": magi.token_balance(settings.token_id, settings.account),
    }


def list_swaps(magi, settings, from_block):
    """LASSECASH swap calls on both pools since from_block, as contract_calls items."""
    calls = magi.contract_calls(settings.core_contract_id, from_block,
                                (CORE_BUY_ACTION, CORE_SELL_ACTION))
    calls += magi.contract_calls(settings.router_id, from_block, (ROUTER_ACTION,))
    return calls


def _intent(row):
    return {
        "hbd_in": row["intended_hbd_in"],
        "lc_mid": row["intended_lc_mid"],
        "sell_units": row["intended_sell_units"],
        "hbd_out": row["intended_hbd_out"],
        "profit": row["intended_profit"],
    }


def _settle_broadcast(row, magi, settings, now):
    """The update that settles one BROADCAST trip, or None to wait for Magi's verdict.

    The balances are read now, a run or more after the broadcast. Anything
    else that moved the account's HBD or LASSECASH on Magi in between shows
    up as a deviation (usually flagged unexplained).
    """
    verdict = {"status": None, "height": None, "errors": []}
    if row["trx_id"]:
        verdict = magi.transaction_status(row["trx_id"])
    notes = []
    if verdict["status"] is None:
        if now - (row["broadcast_at"] or row["updated_at"]) < CONFIRM_TIMEOUT:
            return None
        notes.append("no Magi verdict after timeout; settled from balances")

    after = read_balances(magi, settings)
    intent = _intent(row)
    legs, actual = classify_legs(intent, json.loads(row["balances_before"]), after)
    if verdict["status"] == FAILED and legs == LEGS_NONE:
        # Magi's verdict decides the status. The balances rose from another
        # source, such as a curation claim or an exit's pool proceeds.
        legs = LEGS_BOTH
        actual = {"hbd_in": 0, "lc_mid": 0, "hbd_out": 0, "profit": 0}
        notes.append("Magi FAILED but balances rose; inflow from another source")

    trx_block = verdict["height"]
    swaps = []
    if row["quoted_block"] is not None:
        try:
            until = trx_block + SANDWICH_WINDOW_BLOCKS if trx_block is not None else None
            swaps = other_swaps(list_swaps(magi, settings, row["quoted_block"]),
                                settings, row["trx_id"], until)
        except MagiError as exc:
            notes.append(f"swap listing failed: {exc}")
    flag, flag_note = flag_outcome(row["direction"], intent, actual, legs,
                                   verdict["errors"], swaps, trx_block)
    if flag_note:
        notes.append(flag_note)
    if verdict["errors"]:
        notes.append("Magi: " + " | ".join(e.split("\n", 1)[0] for e in verdict["errors"]))

    return dict(
        status=CONFIRMED if legs == LEGS_NONE else FAILED,
        trx_block=trx_block,
        balances_after=json.dumps(after),
        actual_hbd_in=actual["hbd_in"],
        actual_lc_mid=actual["lc_mid"],
        actual_hbd_out=actual["hbd_out"],
        actual_profit=actual["profit"],
        deviation=actual["profit"] - intent["profit"],
        failed_legs=legs,
        fail_reason="; ".join(notes)[:1000] or None,
        outcome_flag=flag,
        other_swaps=json.dumps(swaps),
        settled_at=now,
    )


def _settle_pending(row, find, now):
    """The update for one PENDING trip, or None to wait. find may raise HistoryNotCovered."""
    attempted = row["broadcast_at"] or row["updated_at"]
    if now - attempted < CONFIRM_TIMEOUT:
        return None
    trx_id = find(row)
    if trx_id:
        # Settled from Magi and balances on the next run.
        return dict(status=BROADCAST, trx_id=trx_id)
    return dict(status=FAILED, failed_legs=LEGS_BOTH,
                fail_reason="broadcast expired without reaching the chain", settled_at=now)


def settle_trips(db2, magi, settings, find, now=None):
    """Settle PENDING and BROADCAST trips. An error on one row never stops the others."""
    now = now or utcnow()
    with db2.engine.begin() as conn:
        rows = trip_rows_with_status(conn, (PENDING, BROADCAST))
    for row in rows:
        try:
            if row["status"] == BROADCAST:
                update = _settle_broadcast(row, magi, settings, now)
            else:
                update = _settle_pending(row, find, now)
        except HistoryNotCovered as exc:
            print(f"{LOG}: trip {row['id']} stays PENDING: {exc}")
            continue
        except Exception as exc:  # noqa: BLE001 - one row must not block the others
            print(f"{LOG}: settling trip {row['id']} failed, row stays {row['status']}: {exc}")
            continue
        if update is None:
            continue
        with db2.engine.begin() as conn:
            update_trip_row(conn, row["id"], now, **update)
        detail = ""
        if "outcome_flag" in update:
            detail = (f" legs failed: {update['failed_legs']}, flag {update['outcome_flag']}, "
                      f"profit {milli_to_hbd(update['actual_profit'])} HBD")
        print(f"{LOG}: trip {row['id']} -> {update['status']}{detail}")


def alert_stuck_trips(db2, now=None):
    """Print an ALERT line for each PENDING trip older than STUCK_TRIP_AGE. Returns the count."""
    now = now or utcnow()
    with db2.engine.begin() as conn:
        rows = trip_rows_with_status(conn, (PENDING,))
    stuck = [r for r in rows if now - (r["broadcast_at"] or r["updated_at"]) >= STUCK_TRIP_AGE]
    for row in stuck:
        print(f"ALERT: stuck PENDING LASSECASH arbitrage trip id={row['id']} "
              f"broadcast_at={row['broadcast_at']} error={row['error_message']}")
    return len(stuck)


def _refusal(rows):
    for index, row in enumerate(rows):
        if not row["success"]:
            return f"call {index + 1} refused: {(row['err_msg'] or 'no reason').splitlines()[0]}"
    return ""


def trade(db2, magi, settings, head_block, broadcast_trip, now=None):
    """Plan, dry-run and (with broadcast on) send one round trip. Returns the row status or None.

    head_block() returns the Hive head block number. broadcast_trip(bodies)
    signs the vsc.call bodies as one transaction and returns nectar's
    transaction dict; it is only called with settings.broadcast on.
    """
    now = now or utcnow()
    with db2.engine.begin() as conn:
        unsettled = unsettled_trip_count(conn)
        flags = recent_flags(conn)
    if unsettled:
        print(f"{LOG}: {unsettled} earlier trip(s) not settled yet; no trip this run")
        return None
    if front_run_streak(flags):
        # The PAUSED row is the newest entry recent_flags reads, so it ends
        # the streak: the next run trades again.
        with db2.engine.begin() as conn:
            insert_pause_row(conn, settings, now, "the last two trips were front-run or sandwiched")
        print(f"{LOG}: the last two trips were front-run; pausing one cycle")
        return PAUSED

    quoted_block = head_block()
    core = core_pool_from_state(magi.get_state(settings.core_contract_id, CORE_STATE_KEYS))
    altera = altera_pool_from_state(
        magi.get_state(settings.altera_pool_id, ALTERA_STATE_KEYS, encoding="hex"))
    hbd = magi.account_hbd(settings.account)
    print(f"{LOG}: core {price_hbd_per_lc(core):.8f} HBD/LC, "
          f"Altera {price_hbd_per_lc(altera):.8f} HBD/LC, account {milli_to_hbd(hbd)} HBD")

    plan, reason = plan_trip(core, altera, hbd, settings)
    if plan is None:
        print(f"{LOG}: no trip: {reason}")
        return None
    h = plan.hbd_in

    # Pass 1: the buy alone gives the exact LASSECASH out.
    probe = build_trip_calls(settings, plan.direction, h, 1, 1, 1)[:1]
    rows = magi.simulate_calls(settings.account, probe)
    if _refusal(rows):
        print(f"{LOG}: no trip: buy dry run {_refusal(rows)}")
        return None
    lc_out = parse_swap_ret(probe[0], rows[0]["ret"])
    buy_min = haircut(lc_out)
    if buy_min <= 0:
        print(f"{LOG}: no trip: buy pays no LASSECASH")
        return None

    # Pass 2: the whole trip gives the exact HBD back.
    calls = build_trip_calls(settings, plan.direction, h, buy_min, buy_min, 1)
    rows = magi.simulate_calls(settings.account, calls)
    if _refusal(rows):
        print(f"{LOG}: no trip: trip dry run {_refusal(rows)}")
        return None
    hbd_out = parse_swap_ret(calls[2], rows[2]["ret"])
    profit = hbd_out - h
    if profit < settings.profit_floor_milli:
        print(f"{LOG}: no trip: dry-run profit {milli_to_hbd(profit)} HBD under the "
              f"{milli_to_hbd(settings.profit_floor_milli)} HBD floor")
        return None

    # The trip as sent: the sale must return at least the HBD in plus the floor.
    sell_min = h + settings.profit_floor_milli
    sized = build_trip_calls(settings, plan.direction, h, buy_min, buy_min, sell_min)
    calls = build_trip_calls(settings, plan.direction, h, buy_min, buy_min, sell_min,
                             rc_limits=size_trip_rc(rows, sized))
    rows = magi.simulate_calls(settings.account, calls)
    if _refusal(rows):
        print(f"{LOG}: no trip: final dry run {_refusal(rows)}")
        return None
    available = magi.available_rc(settings.account)
    need = rc_needed(calls)
    if available is not None and available < need:
        print(f"{LOG}: no trip: RC short (available {available}, need {need})")
        return None

    balances = {"hbd": hbd, "lc": magi.token_balance(settings.token_id, settings.account)}
    reserves = {CORE: core.as_dict(), ALTERA: altera.as_dict()}
    intent = {"hbd_in": h, "lc_mid": lc_out, "sell_units": buy_min,
              "hbd_out": hbd_out, "profit": profit}
    bodies = [build_call_json(c) for c in calls]
    summary = (f"{plan.direction}: {milli_to_hbd(h)} HBD -> {units_to_lc(lc_out)} LC -> "
               f"{milli_to_hbd(hbd_out)} HBD, profit {milli_to_hbd(profit)} HBD "
               f"(size limit: {plan.limit})")

    if not settings.broadcast:
        with db2.engine.begin() as conn:
            insert_trip_row(conn, SHADOW, settings, plan.direction, quoted_block, reserves,
                            balances, bodies, intent, now,
                            error_message="shadow run: broadcast disabled")
        print(f"{LOG}: shadow run, would trade {summary}")
        return SHADOW

    # Write-ahead: the row is PENDING before the one step that cannot be
    # rolled back. The time is read here because find_broadcast expects the
    # transaction to expire within TX_EXPIRATION_S of broadcast_at.
    attempted = utcnow()
    with db2.engine.begin() as conn:
        row_id = insert_trip_row(conn, PENDING, settings, plan.direction, quoted_block,
                                 reserves, balances, bodies, intent, attempted,
                                 broadcast_at=attempted)
    try:
        tx = broadcast_trip(bodies)
    except Exception as exc:
        error = str(exc)
        with db2.engine.begin() as conn:
            if never_reached_chain(error):
                update_trip_row(conn, row_id, attempted, status=FAILED, failed_legs=LEGS_BOTH,
                                fail_reason="broadcast rejected before reaching the chain",
                                error_message=error[:1000], settled_at=attempted)
            else:
                # Any other error may hide a landed broadcast: the row stays
                # PENDING until settle_trips finds it or proves it absent.
                update_trip_row(conn, row_id, attempted, error_message=error[:1000])
        print(f"{LOG}: broadcast failed: {error}")
        return FAILED if never_reached_chain(error) else PENDING
    trx_id = issue_trx_id(tx or {})
    with db2.engine.begin() as conn:
        update_trip_row(conn, row_id, attempted, status=BROADCAST,
                        trx_id=None if trx_id == "N/A" else trx_id)
    print(f"{LOG}: traded {summary}, trx {trx_id}")
    return BROADCAST


def operator_command(db2, args, now=None):
    """--accept-baseline, --clear-stop and --disable-trading. Returns True when one ran."""
    from hivesbi import magi_safety

    now = now or utcnow()
    if not (args.accept_baseline or args.clear_stop or args.disable_trading):
        return False
    with db2.engine.begin() as conn:
        if args.accept_baseline:
            count = magi_safety.accept_all(conn, now)
            print(f"{LOG}: accepted {count} watched value(s) as the new baseline")
        if args.clear_stop:
            held = magi_safety.load_hold(conn)
            magi_safety.clear_hold(conn)
            print(f"{LOG}: cleared the held stop: {json.dumps(held) if held else 'none was held'}")
        if args.disable_trading:
            held = magi_safety.disable_trading(conn, now)
            print(f"{LOG}: trading disabled until --clear-stop: {json.dumps(held)}")
    return True


def run(argv=None):
    start = time.time()
    parser = argparse.ArgumentParser(description="LASSECASH arbitrage and Magi safety check")
    parser.add_argument("--accept-baseline", action="store_true",
                        help="accept every watched value last seen as the new baseline")
    hold = parser.add_mutually_exclusive_group()
    hold.add_argument("--clear-stop", action="store_true",
                      help="lift a held stop or exit")
    hold.add_argument("--disable-trading", action="store_true",
                      help="hold a stop that only --clear-stop lifts, also over a "
                           "contract-upgrade stop that would end by itself")
    args = parser.parse_args([] if argv is None else argv)
    # Imported here so the module's logic can be tested without nectar.
    from hivesbi import magi_safety
    from hivesbi.settings import get_runtime, make_hive

    rt = get_runtime()
    cfg = rt["cfg"]
    if operator_command(rt["db2"], args):
        return
    settings = ArbSettings.from_config(cfg)
    safety = magi_safety.SafetySettings.from_config(cfg)
    risk = magi_safety.RiskSettings.from_config(cfg)
    if not settings.enabled and not safety.enabled:
        print(f"{LOG}: disabled (config.json lassecash_arb.enabled, magi_safety.enabled)")
        return
    if settings.broadcast and not safety.enabled:
        print(f"{LOG}: broadcast refused: magi_safety.enabled is off; trips stay SHADOW")
        settings = dataclasses.replace(settings, broadcast=False)

    keys = []
    if settings.broadcast or safety.act:
        key_row = rt["storages"]["keys"].get(settings.account, "active")
        if key_row is None:
            print(f"{LOG}: no active key stored for {settings.account}; not running")
            return
        keys.append(key_row["wif"].replace("\n", "").replace("\r", ""))
    hv = make_hive(cfg, keys=keys, num_retries=5, call_num_retries=3, timeout=15,
                   nobroadcast=not (settings.broadcast or safety.act),
                   expiration=TX_EXPIRATION_S)
    magi = MagiClient(settings.magi_nodes)

    def head_block():
        return hv.get_dynamic_global_properties()["head_block_number"]

    def broadcast_ops(op_id, bodies):
        from nectarbase.operations import Custom_json

        ops = [
            Custom_json(**{
                "json": body,
                "required_auths": [settings.account],
                "required_posting_auths": [],
                "id": op_id,
                "prefix": hv.prefix,
                "appbase": True,
            })
            for body in bodies
        ]
        return hv.finalizeOp(ops, settings.account, "active")

    def broadcast_trip(bodies):
        return broadcast_ops(CUSTOM_JSON_ID, bodies)

    def broadcast_exit(op_id, body):
        if op_id not in (CUSTOM_JSON_ID, magi_safety.WITHDRAW_JSON_ID):
            raise ValueError(f"exit op id {op_id!r} is not allowed")
        return broadcast_ops(op_id, [body])

    def account_history(name):
        from nectar.account import Account

        return Account(name, blockchain_instance=hv).history_reverse(only_ops=["custom_json"])

    def find(row):
        return find_broadcast(hv, settings, row, account_history)

    def find_exit(row):
        return find_exit_broadcast(hv, settings, row, account_history)

    def expired(sent):
        return tx_expired(hv, sent)

    db2 = rt["db2"]
    decision = None
    if safety.enabled:
        risk_check = magi_safety.claude_risk_check(risk) if risk.enabled else None
        decision = magi_safety.guarded_check(db2, magi, safety, risk, utcnow(),
                                             risk_check=risk_check)
        print(f"{LOG}: safety level {decision.name}"
              + "".join(f"\n{LOG}:   {r}" for r in decision.reasons[-10:]))
        if decision.auto_resume:
            print(f"{LOG}: contract-upgrade hold: trading resumes at {decision.resume_at} UTC "
                  f"unless an operator runs --disable-trading (or --clear-stop to resume now)")

    def exits():
        magi_safety.settle_exits(db2, magi, utcnow(), find=find_exit, expired=expired)
        if decision.level >= magi_safety.EXIT_POOL:
            magi_safety.run_exits(db2, magi, safety, decision, broadcast_exit, utcnow())

    def trade_phase():
        if not settings.enabled:
            return None
        if decision is not None and not decision.trading_allowed:
            print(f"{LOG}: no trade: safety level {decision.name}")
            return None
        return trade(db2, magi, settings, head_block, broadcast_trip)

    phases = [
        ("settle", lambda: settle_trips(db2, magi, settings, find)),
        ("alert", lambda: alert_stuck_trips(db2)),
    ]
    if safety.enabled:
        phases.append(("exits", exits))
    phases.append(("trade", trade_phase))
    for name, phase in phases:
        try:
            phase()
        except Exception as exc:  # noqa: BLE001 - a failed phase must not skip the next
            print(f"{LOG}: {name} failed: {exc}")
    print(f"{LOG}: run took {time.time() - start:.2f} s")


if __name__ == "__main__":
    import sys

    run(sys.argv[1:])
