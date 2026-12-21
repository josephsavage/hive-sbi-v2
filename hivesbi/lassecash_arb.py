"""LASSECASH/HBD arbitrage between the LasseCash core pool and the Altera pool.

hsbi_lassecash_arb.py runs last in sbirunner.sh. Each run it reads both
LASSECASH/HBD pools on Magi and, when a round trip (buy LASSECASH in the
cheaper pool, sell it in the dearer one) clears the profit floor, makes at most
one round trip, sized by the rules below. This module holds the pure parts:
pool math, sizing, call building, outcome classification and the log table.

The two pools, read from public source (github.com/LasseEhlers/
LasseCash-Migration-to-MAGI: contract/state/pool.go, engine/pool.go,
api/src/native-pool.ts, api/src/aioha-signer.ts) on 2026-12-16:

- The core pool lives inside the LasseCash core contract. State keys amm_lc
  and amm_hbd hold the reserves as decimal text, both in 1e8 units. The fee is
  0%: out = reserveOut * in / (reserveIn + in), floored. HBD drawn in rounds UP
  to milli, HBD paid out rounds DOWN to milli. swap_hbd_lassecash takes
  "<hbdIn>|<minLcOut>" with an HBD transfer.allow intent; swap_lassecash_hbd
  takes "<lcIn>|<minHbdOut>" and spends a token allowance granted to the core.
  Amounts in both payloads are 1e8 units.
- The Altera pool is vsc-eco's dex contract, owner lassecashdapps. It stores
  r0 (HBD, milli) and r1 (LASSECASH, 1e8) as raw big-endian bytes, read with
  encoding "hex"; a0n names asset0. Swaps go only through the router's
  `execute`. The node's fee module sets the fee. Since Hive block
  112,096,000 (PendulumSlipParityHeight in go-vsc-node's MainnetConfig) it
  is the larger of the protocol tier (8 bps x a 1x to 2x stabiliser) and the
  swap's price impact, in / (reserve + in), with no cap (the earlier 1% clamp
  is off). The fee is not in the contract, so a dry run gives the exact
  output; the estimate here assumes the 2x stabiliser and rounds the impact
  up, which errs toward a smaller trade.

Sizing rules (Joseph, 2026-12-16):

- Each leg is capped at 1% average slippage against the pool's spot price,
  fees counted separately. A buy of h HBD averages (H + h) / L, so h <= 1% of
  the HBD reserve. A sale of l LASSECASH averages H / (L + l), so l <= L / 99.
  The 1% cap is the only size cap.
- The round trip trades the smaller of the two caps, and the smaller of that
  and the size that earns the most (profit is concave in size).
- The account's HBD on Magi never falls below the reserve (100 HBD).
- A trip goes out only when the dry-run profit is at least the floor
  (0.001 HBD).

Units: HBD amounts are milli-HBD (int) everywhere in this module and in the log
table, LASSECASH amounts are 1e8 base units (int).
"""

import json
import re
from dataclasses import dataclass
from datetime import timedelta

from hivesbi.lassecash import (
    DEFAULT_CONTRACT_ID,
    DEFAULT_VOTER,
    NET_ID,
    size_rc_limit,
)
from hivesbi.magi import DEFAULT_MAGI_NODES, qualify

ALTERA_POOL_ID = "vsc1BrBFAwZ3Mr8L4ijRqT9RPEPvhK9FWDaYSr"
ROUTER_ID = "vsc1Brvi4YZHLkocYNAFd7Gf1JpsPjzNnv4i45"
TOKEN_ID = "vsc1BUDsVccMPGycTmpc98WsQYSKyTBsZqFq4h"

CORE = "core"
ALTERA = "altera"

# Direction names: where the LASSECASH is bought, then where it is sold.
BUY_CORE_SELL_ALTERA = "core>altera"
BUY_ALTERA_SELL_CORE = "altera>core"

# The core contract books HBD in 1e8 units; the SDK and Altera move milli-HBD.
HBD_UNITS_PER_MILLI = 100_000

# 1% average slippage per leg, in basis points.
MAX_AVG_SLIPPAGE_BPS = 100
BPS = 10_000

DEFAULT_PROFIT_FLOOR_MILLI = 1        # 0.001 HBD
DEFAULT_RESERVE_MILLI = 100_000       # 100 HBD

# Altera fee model (estimate only; the dry run decides). Since block
# 112,096,000 the fee is max(protocol tier, price impact), uncapped.
ALTERA_DEFAULT_FEE_BPS = 8
ALTERA_STABILISER_MAX = 2

# The buy leg's minimum out is the dry run's output less this, and the sell
# leg sells exactly that minimum. The difference stays as LASSECASH dust.
BUY_MIN_OUT_HAIRCUT_BPS = 10

# rc_limit floors, from the LasseCash signer's measured values. A call that
# draws HBD reserves its rc_limit out of the HBD balance before the draw, so
# the limit stays small; a dry run that needs more raises it.
SWAP_RC_LIMIT = 4_000
ALLOWANCE_RC_LIMIT = 1_500

# Settlement timing: the arbitrage settles on the companion vote's clock, so
# TX_EXPIRATION_S, CONFIRM_TIMEOUT and BROADCAST_SEARCH_MARGIN live in
# hivesbi.lassecash only. A trip older than this prints an ALERT line.
STUCK_TRIP_AGE = timedelta(hours=6)

# Swaps on either pool up to this many Hive blocks after ours are listed, so a
# front-runner's trade back (a sandwich) is seen.
SANDWICH_WINDOW_BLOCKS = 20

# Sizes checked one by one on each side of the profit peak the search finds.
PEAK_SCAN = 256

# Outcome tolerance: one milli-HBD, or one LASSECASH base unit.
HBD_TOLERANCE_MILLI = 1
LC_TOLERANCE_UNITS = 1

# Two front-run or sandwich flags in a row pause trading for one cycle.
FRONT_RUN_FLAGS = ("front_run", "sandwich")

# Row statuses in lassecash_arb_log.
SHADOW = "SHADOW"
PENDING = "PENDING"
BROADCAST = "BROADCAST"
CONFIRMED = "CONFIRMED"
FAILED = "FAILED"
PAUSED = "PAUSED"      # a run that made no trip after a front-run streak; holds no trip

# Outcome flags.
MATCHED = "matched"
FRONT_RUN = "front_run"
SANDWICH = "sandwich"
MOVED_IN_FAVOUR = "moved_in_favour"
REFUSED_MIN_OUT = "refused_min_out"
UNEXPLAINED = "unexplained"

# failed_legs values.
LEGS_NONE = "none"
LEGS_BUY = "buy"
LEGS_SELL = "sell"
LEGS_BOTH = "both"

CORE_BUY_ACTION = "swap_hbd_lassecash"
CORE_SELL_ACTION = "swap_lassecash_hbd"
ROUTER_ACTION = "execute"

MIN_OUT_REFUSALS = ("below the minimum", "min_amount_out", "slippage", "minimum")


@dataclass(frozen=True)
class ArbSettings:
    enabled: bool = False
    broadcast: bool = False
    account: str = DEFAULT_VOTER
    core_contract_id: str = DEFAULT_CONTRACT_ID
    altera_pool_id: str = ALTERA_POOL_ID
    router_id: str = ROUTER_ID
    token_id: str = TOKEN_ID
    magi_nodes: tuple = DEFAULT_MAGI_NODES
    profit_floor_milli: int = DEFAULT_PROFIT_FLOOR_MILLI
    reserve_milli: int = DEFAULT_RESERVE_MILLI

    @classmethod
    def from_config(cls, cfg):
        """Read the optional `lassecash_arb` block of config.json.

        A missing block means disabled. `enabled` runs the job; `broadcast` is
        the separate switch that lets it sign. Amounts are given in HBD.
        """
        block = cfg.get("lassecash_arb") or {}
        return cls(
            enabled=bool(block.get("enabled", False)),
            broadcast=bool(block.get("broadcast", False)),
            account=block.get("account", DEFAULT_VOTER),
            core_contract_id=block.get("core_contract_id", DEFAULT_CONTRACT_ID),
            altera_pool_id=block.get("altera_pool_id", ALTERA_POOL_ID),
            router_id=block.get("router_id", ROUTER_ID),
            token_id=block.get("token_id", TOKEN_ID),
            magi_nodes=tuple(block.get("magi_nodes") or DEFAULT_MAGI_NODES),
            profit_floor_milli=hbd_to_milli(block.get("profit_floor_hbd", "0.001")),
            reserve_milli=hbd_to_milli(block.get("reserve_hbd", "100")),
        )


def hbd_to_milli(value):
    """'1.234' or 1.234 -> 1234. Truncates past three decimals."""
    text = str(value).strip()
    whole, _, frac = text.partition(".")
    sign = -1 if whole.startswith("-") else 1
    whole = whole.lstrip("-") or "0"
    return sign * (int(whole) * 1000 + int((frac + "000")[:3] or "0"))


def milli_to_hbd(milli):
    """1234 -> '1.234', the form an intent's limit must carry."""
    sign = "-" if milli < 0 else ""
    milli = abs(int(milli))
    return f"{sign}{milli // 1000}.{milli % 1000:03d}"


def units_to_lc(units):
    """1e8 base units -> '1.23456789'."""
    sign = "-" if units < 0 else ""
    units = abs(int(units))
    return f"{sign}{units // 10**8}.{units % 10**8:08d}"


# --- pool state -----------------------------------------------------------------
@dataclass(frozen=True)
class Pool:
    """One pool's reserves: HBD in milli and in the pool's own units, LASSECASH in 1e8.

    hbd_units is what the constant product runs on: 1e8 units in the core
    pool, milli in Altera.
    """

    kind: str
    hbd_units: int
    lc_units: int
    fee_bps: int = 0

    @property
    def hbd_milli(self):
        if self.kind == CORE:
            return self.hbd_units // HBD_UNITS_PER_MILLI
        return self.hbd_units

    def as_dict(self):
        return {"hbd_milli": self.hbd_milli, "lc": self.lc_units, "fee_bps": self.fee_bps}


def core_pool_from_state(state):
    """Pool from the core contract's amm_lc/amm_hbd (decimal text, 1e8 units)."""
    return Pool(CORE, int(state["amm_hbd"]), int(state["amm_lc"]), 0)


def _hex_int(value):
    text = (value or "").strip()
    if not text:
        return 0
    if not re.fullmatch(r"[0-9a-fA-F]+", text):
        raise ValueError(f"not hex: {value!r}")
    return int(text, 16)


def altera_pool_from_state(state):
    """Pool from Altera's hex state: r0/r1 reserves, fee, a0n (asset0's name)."""
    asset0 = bytes.fromhex(state.get("a0n") or "").decode("utf-8", "replace").lower()
    r0, r1 = _hex_int(state.get("r0")), _hex_int(state.get("r1"))
    hbd, lc = (r0, r1) if asset0 in ("", "hbd") else (r1, r0)
    fee = _hex_int(state.get("fee")) or ALTERA_DEFAULT_FEE_BPS
    return Pool(ALTERA, hbd, lc, fee)


def spot_cmp(a, b):
    """-1 when pool a prices LASSECASH lower than pool b, 1 when higher, 0 when equal."""
    # Compare in core units (1e8 HBD) so the core pool's precision is kept.
    left = a.hbd_units * (HBD_UNITS_PER_MILLI if a.kind == ALTERA else 1) * b.lc_units
    right = b.hbd_units * (HBD_UNITS_PER_MILLI if b.kind == ALTERA else 1) * a.lc_units
    return (left > right) - (left < right)


def price_hbd_per_lc(pool):
    """Spot price in HBD per LASSECASH, as a float for log lines only."""
    if pool.lc_units <= 0:
        return 0.0
    return pool.hbd_milli / 1000 / (pool.lc_units / 10**8)


# --- quotes -------------------------------------------------------------------
def altera_fee_bps(amount_in, reserve_in, base_bps, stabiliser=ALTERA_STABILISER_MAX):
    """Estimated Altera fee in bps: the larger of protocol x stabiliser and the price impact.

    This is the node's slip-parity rule (THORChain's liquidity fee floored at
    the protocol tier), with no cap. The impact in / (reserve + in) is rounded
    up, so the estimate never pays more than the pool would.
    """
    protocol = base_bps * stabiliser
    denominator = reserve_in + amount_in
    impact = -(-amount_in * BPS // denominator) if denominator > 0 else BPS
    return min(BPS, max(protocol, impact))


def buy_out(pool, hbd_milli):
    """LASSECASH a buy of hbd_milli pays out. 0 when the pool cannot fill it."""
    if hbd_milli <= 0 or pool.hbd_units <= 0 or pool.lc_units <= 0:
        return 0
    if pool.kind == CORE:
        amount_in = hbd_milli * HBD_UNITS_PER_MILLI
    else:
        fee = altera_fee_bps(hbd_milli, pool.hbd_units, pool.fee_bps)
        amount_in = hbd_milli * (BPS - fee) // BPS
    out = pool.lc_units * amount_in // (pool.hbd_units + amount_in)
    return out if 0 < out < pool.lc_units else 0


def sell_out(pool, lc_units):
    """milli-HBD a sale of lc_units pays out, rounded down to milli. 0 when it cannot fill."""
    if lc_units <= 0 or pool.hbd_units <= 0 or pool.lc_units <= 0:
        return 0
    if pool.kind == CORE:
        out = pool.hbd_units * lc_units // (pool.lc_units + lc_units)
        if out >= pool.hbd_units:
            return 0
        return out // HBD_UNITS_PER_MILLI
    fee = altera_fee_bps(lc_units, pool.lc_units, pool.fee_bps)
    amount_in = lc_units * (BPS - fee) // BPS
    out = pool.hbd_units * amount_in // (pool.lc_units + amount_in)
    return out if out < pool.hbd_units else 0


def max_buy_milli(pool):
    """The largest buy at 1% average slippage: 1% of the HBD reserve."""
    return pool.hbd_milli * MAX_AVG_SLIPPAGE_BPS // BPS


def max_sell_units(pool):
    """The largest sale at 1% average slippage: l / (L + l) <= 1%, so l <= L / 99."""
    return pool.lc_units * MAX_AVG_SLIPPAGE_BPS // (BPS - MAX_AVG_SLIPPAGE_BPS)


def round_trip_profit(buy_pool, sell_pool, hbd_milli):
    """(lc bought, milli-HBD back, profit in milli) for a round trip of hbd_milli."""
    lc = buy_out(buy_pool, hbd_milli)
    back = sell_out(sell_pool, lc)
    return lc, back, back - hbd_milli


def _largest_buy_within(buy_pool, hbd_cap, lc_cap):
    """Largest h <= hbd_cap whose buy pays at most lc_cap. buy_out is monotonic."""
    low, high = 0, hbd_cap
    while low < high:
        mid = (low + high + 1) // 2
        if buy_out(buy_pool, mid) <= lc_cap:
            low = mid
        else:
            high = mid - 1
    return low


def _most_profitable_size(buy_pool, sell_pool, cap):
    """The h in [1, cap] with the highest profit. Profit is concave in size.

    Rounding makes the curve a little ragged, so a ternary search narrows the
    range and the last few sizes are checked one by one.
    """
    low, high = 1, cap
    def profit(h):
        return round_trip_profit(buy_pool, sell_pool, h)[2]
    while high - low > 8:
        third = (high - low) // 3
        m1, m2 = low + third, high - third
        if profit(m1) < profit(m2):
            low = m1 + 1
        else:
            high = m2 - 1 if profit(m1) > profit(m2) else m2
    # The ragged curve can fool the narrowing by a few milli, so the sizes
    # around it are checked one by one.
    low, high = max(1, low - PEAK_SCAN), min(cap, high + PEAK_SCAN)
    return max(range(low, high + 1), key=lambda h: (profit(h), -h))


@dataclass(frozen=True)
class TripPlan:
    direction: str
    buy_pool: Pool
    sell_pool: Pool
    hbd_in: int
    lc_mid: int
    hbd_out: int
    profit: int
    slippage_cap: int
    limit: str


def plan_trip(core, altera, hbd_balance_milli, settings):
    """Pick the direction and size of one round trip from estimated quotes.

    Returns (plan, reason). plan is None when nothing should trade, and reason
    then says why in a few words. The plan's figures are estimates; the dry run
    in the job gives the exact ones.
    """
    order = spot_cmp(core, altera)
    if order == 0:
        return None, "prices equal"
    if order < 0:
        direction, buy_pool, sell_pool = BUY_CORE_SELL_ALTERA, core, altera
    else:
        direction, buy_pool, sell_pool = BUY_ALTERA_SELL_CORE, altera, core

    hbd_cap = max_buy_milli(buy_pool)
    lc_cap = max_sell_units(sell_pool)
    slippage_cap = _largest_buy_within(buy_pool, hbd_cap, lc_cap)
    limit = "buy-side 1%" if slippage_cap == hbd_cap else "sell-side 1%"
    if slippage_cap <= 0:
        return None, "pool too small for a 1% trade"

    best = _most_profitable_size(buy_pool, sell_pool, slippage_cap)
    if best < slippage_cap:
        limit = "most profitable size"
    size = best

    spendable = hbd_balance_milli - settings.reserve_milli
    if spendable < size:
        size = spendable
        limit = "HBD reserve"
    if size <= 0:
        return None, f"HBD on Magi at or below the {milli_to_hbd(settings.reserve_milli)} HBD reserve"

    lc, back, profit = round_trip_profit(buy_pool, sell_pool, size)
    if profit < settings.profit_floor_milli:
        return None, (f"estimated profit {milli_to_hbd(profit)} HBD under the "
                      f"{milli_to_hbd(settings.profit_floor_milli)} HBD floor")
    return TripPlan(direction, buy_pool, sell_pool, size, lc, back, profit, slippage_cap, limit), ""


# --- calls --------------------------------------------------------------------
def _call(contract_id, action, payload, rc_limit, intents=()):
    return {
        "contract_id": contract_id,
        "action": action,
        "payload": payload,
        "rc_limit": int(rc_limit),
        "intents": list(intents),
    }


def hbd_intent(hbd_milli):
    """The intent that lets a contract draw hbd_milli. The token name is lowercase."""
    return {"type": "transfer.allow", "args": {"token": "hbd", "limit": milli_to_hbd(hbd_milli)}}


def _router_payload(asset_in, asset_out, amount_in, min_out, account):
    return json.dumps({
        "type": "swap",
        "version": "1.0.0",
        "asset_in": asset_in,
        "asset_out": asset_out,
        "amount_in": str(int(amount_in)),
        "min_amount_out": str(int(min_out)),
        "recipient": qualify(account),
    }, separators=(",", ":"))


def build_trip_calls(settings, direction, hbd_in, buy_min_out, sell_units, sell_min_out,
                     rc_limits=None):
    """The calls of one round trip, in transaction order: buy, allowance, sell.

    hbd_in and sell_min_out are milli-HBD; buy_min_out and sell_units are 1e8
    LASSECASH units. rc_limits optionally overrides the default rc_limit of
    each call, in the same order.
    """
    rc = list(rc_limits or (SWAP_RC_LIMIT, ALLOWANCE_RC_LIMIT, SWAP_RC_LIMIT))
    if direction == BUY_CORE_SELL_ALTERA:
        buy = _call(settings.core_contract_id, CORE_BUY_ACTION,
                    f"{hbd_in * HBD_UNITS_PER_MILLI}|{buy_min_out}", rc[0], [hbd_intent(hbd_in)])
        spender = settings.router_id
        sell = _call(settings.router_id, ROUTER_ACTION,
                     _router_payload("LASSECASH", "HBD", sell_units, sell_min_out, settings.account),
                     rc[2])
    else:
        buy = _call(settings.router_id, ROUTER_ACTION,
                    _router_payload("HBD", "LASSECASH", hbd_in, buy_min_out, settings.account),
                    rc[0], [hbd_intent(hbd_in)])
        spender = settings.core_contract_id
        sell = _call(settings.core_contract_id, CORE_SELL_ACTION,
                     f"{sell_units}|{sell_min_out * HBD_UNITS_PER_MILLI}", rc[2])
    allowance = _call(settings.token_id, "increaseAllowance",
                      json.dumps({"spender": f"contract:{spender}", "amount": str(int(sell_units))},
                                 separators=(",", ":")),
                      rc[1])
    return [buy, allowance, sell]


def size_trip_rc(dry_run_rows, calls):
    """rc_limit per call: the default, or more when the dry run's gas needs it."""
    limits = []
    for call, row in zip(calls, dry_run_rows):
        limits.append(max(call["rc_limit"], size_rc_limit(row["gas_used"])) if row["gas_used"] else call["rc_limit"])
    limits.extend(call["rc_limit"] for call in calls[len(limits):])
    return limits


def build_call_json(call):
    """The vsc.call custom_json body of one call, as lassecash.com sends it."""
    return {
        "net_id": NET_ID,
        "contract_id": call["contract_id"],
        "action": call["action"],
        "payload": call["payload"],
        "rc_limit": int(call["rc_limit"]),
        "intents": call["intents"],
    }


def parse_swap_ret(call, ret):
    """Output of one swap call from its dry-run ret.

    Returns LASSECASH 1e8 units for a buy and milli-HBD for a sale. The core
    answers "swapped for <n> LASSECASH|HBD" in 1e8 units; the router answers
    JSON with amount_out in the output asset's own unit (milli for HBD).
    Raises ValueError when the answer cannot be read.
    """
    text = ret if isinstance(ret, str) else json.dumps(ret)
    if call["action"] == ROUTER_ACTION:
        try:
            value = json.loads(text)
            if isinstance(value, str):
                value = json.loads(value)
            return int(value["amount_out"])
        except (TypeError, ValueError, KeyError) as exc:
            raise ValueError(f"router answer unreadable: {ret!r}") from exc
    match = re.search(r"swapped for (\d+) (LASSECASH|HBD)", text or "")
    if not match:
        raise ValueError(f"core answer unreadable: {ret!r}")
    amount = int(match.group(1))
    if match.group(2) == "HBD":
        return amount // HBD_UNITS_PER_MILLI
    return amount


def haircut(units):
    """The buy leg's minimum out: the dry-run output less BUY_MIN_OUT_HAIRCUT_BPS."""
    return units * (BPS - BUY_MIN_OUT_HAIRCUT_BPS) // BPS


def rc_needed(calls):
    """RC the trip needs available: every call's rc_limit plus the HBD drawn, in milli."""
    drawn = 0
    for call in calls:
        for intent in call["intents"]:
            if intent.get("type") == "transfer.allow" and intent["args"].get("token") == "hbd":
                drawn += hbd_to_milli(intent["args"]["limit"])
    return sum(int(c["rc_limit"]) for c in calls) + drawn


# --- outcome --------------------------------------------------------------------
def classify_legs(intent, before, after):
    """Work out which legs landed from the account's balances before and after.

    intent holds hbd_in, lc_mid, sell_units and hbd_out (milli-HBD and 1e8
    units). before/after hold hbd (milli) and lc (1e8).

    The minimum outs make the four outcomes easy to tell apart by the HBD
    change alone. The buy's minimum is the LASSECASH the sale spends, and the
    sale's minimum is the HBD in plus the floor, so:

    - both legs landed: HBD rises by the profit, a small fraction of hbd_in,
      and LASSECASH rises by the dust (or stays level);
    - only the buy landed: HBD falls by about hbd_in;
    - only the sale landed: HBD rises by about hbd_out, LASSECASH falls;
    - neither landed: nothing moves.

    The cut between "small" and "about hbd_in" is half of hbd_in. Returns
    (failed_legs, actual) where actual holds hbd_in, lc_mid, hbd_out and
    profit as landed. A leg that did not land counts as 0.
    """
    d_hbd = after["hbd"] - before["hbd"]
    d_lc = after["lc"] - before["lc"]
    h, s = intent["hbd_in"], intent["sell_units"]
    half = max(h // 2, 1)

    if d_hbd <= -half:
        bought, sold, legs = 1, 0, LEGS_SELL
    elif d_hbd >= half and d_lc < 0:
        bought, sold, legs = 0, 1, LEGS_BUY
    elif d_hbd > 0 or d_lc > 0:
        bought, sold, legs = 1, 1, LEGS_NONE
    else:
        bought, sold, legs = 0, 0, LEGS_BOTH

    hbd_in = h if bought else 0
    lc_mid = d_lc + s * sold if bought else 0
    hbd_out = d_hbd + h * bought if sold else 0
    actual = {"hbd_in": hbd_in, "lc_mid": lc_mid, "hbd_out": hbd_out,
              "profit": hbd_out - hbd_in}
    return legs, actual


def swap_from_call(call, settings):
    """A listed contract call as a swap: {pool, side, size, ...}, or None.

    side is the LASSECASH side: "buy" takes LASSECASH out of the pool, "sell"
    puts it in. size is milli-HBD for a buy and 1e8 units for a sale.
    """
    payload = call.get("payload") or ""
    if call["action"] in (CORE_BUY_ACTION, CORE_SELL_ACTION):
        try:
            amount = int(str(payload).split("|")[0])
        except ValueError:
            return None
        if call["action"] == CORE_BUY_ACTION:
            return {"pool": CORE, "side": "buy", "size": amount // HBD_UNITS_PER_MILLI}
        return {"pool": CORE, "side": "sell", "size": amount}
    if call["action"] == ROUTER_ACTION:
        try:
            body = json.loads(payload)
        except (TypeError, ValueError):
            return None
        if not isinstance(body, dict) or body.get("type") != "swap":
            return None
        pair = {str(body.get("asset_in", "")).upper(), str(body.get("asset_out", "")).upper()}
        if pair != {"HBD", "LASSECASH"}:
            return None
        try:
            amount = int(body.get("amount_in") or 0)
        except ValueError:
            return None
        side = "buy" if str(body["asset_in"]).upper() == "HBD" else "sell"
        return {"pool": ALTERA, "side": side, "size": amount}
    return None


def other_swaps(calls, settings, own_trx_id, until_block):
    """Confirmed LASSECASH swaps from the listed calls, other than our own trip."""
    swaps = []
    for call in calls:
        if call.get("trx_id") == own_trx_id or call.get("status") != "CONFIRMED":
            continue
        height = call.get("height")
        if height is not None and until_block is not None and height > until_block:
            continue
        swap = swap_from_call(call, settings)
        if swap is None:
            continue
        swap.update(account=call.get("account"), block=height, trx_id=call.get("trx_id"))
        swaps.append(swap)
    swaps.sort(key=lambda s: (s["block"] is None, s["block"] or 0))
    return swaps


def _against_us(swap, direction):
    """True when the swap moves a pool against our trip: a buy where we buy, a sale where we sell."""
    buy_pool, sell_pool = (CORE, ALTERA) if direction == BUY_CORE_SELL_ALTERA else (ALTERA, CORE)
    return ((swap["pool"] == buy_pool and swap["side"] == "buy")
            or (swap["pool"] == sell_pool and swap["side"] == "sell"))


def matches_intent(intent, actual):
    """True when the landed HBD out and LASSECASH mid are within tolerance of the intent."""
    return (abs(actual["hbd_out"] - intent["hbd_out"]) <= HBD_TOLERANCE_MILLI
            and abs(actual["lc_mid"] - intent["lc_mid"]) <= LC_TOLERANCE_UNITS)


def flag_outcome(direction, intent, actual, failed_legs, errors, swaps, trx_block):
    """Return (flag, note) for one settled trip. note says "likely" for a same-block swap.

    Swaps at or before our block could have landed first; Magi may not show
    the order inside one block, so a same-block swap makes a front run likely,
    not certain.
    """
    before = [s for s in swaps if trx_block is None or s["block"] is None or s["block"] <= trx_block]
    hostile = [s for s in before if _against_us(s, direction)]
    friendly = [s for s in before if not _against_us(s, direction)]
    likely = bool(hostile) and all(s["block"] == trx_block for s in hostile)

    def front_run_flag():
        accounts = {s["account"] for s in hostile}
        after = [s for s in swaps
                 if trx_block is not None and s["block"] is not None and s["block"] >= trx_block]
        for s in after:
            if s["account"] in accounts and not _against_us(s, direction) and s not in before:
                return SANDWICH
        return FRONT_RUN

    note = "likely (same block)" if likely else ""
    error_text = " ".join(errors or []).lower()
    if failed_legs != LEGS_NONE:
        if hostile:
            return front_run_flag(), note
        if any(marker in error_text for marker in MIN_OUT_REFUSALS):
            return REFUSED_MIN_OUT, ""
        return UNEXPLAINED, ""

    lc_gap = actual["lc_mid"] - intent["lc_mid"]
    if matches_intent(intent, actual):
        return MATCHED, ""
    worse = actual["profit"] < intent["profit"] - HBD_TOLERANCE_MILLI or lc_gap < -LC_TOLERANCE_UNITS
    if worse:
        if hostile:
            return front_run_flag(), note
        return UNEXPLAINED, ""
    if friendly:
        return MOVED_IN_FAVOUR, ""
    return UNEXPLAINED, ""


# --- log table ------------------------------------------------------------------
_ARB_COLUMNS = (
    "id, status, account, direction, quoted_block, trx_id, trx_block, reserves_before, "
    "balances_before, balances_after, calls_json, intended_hbd_in, intended_lc_mid, intended_sell_units, "
    "intended_hbd_out, intended_profit, actual_hbd_in, actual_lc_mid, actual_hbd_out, "
    "actual_profit, deviation, failed_legs, fail_reason, outcome_flag, other_swaps, "
    "error_message, broadcast_at, settled_at, created_at, updated_at"
)


def _arb_rows(result):
    keys = [c.strip() for c in _ARB_COLUMNS.split(",")]
    return [dict(zip(keys, row)) for row in result.fetchall()]


def insert_trip_row(conn, status, settings, direction, quoted_block, reserves, balances, calls,
                    intent, now, broadcast_at=None, error_message=None):
    """Insert one trip and return its id. intent holds hbd_in, lc_mid, sell_units, hbd_out, profit."""
    result = conn.exec_driver_sql(
        """
        INSERT INTO lassecash_arb_log
            (status, account, direction, quoted_block, reserves_before, balances_before,
             calls_json, intended_hbd_in, intended_lc_mid, intended_sell_units,
             intended_hbd_out, intended_profit, broadcast_at, error_message,
             created_at, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (status, settings.account, direction, quoted_block, json.dumps(reserves),
         json.dumps(balances), json.dumps(calls), intent["hbd_in"], intent["lc_mid"],
         intent["sell_units"], intent["hbd_out"], intent["profit"], broadcast_at,
         error_message, now, now),
    )
    return result.lastrowid


def insert_pause_row(conn, settings, now, reason):
    """Record one paused run as a PAUSED row and return its id. The row holds no trip."""
    result = conn.exec_driver_sql(
        """
        INSERT INTO lassecash_arb_log
            (status, account, direction, intended_hbd_in, intended_lc_mid,
             intended_sell_units, intended_hbd_out, intended_profit, fail_reason,
             settled_at, created_at, updated_at)
        VALUES (%s, %s, '', 0, 0, 0, 0, 0, %s, %s, %s, %s)
        """,
        (PAUSED, settings.account, reason[:1000], now, now, now),
    )
    return result.lastrowid


def update_trip_row(conn, row_id, now, **fields):
    """Set `fields` and updated_at on one trip row."""
    assignments = ", ".join(f"{name} = %s" for name in fields)
    conn.exec_driver_sql(
        f"UPDATE lassecash_arb_log SET {assignments}, updated_at = %s WHERE id = %s",
        (*fields.values(), now, row_id),
    )


def trip_rows_with_status(conn, statuses):
    placeholders = ", ".join(["%s"] * len(statuses))
    return _arb_rows(conn.exec_driver_sql(
        f"SELECT {_ARB_COLUMNS} FROM lassecash_arb_log "
        f"WHERE status IN ({placeholders}) ORDER BY id",
        tuple(statuses),
    ))


def unsettled_trip_count(conn):
    return conn.exec_driver_sql(
        "SELECT COUNT(*) FROM lassecash_arb_log WHERE status IN (%s, %s)",
        (PENDING, BROADCAST),
    ).scalar()


def recent_flags(conn, limit=2):
    """The last `limit` entries of the outcome record, newest first.

    A settled trip gives its outcome_flag. A PAUSED row gives PAUSED, so the
    pause it records ends the streak that caused it.
    """
    rows = conn.exec_driver_sql(
        "SELECT status, outcome_flag FROM lassecash_arb_log "
        "WHERE (status IN (%s, %s) AND outcome_flag IS NOT NULL) OR status = %s "
        "ORDER BY settled_at DESC, id DESC LIMIT %s",
        (CONFIRMED, FAILED, PAUSED, limit),
    ).fetchall()
    return [PAUSED if r[0] == PAUSED else r[1] for r in rows]


def front_run_streak(flags):
    """True when the newest two entries are both front-run or sandwich flags.

    A PAUSED entry is not a flag, so a pause between two flags breaks the streak.
    """
    return len(flags) >= 2 and all(f in FRONT_RUN_FLAGS for f in flags[:2])
