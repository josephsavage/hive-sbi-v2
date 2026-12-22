"""Tests for the LASSECASH cross-pool arbitrage: hivesbi/lassecash_arb.py, the
arbitrage reads in hivesbi/magi.py, and hsbi_lassecash_arb.py.

Everything except DBHelperTests runs anywhere, without nectar, a database or
the network: Magi is a fake that prices calls with the module's own pool math,
the job's database helpers are patched, and run() gets a fake hivesbi.settings.
DBHelperTests use the local docker MariaDB (`sbi` via config.json
databaseConnector2) inside one transaction that is rolled back, and skip when
the database or lassecash_arb_log is missing (apply
sql/20261216_lassecash_arb.sql or recreate the volume).

Pool figures are made up. No live Magi numbers could be read when this was
written (2026-12-16), so the payload shapes follow the LasseCash and vsc-eco
public source and the module docstring.
"""

import contextlib
import io
import json
import sys
import types
import unittest
from datetime import datetime, timedelta
from unittest.mock import Mock, patch

import hsbi_lassecash_arb as job
from hivesbi import lassecash_arb as arb
from hivesbi.magi import MagiClient, MagiError

ACCOUNT = "sbi-tokens"
CORE_ID = arb.DEFAULT_CONTRACT_ID
NOW = datetime(2026, 12, 16, 12, 0, 0)

# Core pool: 5,000 HBD against 1,000,000 LASSECASH (0.005 HBD/LC).
CORE_STATE = {"amm_hbd": str(5_000 * 10**8), "amm_lc": str(1_000_000 * 10**8)}
# Altera pool: 2,000 HBD against 380,000 LASSECASH (about 0.00526 HBD/LC).
ALTERA_HBD = 2_000_000
ALTERA_LC = 380_000 * 10**8


def altera_state(hbd=ALTERA_HBD, lc=ALTERA_LC, fee=8, asset0="hbd"):
    r0, r1 = (hbd, lc) if asset0 == "hbd" else (lc, hbd)
    return {"r0": format(r0, "x"), "r1": format(r1, "x"), "fee": format(fee, "x"),
            "a0n": asset0.encode().hex()}


def pools(core_state=CORE_STATE, alt=None):
    return (arb.core_pool_from_state(core_state),
            arb.altera_pool_from_state(alt or altera_state()))


def settings(**fields):
    return arb.ArbSettings(enabled=True, **fields)


# --- conversions and pool state -----------------------------------------------------
class ConversionTests(unittest.TestCase):
    def test_hbd_text_and_milli(self):
        self.assertEqual(arb.hbd_to_milli("0.001"), 1)
        self.assertEqual(arb.hbd_to_milli("100"), 100_000)
        self.assertEqual(arb.hbd_to_milli(1.2349), 1234)
        self.assertEqual(arb.hbd_to_milli("-2.5"), -2500)
        self.assertEqual(arb.milli_to_hbd(1), "0.001")
        self.assertEqual(arb.milli_to_hbd(100_000), "100.000")
        self.assertEqual(arb.milli_to_hbd(-1500), "-1.500")
        self.assertEqual(arb.units_to_lc(123_456_789), "1.23456789")


class PoolStateTests(unittest.TestCase):
    def test_core_pool_reads_decimal_keys_in_1e8_units(self):
        core = arb.core_pool_from_state(CORE_STATE)
        self.assertEqual((core.hbd_units, core.hbd_milli, core.lc_units, core.fee_bps),
                         (5_000 * 10**8, 5_000_000, 10**14, 0))

    def test_altera_pool_reads_hex_in_either_asset_order(self):
        for asset0 in ("hbd", "LASSECASH"):
            pool = arb.altera_pool_from_state(altera_state(asset0=asset0))
            self.assertEqual((pool.hbd_milli, pool.lc_units, pool.fee_bps),
                             (ALTERA_HBD, ALTERA_LC, 8), asset0)

    def test_altera_missing_asset_name_and_fee_default(self):
        state = altera_state()
        state["a0n"], state["fee"] = "", ""
        pool = arb.altera_pool_from_state(state)
        self.assertEqual((pool.hbd_milli, pool.fee_bps), (ALTERA_HBD, arb.ALTERA_DEFAULT_FEE_BPS))

    def test_altera_text_that_is_not_hex_raises(self):
        state = altera_state()
        state["r0"] = "2000.000"
        with self.assertRaises(ValueError):
            arb.altera_pool_from_state(state)

    def test_spot_comparison_keeps_core_precision(self):
        core, altera = pools()
        self.assertEqual(arb.spot_cmp(core, altera), -1)
        self.assertEqual(arb.spot_cmp(altera, core), 1)
        # Same price, but core's 1e8 HBD units carry a sub-milli difference.
        same = arb.Pool(arb.ALTERA, 5_000_000, 10**14, 8)
        self.assertEqual(arb.spot_cmp(core, same), 0)
        richer = arb.Pool(arb.CORE, 5_000 * 10**8 + 1, 10**14)
        self.assertEqual(arb.spot_cmp(richer, same), 1)


# --- quotes and caps ------------------------------------------------------------
class QuoteTests(unittest.TestCase):
    def test_core_buy_is_the_exact_constant_product(self):
        core, _ = pools()
        h = 10_000  # 10 HBD
        units = h * arb.HBD_UNITS_PER_MILLI
        self.assertEqual(arb.buy_out(core, h), core.lc_units * units // (core.hbd_units + units))

    def test_core_sale_rounds_down_to_milli(self):
        core, _ = pools()
        lc = 12_345 * 10**8 + 7
        raw = core.hbd_units * lc // (core.lc_units + lc)
        self.assertEqual(arb.sell_out(core, lc), raw // arb.HBD_UNITS_PER_MILLI)

    def test_nothing_in_or_an_empty_pool_pays_nothing(self):
        core, altera = pools()
        self.assertEqual(arb.buy_out(core, 0), 0)
        self.assertEqual(arb.sell_out(altera, 0), 0)
        empty = arb.Pool(arb.CORE, 0, 0)
        self.assertEqual(arb.buy_out(empty, 1000), 0)

    def test_altera_fee_estimate(self):
        # A tiny trade pays the protocol tier at the 2x stabiliser.
        self.assertEqual(arb.altera_fee_bps(1, 2_000_000, 8), 16)
        # 1% impact (100 bps) is above the 16 bps tier, so the impact is the fee.
        self.assertEqual(arb.altera_fee_bps(20_000, 1_980_000, 8), 100)
        # Impact just under the tier still pays the tier.
        self.assertEqual(arb.altera_fee_bps(1_500, 998_500, 8), 16)
        # The impact rounds up: 0.75 bps of a 1 bp step counts as a whole bp.
        self.assertEqual(arb.altera_fee_bps(20_001, 1_979_999, 8), 101)

    def test_altera_fee_has_no_cap(self):
        # The old 1% clamp is off since block 112,096,000.
        self.assertEqual(arb.altera_fee_bps(1_000_000, 1_000_000, 8), 5_000)
        self.assertGreater(arb.altera_fee_bps(10**9, 1, 8), 100)
        self.assertFalse(hasattr(arb, "ALTERA_FEE_CAP_BPS"))

    def test_altera_quotes_take_the_fee_off_the_input(self):
        _, altera = pools()
        h = 5_000
        fee = arb.altera_fee_bps(h, altera.hbd_units, altera.fee_bps)
        net = h * (arb.BPS - fee) // arb.BPS
        self.assertEqual(arb.buy_out(altera, h), altera.lc_units * net // (altera.hbd_units + net))


class CapTests(unittest.TestCase):
    def test_buy_cap_averages_at_most_1_percent_over_spot(self):
        core, _ = pools()
        h = arb.max_buy_milli(core)
        self.assertEqual(h, 50_000)  # 1% of 5,000 HBD
        lc = arb.buy_out(core, h)
        # average price h/lc against spot H/L, in exact integers: h*L <= 1.01*H*lc
        self.assertLessEqual(h * core.lc_units * 100, 101 * core.hbd_milli * lc + 100 * core.lc_units)

    def test_sell_cap_averages_at_most_1_percent_under_spot(self):
        core, _ = pools()
        lc = arb.max_sell_units(core)
        self.assertEqual(lc, core.lc_units // 99)
        out = arb.sell_out(core, lc)
        self.assertGreaterEqual(out * core.lc_units * 100 + 100 * core.lc_units,
                                99 * core.hbd_milli * lc)
        # One more unit than the cap would average below 99% of spot.
        more = lc + core.lc_units // 1000
        self.assertLess(arb.sell_out(core, more) * core.lc_units * 100, 99 * core.hbd_milli * more)


class PlanTests(unittest.TestCase):
    def test_buys_where_cheaper_and_sells_where_dearer(self):
        core, altera = pools()
        plan, _ = arb.plan_trip(core, altera, 500_000, settings())
        self.assertEqual(plan.direction, arb.BUY_CORE_SELL_ALTERA)
        self.assertIs(plan.buy_pool, core)
        plan, _ = arb.plan_trip(arb.Pool(arb.CORE, 6_000 * 10**8, 10**14), altera, 500_000, settings())
        self.assertEqual(plan.direction, arb.BUY_ALTERA_SELL_CORE)

    def test_equal_prices_trade_nothing(self):
        core = arb.Pool(arb.CORE, 5_000 * 10**8, 10**14)
        same = arb.Pool(arb.ALTERA, 5_000_000, 10**14, 8)
        self.assertEqual(arb.plan_trip(core, same, 500_000, settings()), (None, "prices equal"))

    def test_size_is_the_smaller_of_the_two_one_percent_caps(self):
        core, altera = pools()
        plan, _ = arb.plan_trip(core, altera, 10**9, settings())
        # Altera's LASSECASH side binds: its 1% sale is about 19 HBD of core buy.
        self.assertLess(plan.slippage_cap, arb.max_buy_milli(core))
        self.assertLessEqual(arb.buy_out(core, plan.slippage_cap), arb.max_sell_units(altera))
        self.assertGreater(arb.buy_out(core, plan.slippage_cap + 1), arb.max_sell_units(altera))

    def test_overshoot_guard_picks_the_most_profitable_size(self):
        # A wide gap: the 1% cap overshoots the profit peak.
        core = arb.Pool(arb.CORE, 5_000 * 10**8, 10**14)
        altera = arb.altera_pool_from_state(altera_state(hbd=2_000_000, lc=200_000 * 10**8))
        wide, _ = arb.plan_trip(core, altera, 10**9, settings())
        # A narrow gap: profit peaks well inside the cap.
        narrow, _ = arb.plan_trip(*pools(), 10**9, settings())
        for plan in (wide, narrow):
            def profit(h, plan=plan):
                return arb.round_trip_profit(plan.buy_pool, plan.sell_pool, h)[2]
            self.assertLessEqual(plan.hbd_in, plan.slippage_cap)
            best = max(profit(h) for h in range(max(1, plan.hbd_in - 50), min(plan.slippage_cap, plan.hbd_in + 50) + 1))
            self.assertEqual(plan.profit, best)
            self.assertGreaterEqual(plan.profit, profit(plan.slippage_cap))
        self.assertEqual(narrow.limit, "most profitable size")
        self.assertLess(narrow.hbd_in, narrow.slippage_cap)

    def test_reserve_shrinks_the_trip_and_stops_it_at_100_hbd(self):
        core, altera = pools()
        plan, _ = arb.plan_trip(core, altera, 100_500, settings())
        self.assertEqual((plan.hbd_in, plan.limit), (500, "HBD reserve"))
        plan, reason = arb.plan_trip(core, altera, 100_000, settings())
        self.assertIsNone(plan)
        self.assertIn("100.000 HBD reserve", reason)

    def test_profit_floor(self):
        core, altera = pools()
        # 2 milli to spend: the trip earns less than 0.001 HBD.
        plan, reason = arb.plan_trip(core, altera, 100_002, settings())
        self.assertIsNone(plan)
        self.assertIn("under the 0.001 HBD floor", reason)
        plan, reason = arb.plan_trip(core, altera, 10**9, settings(profit_floor_milli=10**6))
        self.assertIsNone(plan)

    def test_a_gap_smaller_than_the_fee_trades_nothing(self):
        core = arb.Pool(arb.CORE, 5_000 * 10**8, 10**14)
        close = arb.Pool(arb.ALTERA, 5_005_000, 10**14, 8)  # 0.1% dearer, fee about 0.17%
        plan, reason = arb.plan_trip(core, close, 10**9, settings())
        self.assertIsNone(plan)
        self.assertIn("floor", reason)


# --- calls ------------------------------------------------------------------------
class CallTests(unittest.TestCase):
    def test_buy_core_sell_altera(self):
        s = settings()
        buy, allowance, sell = arb.build_trip_calls(s, arb.BUY_CORE_SELL_ALTERA, 1_500, 900, 899, 1_501)
        self.assertEqual((buy["contract_id"], buy["action"], buy["payload"]),
                         (CORE_ID, "swap_hbd_lassecash", "150000000|900"))
        self.assertEqual(buy["intents"], [{"type": "transfer.allow",
                                           "args": {"token": "hbd", "limit": "1.500"}}])
        self.assertEqual(allowance["contract_id"], arb.TOKEN_ID)
        self.assertEqual(json.loads(allowance["payload"]),
                         {"spender": f"contract:{arb.ROUTER_ID}", "amount": "899"})
        self.assertEqual((sell["contract_id"], sell["action"], sell["intents"]),
                         (arb.ROUTER_ID, "execute", []))
        self.assertEqual(json.loads(sell["payload"]), {
            "type": "swap", "version": "1.0.0", "asset_in": "LASSECASH", "asset_out": "HBD",
            "amount_in": "899", "min_amount_out": "1501", "recipient": "hive:sbi-tokens"})
        self.assertEqual([c["rc_limit"] for c in (buy, allowance, sell)], [4000, 1500, 4000])

    def test_buy_altera_sell_core(self):
        s = settings()
        buy, allowance, sell = arb.build_trip_calls(s, arb.BUY_ALTERA_SELL_CORE, 1_500, 900, 899, 1_501,
                                                    rc_limits=(5000, 1600, 7000))
        self.assertEqual(json.loads(buy["payload"])["asset_in"], "HBD")
        self.assertEqual(json.loads(buy["payload"])["amount_in"], "1500")
        self.assertEqual(buy["intents"][0]["args"]["limit"], "1.500")
        self.assertEqual(json.loads(allowance["payload"])["spender"], f"contract:{CORE_ID}")
        self.assertEqual((sell["action"], sell["payload"]), ("swap_lassecash_hbd", "899|150100000"))
        self.assertEqual([c["rc_limit"] for c in (buy, allowance, sell)], [5000, 1600, 7000])

    def test_call_json_is_a_vsc_call_body(self):
        call = arb.build_trip_calls(settings(), arb.BUY_CORE_SELL_ALTERA, 1, 1, 1, 1)[0]
        body = arb.build_call_json(call)
        self.assertEqual(body["net_id"], "vsc-mainnet")
        self.assertEqual(set(body), {"net_id", "contract_id", "action", "payload", "rc_limit", "intents"})

    def test_rc_needed_counts_limits_and_the_hbd_drawn(self):
        calls = arb.build_trip_calls(settings(), arb.BUY_CORE_SELL_ALTERA, 2_500, 1, 1, 1)
        self.assertEqual(arb.rc_needed(calls), 4000 + 1500 + 4000 + 2500)

    def test_rc_limits_grow_with_dry_run_gas_only(self):
        calls = arb.build_trip_calls(settings(), arb.BUY_CORE_SELL_ALTERA, 1, 1, 1, 1)
        rows = [{"gas_used": 0}, {"gas_used": 1}, {"gas_used": 10**12}]
        limits = arb.size_trip_rc(rows, calls)
        self.assertEqual(limits[:2], [4000, 1500])
        self.assertGreater(limits[2], 4000)

    def test_haircut(self):
        self.assertEqual(arb.haircut(10_000), 9_990)
        self.assertEqual(arb.haircut(5), 4)


class ParseRetTests(unittest.TestCase):
    def setUp(self):
        self.core_buy, _, self.router_sell = arb.build_trip_calls(
            settings(), arb.BUY_CORE_SELL_ALTERA, 1, 1, 1, 1)
        self.router_buy, _, self.core_sell = arb.build_trip_calls(
            settings(), arb.BUY_ALTERA_SELL_CORE, 1, 1, 1, 1)

    def test_core_answers(self):
        self.assertEqual(arb.parse_swap_ret(self.core_buy, "swapped for 123456 LASSECASH"), 123456)
        # HBD comes back in 1e8 units and is floored to milli.
        self.assertEqual(arb.parse_swap_ret(self.core_sell, "swapped for 1234599999 HBD"), 12345)

    def test_router_answers(self):
        self.assertEqual(arb.parse_swap_ret(self.router_sell, '{"amount_out":"1501"}'), 1501)
        self.assertEqual(arb.parse_swap_ret(self.router_buy, json.dumps('{"amount_out":"77"}')), 77)
        self.assertEqual(arb.parse_swap_ret(self.router_buy, {"amount_out": 9}), 9)

    def test_unreadable_answers_raise(self):
        for call, ret in ((self.core_buy, "ok"), (self.router_sell, "ok"), (self.router_sell, "{}")):
            with self.assertRaises(ValueError):
                arb.parse_swap_ret(call, ret)


# --- outcome --------------------------------------------------------------------
INTENT = {"hbd_in": 10_000, "lc_mid": 2_000_000_000, "sell_units": 1_998_000_000,
          "hbd_out": 10_050, "profit": 50}
BEFORE = {"hbd": 500_000, "lc": 10**12}


def after(hbd_delta, lc_delta):
    return {"hbd": BEFORE["hbd"] + hbd_delta, "lc": BEFORE["lc"] + lc_delta}


class ClassifyTests(unittest.TestCase):
    def test_both_legs_landed(self):
        legs, actual = arb.classify_legs(INTENT, BEFORE, after(50, 2_000_000))
        self.assertEqual(legs, arb.LEGS_NONE)
        self.assertEqual(actual, {"hbd_in": 10_000, "lc_mid": 2_000_000_000,
                                  "hbd_out": 10_050, "profit": 50})

    def test_landed_with_less_out(self):
        legs, actual = arb.classify_legs(INTENT, BEFORE, after(20, 1_000_000))
        self.assertEqual(legs, arb.LEGS_NONE)
        self.assertEqual((actual["lc_mid"], actual["hbd_out"], actual["profit"]),
                         (1_999_000_000, 10_020, 20))

    def test_only_the_buy_landed(self):
        legs, actual = arb.classify_legs(INTENT, BEFORE, after(-10_000, 2_000_000_000))
        self.assertEqual(legs, arb.LEGS_SELL)
        self.assertEqual(actual, {"hbd_in": 10_000, "lc_mid": 2_000_000_000, "hbd_out": 0,
                                  "profit": -10_000})

    def test_only_the_sale_landed(self):
        legs, actual = arb.classify_legs(INTENT, BEFORE, after(10_050, -1_998_000_000))
        self.assertEqual(legs, arb.LEGS_BUY)
        self.assertEqual((actual["hbd_in"], actual["hbd_out"]), (0, 10_050))

    def test_nothing_landed(self):
        legs, actual = arb.classify_legs(INTENT, BEFORE, after(0, 0))
        self.assertEqual(legs, arb.LEGS_BOTH)
        self.assertEqual(actual["profit"], 0)


def swap_call(trx, action, payload, height, account="hive:mev", status="CONFIRMED"):
    return {"trx_id": trx, "height": height, "status": status, "account": account,
            "action": action, "payload": payload}


def router_swap(asset_in, asset_out, amount):
    return json.dumps({"type": "swap", "asset_in": asset_in, "asset_out": asset_out,
                       "amount_in": str(amount), "min_amount_out": "1", "recipient": "hive:x"})


class SwapListTests(unittest.TestCase):
    def test_reads_core_and_router_swaps(self):
        s = settings()
        self.assertEqual(arb.swap_from_call(swap_call("t", "swap_hbd_lassecash", "150000000|1", 1), s),
                         {"pool": "core", "side": "buy", "size": 1500})
        self.assertEqual(arb.swap_from_call(swap_call("t", "swap_lassecash_hbd", "99|1", 1), s),
                         {"pool": "core", "side": "sell", "size": 99})
        self.assertEqual(arb.swap_from_call(swap_call("t", "execute", router_swap("HBD", "LASSECASH", 7), 1), s),
                         {"pool": "altera", "side": "buy", "size": 7})
        self.assertEqual(arb.swap_from_call(swap_call("t", "execute", router_swap("LASSECASH", "HBD", 7), 1), s)["side"],
                         "sell")

    def test_ignores_other_pairs_and_unreadable_payloads(self):
        s = settings()
        for call in (swap_call("t", "execute", router_swap("HBD", "HIVE", 7), 1),
                     swap_call("t", "execute", "not json", 1),
                     swap_call("t", "execute", json.dumps({"type": "add_liquidity"}), 1),
                     swap_call("t", "swap_hbd_lassecash", "x|1", 1),
                     swap_call("t", "vote", "a|b|1", 1)):
            self.assertIsNone(arb.swap_from_call(call, s), call)

    def test_other_swaps_drops_ours_unconfirmed_and_late_ones(self):
        calls = [
            swap_call("ours", "swap_hbd_lassecash", "1|1", 10),
            swap_call("failed", "swap_hbd_lassecash", "1|1", 10, status="FAILED"),
            swap_call("late", "swap_hbd_lassecash", "1|1", 99),
            swap_call("b", "swap_lassecash_hbd", "1|1", 12),
            swap_call("a", "swap_hbd_lassecash", "1|1", 9),
        ]
        swaps = arb.other_swaps(calls, settings(), "ours", until_block=30)
        self.assertEqual([s["trx_id"] for s in swaps], ["a", "b"])
        self.assertEqual(swaps[0]["account"], "hive:mev")


class FlagTests(unittest.TestCase):
    # Our trip buys on core and sells on Altera, in block 100.
    D = arb.BUY_CORE_SELL_ALTERA

    def flag(self, actual, swaps=(), legs=arb.LEGS_NONE, errors=()):
        return arb.flag_outcome(self.D, INTENT, actual, legs, list(errors), list(swaps), 100)

    def actual(self, lc_gap=0, hbd_gap=0):
        out = INTENT["hbd_out"] + hbd_gap
        return {"hbd_in": INTENT["hbd_in"], "lc_mid": INTENT["lc_mid"] + lc_gap,
                "hbd_out": out, "profit": out - INTENT["hbd_in"]}

    def swap(self, pool, side, block, account="hive:mev"):
        return {"pool": pool, "side": side, "size": 1, "block": block, "account": account,
                "trx_id": f"{pool}{side}{block}"}

    def test_matched(self):
        self.assertEqual(self.flag(self.actual(lc_gap=1, hbd_gap=-1)), (arb.MATCHED, ""))

    def test_front_run_by_a_buy_on_our_buy_pool(self):
        flag, note = self.flag(self.actual(lc_gap=-5000, hbd_gap=-20), [self.swap("core", "buy", 99)])
        self.assertEqual((flag, note), (arb.FRONT_RUN, ""))

    def test_front_run_in_our_own_block_is_only_likely(self):
        flag, note = self.flag(self.actual(hbd_gap=-20), [self.swap("altera", "sell", 100)])
        self.assertEqual(flag, arb.FRONT_RUN)
        self.assertIn("likely", note)

    def test_sandwich_when_the_same_account_trades_back_after_us(self):
        swaps = [self.swap("core", "buy", 99), self.swap("core", "sell", 101)]
        self.assertEqual(self.flag(self.actual(hbd_gap=-20), swaps)[0], arb.SANDWICH)
        # Someone else trading back is no sandwich.
        swaps = [self.swap("core", "buy", 99), self.swap("core", "sell", 101, account="hive:other")]
        self.assertEqual(self.flag(self.actual(hbd_gap=-20), swaps)[0], arb.FRONT_RUN)

    def test_moved_in_favour(self):
        flag, _ = self.flag(self.actual(hbd_gap=30), [self.swap("altera", "buy", 99)])
        self.assertEqual(flag, arb.MOVED_IN_FAVOUR)

    def test_failed_leg_with_a_minimum_out_refusal(self):
        flag, _ = self.flag(self.actual(), legs=arb.LEGS_BOTH,
                            errors=["amount out is below the minimum"])
        self.assertEqual(flag, arb.REFUSED_MIN_OUT)

    def test_failed_leg_after_a_hostile_swap_is_a_front_run(self):
        flag, _ = self.flag(self.actual(), [self.swap("altera", "sell", 98)], legs=arb.LEGS_SELL,
                            errors=["min_amount_out not met"])
        self.assertEqual(flag, arb.FRONT_RUN)

    def test_unexplained(self):
        self.assertEqual(self.flag(self.actual(hbd_gap=-20))[0], arb.UNEXPLAINED)
        self.assertEqual(self.flag(self.actual(), legs=arb.LEGS_BUY, errors=["gas"])[0], arb.UNEXPLAINED)
        # A swap after our block cannot have front-run us.
        self.assertEqual(self.flag(self.actual(hbd_gap=-20), [self.swap("core", "buy", 105)])[0],
                         arb.UNEXPLAINED)

    def test_pause_after_two_front_runs_in_a_row(self):
        self.assertTrue(arb.front_run_streak(["front_run", "sandwich", "matched"]))
        self.assertFalse(arb.front_run_streak(["front_run", "matched", "front_run"]))
        self.assertFalse(arb.front_run_streak(["front_run"]))


class SettingsTests(unittest.TestCase):
    def test_missing_block_means_disabled_and_not_broadcasting(self):
        s = arb.ArbSettings.from_config({})
        self.assertEqual((s.enabled, s.broadcast, s.account), (False, False, ACCOUNT))
        self.assertEqual((s.profit_floor_milli, s.reserve_milli), (1, 100_000))

    def test_block_values(self):
        s = arb.ArbSettings.from_config({"lassecash_arb": {
            "enabled": True, "broadcast": True, "profit_floor_hbd": "0.010", "reserve_hbd": 250,
            "magi_nodes": ["x"]}})
        self.assertEqual((s.enabled, s.broadcast, s.profit_floor_milli, s.reserve_milli, s.magi_nodes),
                         (True, True, 10, 250_000, ("x",)))

    def test_example_config_ships_switched_off(self):
        with open("config.example.json") as fh:
            block = json.load(fh)["lassecash_arb"]
        self.assertEqual((block["enabled"], block["broadcast"]), (False, False))
        s = arb.ArbSettings.from_config({"lassecash_arb": block})
        self.assertEqual((s.altera_pool_id, s.profit_floor_milli, s.reserve_milli),
                         (arb.ALTERA_POOL_ID, 1, 100_000))


# --- Magi client reads -------------------------------------------------------------
class FakeTransport:
    """Replaces the HTTP POST. answers is a list of answers or exceptions, in order."""

    def __init__(self, answers):
        self.answers = list(answers)
        self.calls = []

    def __call__(self, url, body, timeout):
        self.calls.append(json.loads(body))
        item = self.answers.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def client(*answers):
    post = FakeTransport([{"data": a} for a in answers])
    return MagiClient(nodes=["n"], post=post), post


class MagiReadTests(unittest.TestCase):
    def test_hex_state_names_the_encoding_in_the_query(self):
        magi, post = client({"getStateByKeys": {"r0": "1e8480", "r1": ""}})
        self.assertEqual(magi.get_state(arb.ALTERA_POOL_ID, ["r0", "r1"], encoding="hex"),
                         {"r0": "1e8480"})
        self.assertIn('keys: $k, encoding: "hex")', post.calls[0]["query"])
        self.assertEqual(post.calls[0]["variables"], {"c": arb.ALTERA_POOL_ID, "k": ["r0", "r1"]})
        magi, post = client({"getStateByKeys": {}})
        magi.get_state(CORE_ID, ["amm_lc"])
        self.assertNotIn("encoding", post.calls[0]["query"])
        with self.assertRaises(ValueError):
            magi.get_state(CORE_ID, ["x"], encoding="base64")

    def test_simulate_calls_sends_each_call_with_its_intents(self):
        calls = arb.build_trip_calls(settings(), arb.BUY_CORE_SELL_ALTERA, 1_000, 5, 4, 1_001)
        magi, post = client({"simulateContractCalls": [
            {"success": True, "err_msg": "", "gas_used": 10, "ret": "swapped for 5 LASSECASH"},
            {"success": False, "err_msg": "nope", "gas_used": None, "ret": None},
        ]})
        rows = magi.simulate_calls(ACCOUNT, calls)
        sent = post.calls[0]["variables"]["i"]
        self.assertEqual(sent["required_auths"], ["hive:sbi-tokens"])
        self.assertEqual([c["action"] for c in sent["calls"]],
                         ["swap_hbd_lassecash", "increaseAllowance", "execute"])
        self.assertEqual(sent["calls"][0]["intents"], calls[0]["intents"])
        self.assertTrue(all(c["rc_limit"] == 100_000 for c in sent["calls"]))
        self.assertEqual(rows[1], {"success": False, "err_msg": "nope", "gas_used": 0, "ret": None})

    def test_simulate_calls_without_rows_is_an_error(self):
        magi, _ = client({"simulateContractCalls": []})
        with self.assertRaises(MagiError):
            magi.simulate_calls(ACCOUNT, [])

    def test_account_hbd(self):
        magi, post = client({"getAccountBalance": {"hbd": 123456}}, {"getAccountBalance": None})
        self.assertEqual(magi.account_hbd(ACCOUNT), 123456)
        self.assertEqual(post.calls[0]["variables"], {"a": "hive:sbi-tokens"})
        self.assertEqual(magi.account_hbd("nobody"), 0)

    def test_token_balance(self):
        magi, post = client({"simulateContractCalls": [
            {"success": True, "gas_used": 1, "ret": '{"balance":"4200000000"}'}]})
        self.assertEqual(magi.token_balance(arb.TOKEN_ID, ACCOUNT), 4_200_000_000)
        call = post.calls[0]["variables"]["i"]["calls"][0]
        self.assertEqual((call["contract_id"], call["action"], json.loads(call["payload"])),
                         (arb.TOKEN_ID, "balanceOf", {"account": "hive:sbi-tokens"}))

    def test_token_balance_refusal_or_garbage_is_not_zero(self):
        for row in ({"success": False, "err_msg": "no", "gas_used": 1},
                    {"success": True, "gas_used": 1, "ret": "balance: 4"}):
            magi, _ = client({"simulateContractCalls": [row]})
            with self.assertRaises(MagiError):
                magi.token_balance(arb.TOKEN_ID, ACCOUNT)

    def test_transaction_status(self):
        magi, _ = client(
            {"findTransaction": [{"status": "CONFIRMED", "anchr_height": "101", "output": []}]},
            {"findTransaction": [{"status": "FAILED", "anchr_height": 102, "output": [{"id": "c"}]}]},
            {"getDagByCID": json.dumps({"results": [{"errMsg": "min_amount_out not met"}, {}]})},
            {"findTransaction": [{"status": "UNCONFIRMED", "anchr_height": None}]},
            {"findTransaction": []},
        )
        self.assertEqual(magi.transaction_status("t1"), {"status": "CONFIRMED", "height": 101, "errors": []})
        self.assertEqual(magi.transaction_status("t2"),
                         {"status": "FAILED", "height": 102, "errors": ["min_amount_out not met"]})
        self.assertEqual(magi.transaction_status("t3")["status"], None)
        self.assertEqual(magi.transaction_status("t4"), {"status": None, "height": None, "errors": []})

    def test_contract_calls_filters_dedupes_and_pages(self):
        def record(trx, actions, height=50):
            return {"id": trx, "anchr_height": height, "status": "CONFIRMED",
                    "required_auths": ["hive:mev"],
                    "ops": [{"type": "call", "data": {"contract_id": CORE_ID, "action": a,
                                                      "payload": "1|1"}} for a in actions]}
        magi, post = client(
            {"findTransaction": [record("t1", ["swap_hbd_lassecash", "vote"]),
                                 record("t2", ["swap_lassecash_hbd"])]},
            {"findTransaction": [record("t2", ["swap_lassecash_hbd"])]},
        )
        calls = magi.contract_calls(CORE_ID, 40, ("swap_hbd_lassecash", "swap_lassecash_hbd"),
                                    page_size=2)
        self.assertEqual([(c["trx_id"], c["action"], c["height"], c["account"]) for c in calls],
                         [("t1", "swap_hbd_lassecash", 50, "hive:mev"),
                          ("t2", "swap_lassecash_hbd", 50, "hive:mev")])
        self.assertEqual([c["variables"]["o"] for c in post.calls], [0, 2])
        self.assertEqual(post.calls[0]["variables"]["f"], 40)

    def test_contract_calls_stops_a_runaway_listing(self):
        page = {"findTransaction": [{"id": f"t{i}", "ops": []} for i in range(2)]}
        magi, _ = client(page, page)
        with self.assertRaises(MagiError):
            magi.contract_calls(CORE_ID, 0, ("x",), page_size=2, max_pages=2)

    def test_account_transactions_reads_calls_and_ledger_dedupes_and_pages(self):
        deposit = {"id": "t1", "anchr_height": "70", "status": "CONFIRMED",
                   "required_auths": ["hive:sbi-tokens"],
                   "ops": [{"type": "call", "data": {"contract_id": "router", "action": "execute",
                                                     "payload": '{"type":"deposit"}'}},
                           {"type": "transfer", "data": {"amount": 5}}],
                   "ledger": [{"to": "contract:router"}, {"to": "contract:pool"}, {"to": None}]}
        other = {"id": "t2", "anchr_height": 60, "status": "UNCONFIRMED", "ops": [], "ledger": None}
        magi, post = client({"findTransaction": [deposit, other]}, {"findTransaction": [other]})
        records = magi.account_transactions(ACCOUNT, 55, page_size=2)
        self.assertEqual(records, [
            {"trx_id": "t1", "height": 70, "status": "CONFIRMED", "auths": ["hive:sbi-tokens"],
             "calls": [("router", "execute", '{"type":"deposit"}')],
             "ledger_to": ["contract:router", "contract:pool"]},
            {"trx_id": "t2", "height": 60, "status": "UNCONFIRMED", "auths": [], "calls": [],
             "ledger_to": []},
        ])
        self.assertIn("required_auths", post.calls[0]["query"])
        self.assertEqual([(c["variables"]["a"], c["variables"]["f"], c["variables"]["o"])
                          for c in post.calls], [("hive:sbi-tokens", 55, 0), ("hive:sbi-tokens", 55, 2)])

    def test_account_transactions_stops_a_runaway_listing(self):
        page = {"findTransaction": [{"id": f"t{i}", "ops": []} for i in range(2)]}
        magi, _ = client(page, page)
        with self.assertRaises(MagiError):
            magi.account_transactions(ACCOUNT, 0, page_size=2, max_pages=2)


# --- the job ----------------------------------------------------------------------
class FakeMagi:
    """Prices dry runs with the module's own pool math. Records what it was asked."""

    def __init__(self, core_state=CORE_STATE, alt_state=None, hbd=500_000, lc=10**12, rc=10**6):
        self.core_state = core_state
        self.alt_state = alt_state or altera_state()
        self.hbd, self.lc, self.rc = hbd, lc, rc
        self.simulated = []
        self.refuse = None  # (call index, message) to refuse in every dry run
        self.verdict = {"status": "CONFIRMED", "height": 100, "errors": []}
        self.swaps = []
        self.after = None

    def get_state(self, contract_id, keys, encoding=None):
        if contract_id == CORE_ID:
            assert encoding is None
            return dict(self.core_state)
        assert encoding == "hex"
        return dict(self.alt_state)

    def account_hbd(self, account):
        return self.after["hbd"] if self.after else self.hbd

    def token_balance(self, token_id, account):
        return self.after["lc"] if self.after else self.lc

    def available_rc(self, account):
        return self.rc

    def transaction_status(self, trx_id):
        return self.verdict

    def contract_calls(self, contract_id, from_block, actions):
        return [s for s in self.swaps if s["action"] in actions]

    def simulate_calls(self, caller, calls):
        self.simulated.append(calls)
        core, altera = pools(self.core_state, self.alt_state)
        rows, bought = [], 0
        for index, call in enumerate(calls):
            if self.refuse and self.refuse[0] == index:
                rows.append({"success": False, "err_msg": self.refuse[1], "gas_used": 5, "ret": None})
                continue
            ret, ok = "ok", True
            if call["action"] == "swap_hbd_lassecash":
                amount, minimum = (int(x) for x in call["payload"].split("|"))
                bought = arb.buy_out(core, amount // arb.HBD_UNITS_PER_MILLI)
                ret, ok = f"swapped for {bought} LASSECASH", bought >= minimum
            elif call["action"] == "swap_lassecash_hbd":
                amount, minimum = (int(x) for x in call["payload"].split("|"))
                out = arb.sell_out(core, amount)
                ret, ok = f"swapped for {out * arb.HBD_UNITS_PER_MILLI} HBD", out * arb.HBD_UNITS_PER_MILLI >= minimum
            elif call["action"] == "execute":
                body = json.loads(call["payload"])
                amount, minimum = int(body["amount_in"]), int(body["min_amount_out"])
                out = arb.buy_out(altera, amount) if body["asset_in"] == "HBD" else arb.sell_out(altera, amount)
                ret, ok = json.dumps({"amount_out": str(out)}), out >= minimum
            rows.append({"success": ok, "err_msg": "" if ok else "below the minimum",
                         "gas_used": 1000, "ret": ret})
        return rows


class FakeEngine:
    def begin(self):
        return contextlib.nullcontext(object())


class FakeDB:
    engine = FakeEngine()


class TripStore:
    """Stands in for the lassecash_arb_log helpers the job imports."""

    def __init__(self, unsettled=0, flags=(), rows=()):
        self.unsettled, self.flags = unsettled, list(flags)
        self.rows = {r["id"]: dict(r) for r in rows}
        self.next_id = 100

    def insert(self, conn, status, settings, direction, quoted_block, reserves, balances, calls,
               intent, now, broadcast_at=None, error_message=None):
        self.next_id += 1
        self.rows[self.next_id] = dict(
            id=self.next_id, status=status, direction=direction, quoted_block=quoted_block,
            reserves_before=json.dumps(reserves), balances_before=json.dumps(balances),
            calls_json=json.dumps(calls), broadcast_at=broadcast_at, updated_at=now,
            error_message=error_message, trx_id=None,
            **{f"intended_{k}": v for k, v in intent.items()})
        return self.next_id

    def insert_pause(self, conn, settings, now, reason):
        self.next_id += 1
        self.rows[self.next_id] = dict(id=self.next_id, status=arb.PAUSED, fail_reason=reason,
                                       settled_at=now, updated_at=now)
        return self.next_id

    def update(self, conn, row_id, now, **fields):
        self.rows[row_id].update(fields, updated_at=now)

    def with_status(self, conn, statuses):
        return [dict(r) for r in self.rows.values() if r["status"] in statuses]

    @contextlib.contextmanager
    def patched(self):
        with contextlib.ExitStack() as stack:
            for name, fn in (("insert_trip_row", self.insert), ("update_trip_row", self.update),
                             ("insert_pause_row", self.insert_pause),
                             ("trip_rows_with_status", self.with_status),
                             ("unsettled_trip_count", lambda conn: self.unsettled),
                             ("recent_flags", lambda conn: self.flags)):
                stack.enter_context(patch.object(job, name, side_effect=fn))
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            yield


class TradeTests(unittest.TestCase):
    def trade(self, magi, store=None, broadcast=False, broadcast_trip=None, **fields):
        store = store or TripStore()
        broadcast_trip = broadcast_trip or Mock(return_value={"trx_id": "abc"})
        with store.patched():
            result = job.trade(FakeDB(), magi, settings(broadcast=broadcast, **fields),
                               lambda: 4242, broadcast_trip, now=NOW)
        return result, store, broadcast_trip

    def test_shadow_run_records_the_trip_and_never_signs(self):
        magi = FakeMagi()
        result, store, broadcast_trip = self.trade(magi)
        self.assertEqual(result, arb.SHADOW)
        broadcast_trip.assert_not_called()
        row = store.rows[101]
        self.assertEqual((row["status"], row["direction"], row["quoted_block"]),
                         (arb.SHADOW, arb.BUY_CORE_SELL_ALTERA, 4242))
        # Three dry runs: the buy alone, the trip, the trip as it would be sent.
        self.assertEqual([len(calls) for calls in magi.simulated], [1, 3, 3])
        sent = json.loads(row["calls_json"])
        self.assertEqual(sent, [arb.build_call_json(c) for c in magi.simulated[-1]])
        router = json.loads(sent[2]["payload"])
        self.assertEqual(int(router["min_amount_out"]), row["intended_hbd_in"] + 1)
        self.assertEqual(row["intended_sell_units"], arb.haircut(row["intended_lc_mid"]))
        self.assertGreaterEqual(row["intended_profit"], 1)
        self.assertEqual(json.loads(row["balances_before"]), {"hbd": 500_000, "lc": 10**12})

    def test_broadcast_writes_ahead_then_records_the_trx(self):
        seen = {}
        store = TripStore()

        def broadcast_trip(bodies):
            seen["status"] = store.rows[101]["status"]
            seen["bodies"] = bodies
            return {"trx_id": "abc"}

        result, store, _ = self.trade(FakeMagi(), store, broadcast=True, broadcast_trip=broadcast_trip)
        self.assertEqual(result, arb.BROADCAST)
        self.assertEqual(seen["status"], arb.PENDING)
        self.assertEqual([b["action"] for b in seen["bodies"]],
                         ["swap_hbd_lassecash", "increaseAllowance", "execute"])
        row = store.rows[101]
        self.assertEqual((row["status"], row["trx_id"]), (arb.BROADCAST, "abc"))
        self.assertIsNotNone(row["broadcast_at"])

    def test_rejected_broadcast_fails_both_legs(self):
        boom = Mock(side_effect=RuntimeError("HSBI_NEVER_BROADCAST: missing active authority"))
        result, store, _ = self.trade(FakeMagi(), broadcast=True, broadcast_trip=boom)
        self.assertEqual(result, arb.FAILED)
        self.assertEqual((store.rows[101]["status"], store.rows[101]["failed_legs"]),
                         (arb.FAILED, arb.LEGS_BOTH))

    def test_unclear_broadcast_error_stays_pending(self):
        boom = Mock(side_effect=RuntimeError("connection reset"))
        result, store, _ = self.trade(FakeMagi(), broadcast=True, broadcast_trip=boom)
        self.assertEqual(result, arb.PENDING)
        self.assertEqual((store.rows[101]["status"], store.rows[101]["error_message"]),
                         (arb.PENDING, "connection reset"))

    def test_unsettled_trip_stops_trading(self):
        magi = FakeMagi()
        result, store, _ = self.trade(magi, TripStore(unsettled=1), broadcast=True)
        self.assertIsNone(result)
        self.assertEqual((store.rows, magi.simulated), ({}, []))

    def test_front_run_streak_pauses_and_logs_the_pause(self):
        magi = FakeMagi()
        result, store, trip = self.trade(magi, TripStore(flags=["sandwich", "front_run"]),
                                         broadcast=True)
        self.assertEqual(result, arb.PAUSED)
        self.assertEqual([r["status"] for r in store.rows.values()], [arb.PAUSED])
        self.assertEqual(magi.simulated, [])
        trip.assert_not_called()
        # The pause is the newest entry, so the streak is over.
        result, _, _ = self.trade(FakeMagi(), TripStore(flags=[arb.PAUSED, "sandwich"]))
        self.assertEqual(result, arb.SHADOW)

    def test_no_trip_below_the_reserve_or_floor(self):
        for magi, fields in ((FakeMagi(hbd=100_000), {}),
                             (FakeMagi(), {"profit_floor_milli": 10**6})):
            result, store, _ = self.trade(magi, **fields)
            self.assertIsNone(result)
            self.assertEqual(store.rows, {})

    def test_refused_dry_run_or_short_rc_trades_nothing(self):
        refused = FakeMagi()
        refused.refuse = (0, "pool paused")
        short = FakeMagi(rc=100)
        for magi in (refused, short):
            result, store, trip = self.trade(magi, broadcast=True)
            self.assertIsNone(result)
            trip.assert_not_called()
            self.assertEqual(store.rows, {})

    def test_other_direction(self):
        magi = FakeMagi(core_state={"amm_hbd": str(6_000 * 10**8), "amm_lc": str(10**14)})
        result, store, _ = self.trade(magi)
        self.assertEqual(store.rows[101]["direction"], arb.BUY_ALTERA_SELL_CORE)
        sent = json.loads(store.rows[101]["calls_json"])
        self.assertEqual([c["action"] for c in sent], ["execute", "increaseAllowance", "swap_lassecash_hbd"])


def trip_row(status=arb.BROADCAST, age=timedelta(minutes=5), trx_id="abc", **fields):
    row = dict(id=1, status=status, direction=arb.BUY_CORE_SELL_ALTERA, quoted_block=95,
               trx_id=trx_id, broadcast_at=NOW - age, updated_at=NOW - age,
               balances_before=json.dumps(BEFORE), error_message=None,
               calls_json=json.dumps([{"contract_id": CORE_ID, "action": "swap_hbd_lassecash",
                                       "payload": "1000000000|5"}]),
               **{f"intended_{k}": v for k, v in INTENT.items()})
    row.update(fields)
    return row


class SettleTests(unittest.TestCase):
    def settle(self, magi, rows, find=None):
        store = TripStore(rows=rows)
        with store.patched():
            job.settle_trips(FakeDB(), magi, settings(), find or Mock(return_value=None), now=NOW)
        return store.rows[1]

    def test_confirmed_trip_gets_its_outcome(self):
        magi = FakeMagi()
        magi.after = after(50, 2_000_000)
        row = self.settle(magi, [trip_row()])
        self.assertEqual((row["status"], row["failed_legs"], row["outcome_flag"], row["trx_block"]),
                         (arb.CONFIRMED, arb.LEGS_NONE, arb.MATCHED, 100))
        self.assertEqual((row["actual_profit"], row["deviation"]), (50, 0))
        self.assertEqual(row["settled_at"], NOW)

    def test_front_run_trip_is_flagged(self):
        magi = FakeMagi()
        magi.after = after(20, 1_000_000)
        magi.swaps = [swap_call("x", "swap_hbd_lassecash", "100000000|1", 99),
                      swap_call("y", "swap_lassecash_hbd", "1|1", 103)]
        row = self.settle(magi, [trip_row()])
        self.assertEqual((row["outcome_flag"], row["deviation"]), (arb.SANDWICH, -30))
        self.assertEqual([s["trx_id"] for s in json.loads(row["other_swaps"])], ["x", "y"])

    def test_failed_trip_records_which_legs(self):
        magi = FakeMagi()
        magi.verdict = {"status": "FAILED", "height": 100, "errors": ["below the minimum\ntrace"]}
        magi.after = after(0, 0)
        row = self.settle(magi, [trip_row()])
        self.assertEqual((row["status"], row["failed_legs"], row["outcome_flag"]),
                         (arb.FAILED, arb.LEGS_BOTH, arb.REFUSED_MIN_OUT))
        self.assertIn("Magi: below the minimum", row["fail_reason"])

    def test_magi_failed_verdict_wins_over_a_balance_inflow(self):
        magi = FakeMagi()
        magi.verdict = {"status": "FAILED", "height": 100, "errors": []}
        magi.after = after(0, 3 * 10**8)  # 3 LASSECASH from another source
        row = self.settle(magi, [trip_row()])
        self.assertEqual((row["status"], row["failed_legs"], row["outcome_flag"]),
                         (arb.FAILED, arb.LEGS_BOTH, arb.UNEXPLAINED))
        self.assertEqual((row["actual_lc_mid"], row["actual_profit"]), (0, 0))
        self.assertIn("Magi FAILED but balances rose", row["fail_reason"])

    def test_waits_for_a_verdict_then_settles_from_balances(self):
        magi = FakeMagi()
        magi.verdict = {"status": None, "height": None, "errors": []}
        magi.after = after(50, 2_000_000)
        self.assertEqual(self.settle(magi, [trip_row()])["status"], arb.BROADCAST)
        row = self.settle(magi, [trip_row(age=timedelta(minutes=31))])
        self.assertEqual(row["status"], arb.CONFIRMED)
        self.assertIn("no Magi verdict", row["fail_reason"])

    def test_no_verdict_and_a_balance_change_off_the_intent_is_failed(self):
        # Ruling of 2026-12-21 (PR #143 review, Q1): with no Magi verdict, a
        # rise from another source must not read as a landed trip.
        magi = FakeMagi()
        magi.verdict = {"status": None, "height": None, "errors": []}
        magi.after = after(0, 3 * 10**8)  # 3 LASSECASH from a curation claim
        row = self.settle(magi, [trip_row(age=timedelta(minutes=31))])
        self.assertEqual((row["status"], row["failed_legs"], row["outcome_flag"]),
                         (arb.FAILED, arb.LEGS_BOTH, arb.UNEXPLAINED))
        self.assertEqual((row["actual_lc_mid"], row["actual_profit"]), (0, 0))
        self.assertIn("settled from balances", row["fail_reason"])
        self.assertIn("does not match the intent within tolerance", row["fail_reason"])
        self.assertEqual(json.loads(row["balances_after"]), after(0, 3 * 10**8))

    def test_no_verdict_and_a_balance_change_off_the_intent_is_never_a_front_run(self):
        magi = FakeMagi()
        magi.verdict = {"status": None, "height": None, "errors": []}
        magi.after = after(20, 1_000_000)  # landed with less out, or another inflow
        magi.swaps = [swap_call("x", "swap_hbd_lassecash", "100000000|1", 99)]
        row = self.settle(magi, [trip_row(age=timedelta(minutes=31))])
        self.assertEqual((row["status"], row["outcome_flag"]), (arb.FAILED, arb.UNEXPLAINED))

    def test_no_verdict_and_a_balance_change_within_one_unit_confirms(self):
        magi = FakeMagi()
        magi.verdict = {"status": None, "height": None, "errors": []}
        magi.after = after(51, 2_000_001)
        row = self.settle(magi, [trip_row(age=timedelta(minutes=31))])
        self.assertEqual((row["status"], row["failed_legs"], row["outcome_flag"]),
                         (arb.CONFIRMED, arb.LEGS_NONE, arb.MATCHED))

    def test_pending_trip_is_found_or_proven_absent(self):
        young = self.settle(FakeMagi(), [trip_row(arb.PENDING, trx_id=None)], Mock(return_value="t9"))
        self.assertEqual(young["status"], arb.PENDING)
        found = self.settle(FakeMagi(), [trip_row(arb.PENDING, age=timedelta(hours=1), trx_id=None)],
                            Mock(return_value="t9"))
        self.assertEqual((found["status"], found["trx_id"]), (arb.BROADCAST, "t9"))
        absent = self.settle(FakeMagi(), [trip_row(arb.PENDING, age=timedelta(hours=1), trx_id=None)],
                             Mock(return_value=None))
        self.assertEqual((absent["status"], absent["failed_legs"]), (arb.FAILED, arb.LEGS_BOTH))

    def test_history_that_proves_nothing_leaves_the_row(self):
        find = Mock(side_effect=job.HistoryNotCovered("lagging node"))
        row = self.settle(FakeMagi(), [trip_row(arb.PENDING, age=timedelta(hours=1))], find)
        self.assertEqual(row["status"], arb.PENDING)

    def test_stuck_pending_trip_alerts(self):
        store = TripStore(rows=[trip_row(arb.PENDING, age=timedelta(hours=7))])
        out = io.StringIO()
        with store.patched(), contextlib.redirect_stdout(out):
            self.assertEqual(job.alert_stuck_trips(FakeDB(), now=NOW), 1)
        self.assertIn("ALERT: stuck PENDING LASSECASH arbitrage trip id=1", out.getvalue())

    def test_stuck_broadcast_trip_alerts(self):
        store = TripStore(rows=[trip_row(arb.BROADCAST, age=timedelta(hours=7))])
        out = io.StringIO()
        with store.patched(), contextlib.redirect_stdout(out):
            self.assertEqual(job.alert_stuck_trips(FakeDB(), now=NOW), 1)
        self.assertIn("ALERT: stuck BROADCAST LASSECASH arbitrage trip id=1", out.getvalue())
        young = TripStore(rows=[trip_row(arb.BROADCAST, age=timedelta(hours=1))])
        out = io.StringIO()
        with young.patched(), contextlib.redirect_stdout(out):
            self.assertEqual(job.alert_stuck_trips(FakeDB(), now=NOW), 0)
        self.assertNotIn("ALERT", out.getvalue())

    def test_a_broadcast_trip_that_cannot_settle_still_alerts(self):
        magi = FakeMagi()
        magi.transaction_status = Mock(side_effect=MagiError("node unreachable"))
        store = TripStore(rows=[trip_row(arb.BROADCAST, age=timedelta(hours=7))])
        out = io.StringIO()
        with store.patched(), contextlib.redirect_stdout(out):
            job.settle_trips(FakeDB(), magi, settings(), Mock(return_value=None), now=NOW)
            self.assertEqual(job.alert_stuck_trips(FakeDB(), now=NOW), 1)
        self.assertEqual(store.rows[1]["status"], arb.BROADCAST)
        self.assertIn("ALERT: stuck BROADCAST LASSECASH arbitrage trip id=1", out.getvalue())


class FindBroadcastTests(unittest.TestCase):
    def hv(self, irreversible_lag_s=0):
        hv = Mock()
        head = NOW + timedelta(minutes=1)
        hv.get_dynamic_global_properties.return_value = {
            "head_block_number": 1000, "last_irreversible_block_num": 1000 - irreversible_lag_s // 3,
            "time": head.isoformat()}
        return hv

    def op(self, minutes_ago, payload="1000000000|5", trx="t1", auths=(ACCOUNT,)):
        return {"id": "vsc.call", "required_auths": list(auths), "trx_id": trx,
                "timestamp": (NOW - timedelta(minutes=minutes_ago)).isoformat(),
                "json": json.dumps({"contract_id": CORE_ID, "action": "swap_hbd_lassecash",
                                    "payload": payload})}

    def find(self, ops, hv=None):
        row = trip_row(arb.PENDING, age=timedelta(minutes=30))
        return job.find_broadcast(hv or self.hv(), settings(), row, lambda name: iter(ops))

    def test_finds_the_trip(self):
        self.assertEqual(self.find([self.op(29, payload="other|1"), self.op(30)]), "t1")

    def test_history_past_the_search_start_proves_absence(self):
        self.assertIsNone(self.find([self.op(29, auths=("someone",)), self.op(90)]))

    def test_short_or_lagging_history_proves_nothing(self):
        with self.assertRaises(job.HistoryNotCovered):
            self.find([self.op(5, payload="other|1")])
        with self.assertRaises(job.HistoryNotCovered):
            self.find([self.op(90)], hv=self.hv(irreversible_lag_s=60 * 60))

    def exit_op(self, minutes_ago, body, op_id="vsc.withdraw", trx="w1"):
        return {"id": op_id, "required_auths": [ACCOUNT], "trx_id": trx,
                "timestamp": (NOW - timedelta(minutes=minutes_ago)).isoformat(),
                "json": json.dumps(body)}

    def test_finds_an_exit_by_its_op_id_and_whole_body(self):
        body = {"net_id": "vsc-mainnet", "from": f"hive:{ACCOUNT}", "to": f"hive:{ACCOUNT}",
                "amount": "8.000", "asset": "hbd", "memo": ""}
        row = {"op_id": "vsc.withdraw", "body_json": json.dumps(body),
               "updated_at": NOW - timedelta(minutes=30)}
        ops = [self.exit_op(29, {**body, "amount": "1.000"}, trx="w0"),
               self.exit_op(29, body, op_id="vsc.call", trx="c0"),
               self.exit_op(30, body)]
        found = job.find_exit_broadcast(self.hv(), settings(), row, lambda name: iter(ops))
        self.assertEqual(found, "w1")
        absent = job.find_exit_broadcast(self.hv(), settings(), row,
                                         lambda name: iter([self.exit_op(90, body)]))
        self.assertIsNone(absent)

    def test_tx_expired(self):
        self.assertTrue(job.tx_expired(self.hv(), NOW - timedelta(minutes=30)))
        self.assertFalse(job.tx_expired(self.hv(), NOW - timedelta(minutes=5)))


class RunTests(unittest.TestCase):
    def run_job(self, block=None, key_row=None, safety=None):
        cfg = {} if block is None else {"lassecash_arb": block}
        if safety is not None:
            cfg["magi_safety"] = safety
        rt = {"cfg": cfg, "db2": Mock(),
              "storages": {"keys": Mock(get=Mock(return_value=key_row))}}
        hv = Mock(prefix="STM")
        fake_settings = types.ModuleType("hivesbi.settings")
        fake_settings.get_runtime = Mock(return_value=rt)
        fake_settings.make_hive = Mock(return_value=hv)
        custom_json = Mock(side_effect=lambda **kw: ("op", kw))
        fake_ops = types.ModuleType("nectarbase.operations")
        fake_ops.Custom_json = custom_json
        mocks = {"make_hive": fake_settings.make_hive, "Custom_json": custom_json}
        self.modules = {"hivesbi.settings": fake_settings,
                        "nectarbase": types.ModuleType("nectarbase"),
                        "nectarbase.operations": fake_ops}
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.dict(sys.modules, self.modules))
            stack.enter_context(patch.object(job, "MagiClient"))
            for name in ("settle_trips", "alert_stuck_trips", "trade"):
                mocks[name] = stack.enter_context(patch.object(job, name))
            from hivesbi import magi_safety

            decision = magi_safety.Decision()
            for name, value in (("guarded_check", decision), ("settle_exits", None),
                                ("run_exits", None)):
                mocks[name] = stack.enter_context(
                    patch.object(magi_safety, name, return_value=value))
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            job.run()
        return rt, hv, mocks

    def test_disabled_job_does_not_connect(self):
        _, _, mocks = self.run_job()
        mocks["make_hive"].assert_not_called()
        mocks["trade"].assert_not_called()

    def test_shadow_run_loads_no_key(self):
        rt, _, mocks = self.run_job({"enabled": True})
        rt["storages"]["keys"].get.assert_not_called()
        kwargs = mocks["make_hive"].call_args.kwargs
        self.assertEqual((kwargs["keys"], kwargs["nobroadcast"], kwargs["expiration"]),
                         ([], True, job.TX_EXPIRATION_S))
        for name in ("settle_trips", "alert_stuck_trips", "trade"):
            mocks[name].assert_called_once()

    def test_broadcast_without_the_safety_check_is_refused(self):
        rt, _, mocks = self.run_job({"enabled": True, "broadcast": True}, key_row={"wif": "w"})
        rt["storages"]["keys"].get.assert_not_called()
        self.assertTrue(mocks["make_hive"].call_args.kwargs["nobroadcast"])
        self.assertFalse(mocks["trade"].call_args.args[2].broadcast)
        mocks["guarded_check"].assert_not_called()

    def test_broadcast_signs_one_transaction_with_the_active_key(self):
        rt, hv, mocks = self.run_job({"enabled": True, "broadcast": True}, key_row={"wif": "w\r\n"},
                                     safety={"enabled": True})
        mocks["guarded_check"].assert_called_once()
        rt["storages"]["keys"].get.assert_called_once_with(ACCOUNT, "active")
        self.assertEqual(mocks["make_hive"].call_args.kwargs["keys"], ["w"])
        broadcast_trip = mocks["trade"].call_args.args[4]
        with patch.dict(sys.modules, self.modules):
            broadcast_trip([{"a": 1}, {"b": 2}])
        ops = hv.finalizeOp.call_args.args[0]
        self.assertEqual(hv.finalizeOp.call_args.args[1:], (ACCOUNT, "active"))
        self.assertEqual(len(ops), 2)
        self.assertEqual(ops[0][1], {"json": {"a": 1}, "required_auths": [ACCOUNT],
                                     "required_posting_auths": [], "id": "vsc.call",
                                     "prefix": "STM", "appbase": True})

    def test_missing_active_key_stops_before_connecting(self):
        _, _, mocks = self.run_job({"enabled": True, "broadcast": True}, key_row=None,
                                   safety={"enabled": True})
        mocks["make_hive"].assert_not_called()

    def test_failed_phase_does_not_skip_the_next(self):
        rt = {"cfg": {"lassecash_arb": {"enabled": True}}, "db2": Mock(), "storages": {}}
        fake_settings = types.ModuleType("hivesbi.settings")
        fake_settings.get_runtime = Mock(return_value=rt)
        fake_settings.make_hive = Mock(return_value=Mock())
        with patch.dict(sys.modules, {"hivesbi.settings": fake_settings}), \
                patch.object(job, "MagiClient"), \
                patch.object(job, "settle_trips", side_effect=MagiError("down")), \
                patch.object(job, "alert_stuck_trips") as alert, \
                patch.object(job, "trade") as trade, \
                contextlib.redirect_stdout(io.StringIO()):
            job.run()
        alert.assert_called_once()
        trade.assert_called_once()


class RunnerTests(unittest.TestCase):
    def test_job_runs_last_in_sbirunner(self):
        with open("sbirunner.sh") as fh:
            lines = [line.strip() for line in fh if line.strip().startswith("python3")]
        self.assertTrue(lines[-1].endswith("/hsbi_lassecash_arb.py"))


# --- database helpers ---------------------------------------------------------------
_DB_ENGINE = None
_DB_SKIP_REASON = ""
try:
    import dataset
    from hivesbi.settings import Config

    _DB_ENGINE = dataset.connect(Config.load()["databaseConnector2"]).engine
    with _DB_ENGINE.connect() as _probe:
        if not _probe.exec_driver_sql("SHOW TABLES LIKE 'lassecash_arb_log'").fetchall():
            _DB_SKIP_REASON = "lassecash_arb_log missing; apply sql/20261216_lassecash_arb.sql"
            _DB_ENGINE = None
except Exception as exc:  # pragma: no cover - environment dependent
    _DB_SKIP_REASON = f"sbi database unavailable: {exc}"
    _DB_ENGINE = None


@unittest.skipIf(_DB_ENGINE is None, _DB_SKIP_REASON)
class DBHelperTests(unittest.TestCase):
    def setUp(self):
        self.conn = _DB_ENGINE.connect()
        self.trans = self.conn.begin()
        self.conn.exec_driver_sql("DELETE FROM lassecash_arb_log")

    def tearDown(self):
        self.trans.rollback()
        self.conn.close()

    def insert(self, status=arb.PENDING):
        return arb.insert_trip_row(self.conn, status, settings(), arb.BUY_CORE_SELL_ALTERA, 95,
                                   {"core": {}}, BEFORE, [{"a": 1}], INTENT, NOW, broadcast_at=NOW)

    def test_insert_update_and_read_back(self):
        row_id = self.insert()
        arb.update_trip_row(self.conn, row_id, NOW, status=arb.BROADCAST, trx_id="abc")
        (row,) = arb.trip_rows_with_status(self.conn, (arb.BROADCAST,))
        self.assertEqual((row["id"], row["trx_id"], row["intended_profit"], row["quoted_block"]),
                         (row_id, "abc", 50, 95))
        self.assertEqual(json.loads(row["balances_before"]), BEFORE)
        self.assertEqual(arb.unsettled_trip_count(self.conn), 1)

    def test_recent_flags_newest_first(self):
        for minutes, flag in ((1, "matched"), (2, "front_run"), (3, "sandwich")):
            row_id = self.insert()
            arb.update_trip_row(self.conn, row_id, NOW, status=arb.CONFIRMED, outcome_flag=flag,
                                failed_legs="none", settled_at=NOW + timedelta(minutes=minutes))
        self.insert(arb.SHADOW)
        self.assertEqual(arb.recent_flags(self.conn), ["sandwich", "front_run"])
        self.assertEqual(arb.unsettled_trip_count(self.conn), 0)

    def test_front_run_pause_lasts_one_run(self):
        for minutes, flag in ((1, "front_run"), (2, "sandwich")):
            row_id = self.insert()
            arb.update_trip_row(self.conn, row_id, NOW, status=arb.CONFIRMED, outcome_flag=flag,
                                failed_legs="none", settled_at=NOW + timedelta(minutes=minutes))
        db2 = types.SimpleNamespace(engine=types.SimpleNamespace(
            begin=lambda: contextlib.nullcontext(self.conn)))
        head_block = Mock(side_effect=AssertionError("trade() reached head_block"))
        with contextlib.redirect_stdout(io.StringIO()):
            first = job.trade(db2, FakeMagi(), settings(), head_block, Mock(),
                              now=NOW + timedelta(minutes=10))
            self.assertEqual(first, arb.PAUSED)
            head_block.assert_not_called()
            self.assertEqual(arb.recent_flags(self.conn), [arb.PAUSED, "sandwich"])
            self.assertEqual(arb.unsettled_trip_count(self.conn), 0)
            with self.assertRaisesRegex(AssertionError, "reached head_block"):
                job.trade(db2, FakeMagi(), settings(), head_block, Mock(),
                          now=NOW + timedelta(minutes=20))
        (row,) = self.conn.exec_driver_sql(
            "SELECT status, direction, intended_profit, fail_reason FROM lassecash_arb_log "
            "WHERE status = 'PAUSED'").fetchall()
        self.assertEqual(tuple(row[:3]), (arb.PAUSED, "", 0))
        self.assertIn("front-run", row[3])


if __name__ == "__main__":
    unittest.main()
