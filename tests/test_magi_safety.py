"""Tests for the Magi safety check: hivesbi/magi_safety.py and its wiring in
hsbi_lassecash_arb.py.

Everything runs without nectar, a database, the network or the Claude API:
Magi is a fake that answers node info, contract and pool reads, GitHub is a
fake fetch, the Claude client is a mock, and the module's table helpers are
replaced by an in-memory store.

The rule these tests guard above all: the safety level only rises. No risk
verdict, failed check or later cycle can lower a level, lift a held stop or
start trading again; only the operator commands do (--accept-baseline,
--clear-stop). The one exception (ruling of 2026-12-18): a hold made only of
contract upgrades ends by itself 24 hours after the upgrade lands.

DBTests use the local docker MariaDB (`sbi` via config.json
databaseConnector2) inside one transaction that is rolled back, and skip when
the database or magi_exit_log is missing.

Node payload shapes follow go-vsc-node 8fdaff4 and dex-contracts main as read
on 2026-12-16; they were not checked against a live node.
"""

import contextlib
import io
import itertools
import json
import sys
import types
import unittest
from dataclasses import replace
from datetime import datetime, timedelta
from unittest.mock import Mock, patch

import hsbi_lassecash_arb as job
from hivesbi import magi_safety as ms
from hivesbi import pacing
from hivesbi.magi import MagiError

NOW = datetime(2026, 12, 16, 22, 0, 0)
ACCOUNT = "sbi-tokens"
POOL = ms.ALTERA_POOL_ID
ROUTER = ms.ROUTER_ID
CORE = ms.DEFAULT_CONTRACT_ID
BTC_WALLET, EVM_WALLET, ZK_WALLET = ms.DEFAULT_WALLET_CONTRACTS
NODES = ("https://a.example/api/v1/graphql", "https://b.example/api/v1/graphql")


def safety(**fields):
    base = dict(magi_nodes=NODES)
    base.update(fields)
    return ms.SafetySettings(**base)


def risk(**fields):
    return ms.RiskSettings(**{"enabled": True, **fields})


def hexs(value):
    return format(value, "x")


def hexname(name):
    return name.encode().hex()


def pool_state(r0=2_000_000, r1=10**10, tlp=10**6, lp=10**5, a0="hbd", a1="lassecash"):
    return {"a0n": hexname(a0), "a1n": hexname(a1), "r0": hexs(r0), "r1": hexs(r1),
            "tlp": hexs(tlp), f"lp-hive:{ACCOUNT}": hexs(lp)}


def node(commit="c1", line="v1", executor="wasm1", proposals=(), suspended=False):
    return {"git_commit": commit, "active_consensus_line": line,
            "active_consensus_executor": executor, "consensus_activation_version": "1",
            "consensus_version_proposals": list(proposals), "processing_suspended": suspended}


class FakeMagi:
    def __init__(self):
        self.nodes = {url: node() for url in NODES}
        self.contracts = {cid: {"code": f"code-{cid}", "owner": "vsc.dao"}
                          for cid in (CORE, ms.TOKEN_ID, POOL, ROUTER, *ms.DEFAULT_WALLET_CONTRACTS)}
        self.pending = {}
        self.pools = {POOL: pool_state()}
        self.balances = {"hbd": 50_000, "hive": 3_000}
        self.tokens = {}
        self.refuse_dry_run = None
        self.dry_runs = []
        self.verdicts = {}
        self.txs = []
        self.tx_error = None
        self.full_scan_error = None
        self.rc = 1_000_000
        self.gas = 1
        self.scans = []
        self.state_errors = {}
        self.contract_errors = {}

    def node_info(self, url):
        info = self.nodes.get(url)
        if info is None:
            raise MagiError("down")
        return info

    def find_contract(self, cid):
        return self.contracts.get(cid)

    def pending_contract_updates(self, cid):
        if cid in self.contract_errors:
            raise MagiError(self.contract_errors[cid])
        return self.pending.get(cid, [])

    def account_balances(self, account):
        return dict(self.balances)

    def get_state(self, cid, keys, encoding=None):
        assert encoding == "hex"
        if cid in self.state_errors:
            raise MagiError(self.state_errors[cid])
        return dict(self.pools[cid])

    def token_balance(self, token_id, account):
        return self.tokens.get(token_id, 0)

    def account_transactions(self, account, from_block):
        self.scans.append(from_block)
        if self.tx_error or (self.full_scan_error and from_block == 0):
            raise MagiError(self.tx_error or self.full_scan_error)
        return [t for t in self.txs if t["height"] >= from_block]

    def simulate_calls(self, caller, calls):
        self.dry_runs.append(calls)
        if self.refuse_dry_run:
            return [{"success": False, "err_msg": self.refuse_dry_run, "gas_used": 1, "ret": None}]
        return [{"success": True, "err_msg": "", "gas_used": self.gas, "ret": "ok"}
                for _ in calls]

    def available_rc(self, account):
        if isinstance(self.rc, Exception):
            raise self.rc
        return self.rc

    def transaction_verdict(self, trx_id):
        return self.verdicts.get(trx_id, (None, None))


class FakeEngine:
    def begin(self):
        return contextlib.nullcontext(object())


class FakeDB:
    engine = FakeEngine()


class Store:
    """In-memory stand-in for the module's magi_* table helpers."""

    def __init__(self):
        self.watch, self.reviews, self.positions, self.exits = {}, {}, {}, {}
        self.registry = {}
        self.scan = None
        self.next_id = 0

    def load_watch(self, conn):
        return {k: dict(v) for k, v in self.watch.items()}

    def save_seen(self, conn, item, value, now, accept=False):
        row = self.watch.setdefault(item, {"accepted": None, "seen": None})
        row["seen"] = value
        if accept:
            row["accepted"] = value

    def accept_item(self, conn, item, value, now):
        self.watch[item]["accepted"] = value

    def load_hold(self, conn, lock=False):
        row = self.watch.get(ms.HOLD_ITEM)
        return json.loads(row["accepted"]) if row else None

    def save_hold(self, conn, decision, now):
        value = json.dumps(decision.as_hold())
        self.watch[ms.HOLD_ITEM] = {"accepted": value, "seen": value}

    def load_positions(self, conn, account):
        return {k: dict(v) for k, v in self.positions.items()}

    def save_position(self, conn, account, pos, now, source=None, first_tx=None):
        self.positions[pos["pool_id"]] = dict(pos)
        self.registry.setdefault(pos["pool_id"], {"source": source, "first_tx": first_tx,
                                                  "discovered_at": now})

    def load_scan(self, conn):
        return dict(self.scan) if self.scan else None

    def save_scan(self, conn, scan, now):
        self.scan = dict(scan)

    def load_review(self, conn, a, b):
        return self.reviews.get((a, b))

    def save_review(self, conn, record, findings, now):
        self.reviews[(record["from"], record["to"])] = {
            "status": record["status"], "findings": list(findings), "updated_at": now,
            "record": record}

    def insert_exit_row(self, conn, step, level, now):
        self.next_id += 1
        self.exits[self.next_id] = dict(id=self.next_id, status=step.status, step=step.kind,
                                        target=step.target, amount=step.amount,
                                        reason=step.reason, op_id=step.op_id,
                                        body_json=json.dumps(step.body) if step.body else None,
                                        trx_id=None, created_at=now, updated_at=now)
        return self.next_id

    def update_exit_row(self, conn, row_id, now, **fields):
        self.exits[row_id].update(fields, updated_at=now)

    def recent_exit_targets(self, conn, now):
        in_flight, logged = set(), set()
        for r in self.exits.values():
            key = (r["step"], r["target"])
            if r["status"] in (ms.PENDING, ms.BROADCAST):
                in_flight.add(key)
            elif now - r["created_at"] < ms.SHADOW_REPEAT_AFTER and (
                    r["status"] == ms.SHADOW
                    or (r["status"] == ms.SKIPPED and r["step"] == ms.STEP_WITHDRAW)):
                logged.add((*key, r["status"]))
        return in_flight, logged

    def expire_hold(self, conn, now):
        held = self.load_hold(conn)
        if not ms.hold_expired(held, now):
            return None
        del self.watch[ms.HOLD_ITEM]
        return held

    def exit_rows_with_status(self, conn, statuses):
        return [dict(r) for r in self.exits.values() if r["status"] in statuses]

    @contextlib.contextmanager
    def patched(self):
        names = ("load_watch", "save_seen", "accept_item", "load_hold", "save_hold",
                 "load_positions", "save_position", "load_review", "save_review",
                 "insert_exit_row", "update_exit_row", "recent_exit_targets",
                 "exit_rows_with_status", "expire_hold", "load_scan", "save_scan")
        with contextlib.ExitStack() as stack:
            for name in names:
                stack.enter_context(patch.object(ms, name, getattr(self, name)))
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            yield


def no_fetch(url):
    raise AssertionError(f"unexpected fetch {url}")


# --- the level only rises -------------------------------------------------------------
class LevelTests(unittest.TestCase):
    def test_decision_takes_the_most_serious_finding(self):
        d = ms.most_serious([ms.Finding(ms.PAUSE, "a", ""), ms.Finding(ms.EXIT_POOL, "b", "", (POOL,)),
                             ms.Finding(ms.STOP, "c", "")])
        self.assertEqual((d.level, d.pools, d.trading_allowed), (ms.EXIT_POOL, {POOL}, False))

    def test_no_findings_allow_trading(self):
        self.assertTrue(ms.most_serious([]).trading_allowed)

    def test_held_level_is_a_floor(self):
        held = {"level": ms.EXIT_ALL_POOLS, "pools": [POOL], "paid_exit": False, "reasons": ["x"]}
        d = ms.most_serious([ms.Finding(ms.NONE, "fine", "")], held)
        self.assertEqual((d.level, d.pools), (ms.EXIT_ALL_POOLS, {POOL}))

    def test_paid_exit_comes_only_from_a_full_exit_finding(self):
        d = ms.most_serious([ms.Finding(ms.STOP, "a", "", paid_exit=True)])
        self.assertFalse(d.paid_exit)
        d = ms.most_serious([ms.Finding(ms.FULL_EXIT, "a", "", paid_exit=True)])
        self.assertTrue(d.paid_exit)

    def test_a_hold_saved_without_the_manual_key_is_manual(self):
        held = {"level": ms.STOP, "pools": [], "paid_exit": False, "reasons": ["x"]}
        self.assertTrue(ms.most_serious([], held).manual)
        self.assertFalse(ms.hold_expired({**held, "resume_at": "2000-01-01T00:00:00"}, NOW))

    def test_a_stop_without_a_resume_time_makes_the_hold_manual(self):
        upgrade = ms.Finding(ms.STOP, "upgrade", "", resume_at="2026-12-19T22:00:00")
        d = ms.most_serious([upgrade])
        self.assertEqual((d.manual, d.resume_at, d.auto_resume), (False, upgrade.resume_at, True))
        d = ms.most_serious([upgrade, ms.Finding(ms.STOP, "owner", "")])
        self.assertTrue(d.manual)
        self.assertFalse(d.auto_resume)
        # A pause is no hold: it neither makes the hold manual nor sets a time.
        d = ms.most_serious([ms.Finding(ms.PAUSE, "p", "")])
        self.assertEqual((d.manual, d.resume_at), (False, ""))

    def test_a_later_upgrade_only_moves_the_resume_time_later(self):
        held = ms.most_serious([ms.Finding(ms.STOP, "u", "", resume_at="2026-12-20T00:00:00")]).as_hold()
        earlier = ms.Finding(ms.STOP, "u2", "", resume_at="2026-12-19T00:00:00")
        later = ms.Finding(ms.STOP, "u3", "", resume_at="2026-12-21T00:00:00")
        self.assertEqual(ms.most_serious([earlier], held).resume_at, "2026-12-20T00:00:00")
        self.assertEqual(ms.most_serious([later], held).resume_at, "2026-12-21T00:00:00")

    def test_level_alert_prints_only_at_stop_or_above(self):
        self.assertIsNone(ms.level_alert(ms.most_serious([])))
        self.assertIsNone(ms.level_alert(ms.most_serious([ms.Finding(ms.PAUSE, "p", "x")])))
        line = ms.level_alert(ms.most_serious([ms.Finding(ms.STOP, "owner changed", "vsc.dao")]))
        self.assertTrue(line.startswith("ALERT: Magi safety level stop (held until an operator "
                                        "runs --clear-stop): stop: owner changed: vsc.dao"))

    def test_level_alert_names_the_resume_time_of_a_contract_upgrade_hold(self):
        d = ms.most_serious([ms.Finding(ms.STOP, "upgrade", "core", resume_at="2026-12-19T22:00:00")])
        line = ms.level_alert(d)
        self.assertIn("contract-upgrade hold, trading resumes at 2026-12-19T22:00:00 UTC", line)
        self.assertIn("--disable-trading", line)

    def test_level_alert_covers_exit_levels(self):
        d = ms.most_serious([ms.Finding(ms.FULL_EXIT, "consensus changed", "line v2")])
        self.assertTrue(ms.level_alert(d).startswith("ALERT: Magi safety level "
                                                     f"{ms.LEVEL_NAMES[ms.FULL_EXIT]} "))

    def test_only_adds_refuses_a_lower_level(self):
        self.assertEqual(ms.only_adds(ms.STOP, ms.EXIT_POOL), ms.EXIT_POOL)
        with self.assertRaises(AssertionError):
            ms.only_adds(ms.STOP, ms.PAUSE)


class VerdictTests(unittest.TestCase):
    categories = (ms.FULL_EXIT_FILES, ms.EXIT_ALL_POOLS_FILES, ms.STOP_FILES, ms.PAUSE_FILES)

    def verdicts(self):
        yield None
        for kind, conf, fees in itertools.product(ms.VERDICTS, ("low", "medium", "high"),
                                                  (False, True)):
            yield {"verdict": kind, "confidence": conf, "fees_changed": fees}

    def test_no_verdict_resumes_trading_on_a_risk_file(self):
        for category in self.categories:
            for verdict in self.verdicts():
                level, _ = ms.level_for_verdict(category, verdict)
                self.assertGreaterEqual(level, ms.PAUSE, (category, verdict))

    def test_no_verdict_lowers_a_hard_rule(self):
        for rule_level in range(ms.FULL_EXIT + 1):
            for category in self.categories:
                for verdict in self.verdicts():
                    level, paid = ms.level_for_verdict(category, verdict)
                    d = ms.most_serious([ms.Finding(rule_level, "rule", ""),
                                         ms.Finding(level, "verdict", "", paid_exit=paid)])
                    self.assertGreaterEqual(d.level, rule_level)

    def test_paid_exit_needs_a_high_confidence_increase_on_a_full_exit_file(self):
        for category in self.categories:
            for verdict in self.verdicts():
                level, paid = ms.level_for_verdict(category, verdict)
                expected = (category == ms.FULL_EXIT_FILES and verdict is not None
                            and verdict["verdict"] == "increased" and verdict["confidence"] == "high")
                self.assertEqual(paid, expected, (category, verdict))
                if paid:
                    self.assertEqual(level, ms.FULL_EXIT)

    def test_unclear_or_failed_leaves_magi_pulls_pools_or_stops_by_category(self):
        for verdict in (None, {"verdict": "unclear", "confidence": "high"},
                        {"verdict": "increased", "confidence": "medium"}):
            # Ruling of 2026-12-24: HIVE and HBD go home, and no bridge fee is paid.
            self.assertEqual(ms.level_for_verdict(ms.FULL_EXIT_FILES, verdict), (ms.FULL_EXIT, False))
            self.assertEqual(ms.level_for_verdict(ms.EXIT_ALL_POOLS_FILES, verdict)[0], ms.EXIT_ALL_POOLS)
            self.assertEqual(ms.level_for_verdict(ms.STOP_FILES, verdict)[0], ms.STOP)
            self.assertEqual(ms.level_for_verdict(ms.PAUSE_FILES, verdict)[0], ms.STOP)

    def test_no_verdict_resumes_trading_on_a_risk_list_file(self):
        # Ruling of 2026-12-18: unchanged or decreased, at any confidence, still stops.
        for category in ms.RISK_LIST_CATEGORIES:
            for verdict in self.verdicts():
                level, _ = ms.level_for_verdict(category, verdict)
                self.assertGreaterEqual(level, ms.STOP, (category, verdict))

    def test_unchanged_stops_on_a_risk_list_file_and_pauses_elsewhere(self):
        for kind, conf in itertools.product(("unchanged", "decreased"), ("low", "medium", "high")):
            ok = {"verdict": kind, "confidence": conf, "fees_changed": False}
            for category in ms.RISK_LIST_CATEGORIES:
                self.assertEqual(ms.level_for_verdict(category, ok), (ms.STOP, False))
            self.assertEqual(ms.level_for_verdict(ms.PAUSE_FILES, ok), (ms.PAUSE, False))

    def test_fee_changes_stop(self):
        ok = {"verdict": "unchanged", "confidence": "high", "fees_changed": True}
        self.assertEqual(ms.level_for_verdict(ms.PAUSE_FILES, ok)[0], ms.STOP)

    def test_tests_and_docs_change_nothing(self):
        self.assertEqual(ms.level_for_verdict(ms.LOG_ONLY_FILES, None), (ms.NONE, False))

    def test_a_lower_confidence_bar_is_configurable(self):
        medium = {"verdict": "increased", "confidence": "medium"}
        self.assertEqual(ms.level_for_verdict(ms.FULL_EXIT_FILES, medium, "medium"),
                         (ms.FULL_EXIT, True))


# --- file lists and Go parsing ---------------------------------------------------------
class CategoryTests(unittest.TestCase):
    def test_categories(self):
        cases = {
            "modules/common/system-config/system-config.go": ms.FULL_EXIT_FILES,
            "modules/gateway/withdraw.go": ms.FULL_EXIT_FILES,
            "lib/btcvault/vault.go": ms.FULL_EXIT_FILES,
            "modules/wasm/runtime.go": ms.EXIT_ALL_POOLS_FILES,
            "modules/state-processing/apply.go": ms.EXIT_ALL_POOLS_FILES,
            "modules/incentive-pendulum/wasm/applier.go": ms.EXIT_ALL_POOLS_FILES,
            "modules/rc-system/rc.go": ms.STOP_FILES,
            "modules/p2p/peers.go": ms.PAUSE_FILES,
            "modules/gateway/withdraw_test.go": ms.LOG_ONLY_FILES,
            "docs/consensus.md": ms.LOG_ONLY_FILES,
            "tests/vault/fixture.json": ms.LOG_ONLY_FILES,
        }
        for path, category in cases.items():
            self.assertEqual(ms.file_category(path), category, path)

    def test_worst_category(self):
        self.assertEqual(ms.worst_category([ms.PAUSE_FILES, ms.STOP_FILES]), ms.STOP_FILES)
        self.assertEqual(ms.worst_category([]), ms.LOG_ONLY_FILES)

    def test_changed_ids_reads_only_changed_lines(self):
        patch_text = f"--- a/x\n+++ b/x\n {POOL} context\n+uses {ROUTER}\n-old {CORE}\n"
        self.assertEqual(ms.changed_ids(patch_text, [POOL, ROUTER, CORE]), {ROUTER, CORE})


SYSTEM_CONFIG = '''package systemconfig

// GatewayWallet: "old" in a comment must not count
func DevnetConfig() SystemConfig {
	return SystemConfig{
		GatewayWallet: "dev",
	}
}

func MainnetConfig() SystemConfig {
	return SystemConfig{
		GatewayWallet: "vsc.gateway", // trailing comment
		Url: "https://x//y",
		PendulumSlipParityHeight: %s,
		NewThingHeight: 0,
		BlockInterval: 10,
		Pool: Pool{Id: "a"},
		Pool: Pool{Id: "b"},
		%s
	}
}

func other() {}
'''


class GoParsingTests(unittest.TestCase):
    def test_strip_comments_keeps_strings(self):
        text = 'a := "x//y" // gone\nb := `/* kept */` /* gone */ + \'/\''
        out = ms.strip_go_comments(text)
        self.assertIn('"x//y"', out)
        self.assertIn("`/* kept */`", out)
        self.assertNotIn("gone", out)

    def test_mainnet_fields(self):
        fields = ms.mainnet_fields(SYSTEM_CONFIG % ("112_096_000", ""))
        self.assertEqual(fields["GatewayWallet"], '"vsc.gateway"')
        self.assertEqual(fields["Url"], '"https://x//y"')
        self.assertEqual((fields["Pool"], fields["Pool#2"]), ('Pool{Id: "a"}', 'Pool{Id: "b"}'))
        with self.assertRaises(ValueError):
            ms.mainnet_fields("package x")

    def test_top_level_assignments(self):
        source = '''package params
var (
	A = 1
	B uint64 = 2 // two
)
const C = "c"
var D = map[string]int{
	"x": 1,
}
func f() {
	E = 5
}
'''
        fields = ms.top_level_assignments(source)
        self.assertEqual((fields["A"], fields["B"], fields["C"]), ("1", "2", '"c"'))
        self.assertIn('"x": 1', fields["D"])
        self.assertNotIn("E", fields)

    def test_new_key_at_zero_is_ignored(self):
        old = ms.mainnet_fields(SYSTEM_CONFIG % ("1", ""))
        new = ms.mainnet_fields(SYSTEM_CONFIG % ("1", "LaterHeight: 0,"))
        self.assertEqual(ms.config_changes(old, new), [])

    def level_for(self, key, before, after):
        return [(f.level, f.paid_exit) for f in ms.hard_rule_findings([(key, before, after)], "f")]

    def test_hard_rules(self):
        self.assertEqual(self.level_for("GatewayWallet", '"a"', '"b"'), [(ms.FULL_EXIT, True)])
        self.assertEqual(self.level_for("TssKeyThreshold", "2", "3"), [(ms.FULL_EXIT, True)])
        self.assertEqual(self.level_for("EthChainID", "1", "2"), [(ms.FULL_EXIT, True)])
        self.assertEqual(self.level_for("PendulumSlipParityHeight", "0", "5"), [(ms.STOP, False)])
        self.assertEqual(self.level_for("SwapFeeBps", "8", "9"), [(ms.STOP, False)])
        self.assertEqual(self.level_for("NewThingHeight", "0", "100"), [(ms.STOP, False)])
        self.assertEqual(self.level_for("MaxTxSize", "10", "20"), [(ms.STOP, False)])
        self.assertEqual(self.level_for("RcLimit", "10", "20"), [(ms.STOP, False)])
        self.assertEqual(self.level_for("BlockInterval", "10", "20"), [(ms.PAUSE, False)])
        self.assertEqual(self.level_for("MethodName", "a", "b"), [(ms.PAUSE, False)])


# --- the Claude risk check --------------------------------------------------------------
GOOD = {"verdict": "unchanged", "confidence": "high", "funds_path": "", "files": ["a.go:1-2"],
        "fees_changed": False, "reasoning": "Logging only."}


def response(text=None, stop="end_turn"):
    content = [types.SimpleNamespace(type="thinking", thinking="")]
    if text is not None:
        content.append(types.SimpleNamespace(type="text", text=text))
    return types.SimpleNamespace(stop_reason=stop, content=content)


class RiskCheckTests(unittest.TestCase):
    def test_parse_verdict_is_strict(self):
        self.assertEqual(ms.parse_verdict(json.dumps(GOOD)), GOOD)
        for bad in ("not json", json.dumps({**GOOD, "extra": 1}),
                    json.dumps({k: v for k, v in GOOD.items() if k != "files"}),
                    json.dumps({**GOOD, "verdict": "safe"}),
                    json.dumps({**GOOD, "confidence": "certain"}),
                    json.dumps({**GOOD, "fees_changed": "no"}), None):
            with self.assertRaises(ms.RiskCheckError):
                ms.parse_verdict(bad)

    def test_request_shape(self):
        client = Mock()
        client.beta.messages.create.return_value = response(json.dumps(GOOD))
        verdict = ms.claude_risk_check(risk(), client)("the prompt")
        self.assertEqual(verdict, GOOD)
        kwargs = client.beta.messages.create.call_args.kwargs
        self.assertEqual(kwargs["model"], "claude-opus-5-5")
        self.assertEqual(kwargs["betas"], ["server-side-fallback-2026-07-01"])
        self.assertEqual(kwargs["fallbacks"], "default")
        self.assertEqual(kwargs["thinking"], {"type": "adaptive"})
        self.assertEqual(kwargs["output_config"]["effort"], "high")
        self.assertEqual(kwargs["output_config"]["format"]["schema"], ms.VERDICT_SCHEMA)
        self.assertIn("untrusted", kwargs["system"])
        self.assertEqual(kwargs["messages"], [{"role": "user", "content": "the prompt"}])

    def test_refusal_cutoff_and_api_error_are_unclear(self):
        for answer in (response(stop="refusal"), response(stop="max_tokens"),
                       response(None)):
            client = Mock()
            client.beta.messages.create.return_value = answer
            with self.assertRaises(ms.RiskCheckError):
                ms.claude_risk_check(risk(), client)("p")
        client = Mock()
        client.beta.messages.create.side_effect = RuntimeError("overloaded")
        with self.assertRaises(ms.RiskCheckError):
            ms.claude_risk_check(risk(), client)("p")

    def test_missing_package_is_unclear(self):
        with patch.dict(sys.modules, {"anthropic": None}):
            with self.assertRaises(ms.RiskCheckError):
                ms.claude_risk_check(risk())("p")

    def test_prompt_marks_the_diff_and_leaves_out_docs(self):
        files = [{"filename": "a.go", "category": ms.PAUSE_FILES, "patch": "+x"},
                 {"filename": "README.md", "category": ms.LOG_ONLY_FILES, "patch": "+secret"}]
        prompt = ms.risk_prompt("c1", "c2", files, "pools")
        self.assertIn("<diff>", prompt)
        self.assertIn("+x", prompt)
        self.assertNotIn("+secret", prompt)

    def test_no_api_key_setting_exists(self):
        settings = ms.RiskSettings.from_config({"magi_risk_assessment": {"api_key": "sk-x"}})
        self.assertNotIn("sk-x", repr(settings))


# --- release review -------------------------------------------------------------------------
def fetcher(files, raw=None):
    raw = raw or {}

    def get(url):
        if url.startswith("https://api.github.com/"):
            if files is None:
                raise OSError("403")
            return json.dumps({"files": files})
        for (commit, path), text in raw.items():
            if url.endswith(f"/{commit}/{path}"):
                return text
        raise OSError(f"404 {url}")
    return get


def gofile(name, patch_text="+changed"):
    return {"filename": name, "status": "modified", "patch": patch_text}


class ReviewTests(unittest.TestCase):
    def review(self, files, raw=None, verdict=GOOD, risk_settings=None):
        check = Mock(return_value=verdict) if not isinstance(verdict, Exception) else \
            Mock(side_effect=verdict)
        findings, record = ms.review_release("c1", "c2", safety(), risk_settings or risk(), "pos",
                                             fetcher(files, raw), check)
        return ms.most_serious(findings), record, check

    def test_docs_only_release_is_logged_only(self):
        d, record, check = self.review([gofile("docs/a.md"), gofile("x/y_test.go")])
        self.assertEqual((d.level, record["status"]), (ms.NONE, "OK"))
        check.assert_not_called()

    def test_unchanged_verdict_pauses(self):
        d, record, _ = self.review([gofile("modules/p2p/x.go")])
        self.assertEqual((d.level, record["status"]), (ms.PAUSE, "OK"))

    def test_unchanged_verdict_on_a_risk_list_file_stops_until_an_operator(self):
        for path in ("modules/wasm/x.go", "modules/rc-system/x.go", "modules/gateway/x.go"):
            d, record, _ = self.review([gofile(path)])
            self.assertEqual((d.level, d.manual, record["status"]), (ms.STOP, True, "OK"), path)

    def test_high_increase_on_a_full_exit_file_leaves_magi(self):
        bad = {**GOOD, "verdict": "increased", "confidence": "high", "funds_path": "gateway"}
        d, _, _ = self.review([gofile("modules/gateway/w.go")], verdict=bad)
        self.assertEqual((d.level, d.paid_exit, d.pools), (ms.FULL_EXIT, True, set()))

    def test_risk_check_off_counts_as_unclear(self):
        d, record, check = self.review([gofile("modules/wasm/x.go")],
                                       risk_settings=risk(enabled=False))
        self.assertEqual((d.level, record["status"]), (ms.EXIT_ALL_POOLS, "FAILED"))
        check.assert_not_called()

    def test_failed_check_counts_as_unclear(self):
        d, record, _ = self.review([gofile("modules/rc-system/x.go")],
                                   verdict=ms.RiskCheckError("down"))
        self.assertEqual((d.level, record["status"], record["error"]), (ms.STOP, "FAILED", "down"))

    def test_missing_patch_or_huge_diff_is_unclear_without_asking(self):
        d, _, check = self.review([gofile("modules/wasm/x.go", None)])
        self.assertEqual(d.level, ms.EXIT_ALL_POOLS)
        check.assert_not_called()
        d, _, check = self.review([gofile("modules/p2p/x.go", "+" * 50)],
                                  risk_settings=risk(max_diff_chars=10))
        self.assertEqual(d.level, ms.STOP)
        check.assert_not_called()

    def test_unreadable_diff_is_a_full_exit_without_paid_exits(self):
        d, record, check = self.review(None)
        self.assertEqual((d.level, d.paid_exit, d.pools, record["status"]),
                         (ms.FULL_EXIT, False, set(), "FAILED"))
        check.assert_not_called()

    def test_router_or_held_pool_on_a_changed_line(self):
        # The router reaches every pool: exit_all_pools names none, the exit takes them all.
        d, _, _ = self.review([gofile("modules/p2p/x.go", f"+{ROUTER}")])
        self.assertEqual((d.level, d.pools), (ms.EXIT_ALL_POOLS, set()))
        d, _, _ = self.review([gofile("modules/p2p/x.go", f"+{POOL}")])
        self.assertEqual((d.level, d.pools), (ms.EXIT_POOL, {POOL}))

    def test_decreased_verdict_cannot_lower_a_hard_rule(self):
        raw = {("c1", ms.SYSTEM_CONFIG_PATH): SYSTEM_CONFIG % ("1", ""),
               ("c2", ms.SYSTEM_CONFIG_PATH): SYSTEM_CONFIG % ("1", 'BridgeVault: "new",')}
        safe = {**GOOD, "verdict": "decreased"}
        d, _, _ = self.review([gofile(ms.SYSTEM_CONFIG_PATH)], raw, verdict=safe)
        self.assertEqual((d.level, d.paid_exit), (ms.FULL_EXIT, True))

    def test_unreadable_config_file_pulls_pools(self):
        d, _, _ = self.review([gofile(ms.PARAMS_PATH)], raw={})
        self.assertEqual(d.level, ms.EXIT_ALL_POOLS)

    def test_github_file_list_at_its_limit_is_unreadable(self):
        files = [gofile(f"docs/{i}.md") for i in range(300)]
        d, record, _ = self.review(files)
        self.assertEqual((d.level, record["status"]), (ms.FULL_EXIT, "FAILED"))


# --- the whole check ------------------------------------------------------------------------
class CheckTests(unittest.TestCase):
    def setUp(self):
        self.store = Store()
        self.magi = FakeMagi()
        self.risk_check = Mock(return_value=GOOD)

    def run_check(self, settings=None, risk_settings=None, get=no_fetch, now=NOW):
        with self.store.patched():
            return ms.check(FakeDB(), self.magi, settings or safety(), risk_settings or risk(), now,
                            get, self.risk_check)

    def baseline(self, **settings):
        d = self.run_check(safety(**settings) if settings else None)
        self.assertEqual(d.level, ms.PAUSE)
        self.assertTrue(self.run_check(safety(**settings) if settings else None).trading_allowed)

    def test_first_run_records_the_baseline_and_pauses(self):
        d = self.run_check()
        self.assertEqual(d.level, ms.PAUSE)
        self.assertEqual(self.store.watch[f"contract:{POOL}:code"]["accepted"], f"code-{POOL}")
        self.assertIn(POOL, self.store.positions)
        self.assertTrue(self.run_check().trading_allowed)

    def test_pool_code_change_exits_that_pool_and_holds(self):
        self.baseline()
        self.magi.contracts[POOL]["code"] = "new"
        d = self.run_check()
        self.assertEqual((d.level, d.pools), (ms.EXIT_POOL, {POOL}))
        self.magi.contracts[POOL]["code"] = f"code-{POOL}"
        self.assertEqual(self.run_check().level, ms.EXIT_POOL)  # held until the resume time

    def test_queued_contract_upgrade_resumes_trading_after_72_hours(self):
        self.baseline()
        self.magi.pending[CORE] = [{"code": "v2", "activation_height": 5}]
        d = self.run_check()
        self.assertEqual((d.level, d.manual, d.resume_at), (ms.STOP, False, "2026-12-19T22:00:00"))
        # The queued update is the baseline at once; the hold carries the wait.
        row = self.store.watch[f"contract:{CORE}:pending"]
        self.assertEqual(row["accepted"], row["seen"])
        # The upgrade lands after the 48-hour cooldown: the resume time stays at +72 hours.
        self.magi.pending[CORE] = []
        self.magi.contracts[CORE]["code"] = "v2"
        d = self.run_check(now=NOW + timedelta(hours=48))
        self.assertEqual((d.level, d.resume_at), (ms.STOP, "2026-12-19T22:00:00"))
        self.assertEqual(self.run_check(now=NOW + timedelta(hours=71)).level, ms.STOP)
        self.assertTrue(self.run_check(now=NOW + timedelta(hours=72)).trading_allowed)
        self.assertNotIn(ms.HOLD_ITEM, self.store.watch)
        self.assertTrue(self.run_check(now=NOW + timedelta(hours=73)).trading_allowed)

    def test_an_upgrade_that_lands_late_moves_the_resume_time_later(self):
        self.baseline()
        self.magi.pending[POOL] = [{"code": "v2", "activation_height": 5}]
        self.assertEqual(self.run_check().resume_at, "2026-12-19T22:00:00")
        self.magi.pending[POOL] = []
        self.magi.contracts[POOL]["code"] = "v2"
        d = self.run_check(now=NOW + timedelta(hours=60))
        self.assertEqual((d.level, d.pools, d.resume_at),
                         (ms.EXIT_POOL, {POOL}, "2026-12-20T10:00:00"))
        self.assertEqual(self.run_check(now=NOW + timedelta(hours=72)).level, ms.EXIT_POOL)
        self.assertTrue(self.run_check(now=NOW + timedelta(hours=84)).trading_allowed)

    def test_owner_change_or_a_mixed_hold_never_ends_by_itself(self):
        self.baseline()
        self.magi.contracts[CORE]["owner"] = "someone"
        self.magi.contracts[POOL]["code"] = "new"
        d = self.run_check()
        self.assertEqual((d.level, d.manual), (ms.EXIT_POOL, True))
        self.assertEqual(self.run_check(now=NOW + timedelta(days=30)).level, ms.EXIT_POOL)

    def test_disable_trading_keeps_an_upgrade_hold(self):
        self.baseline()
        self.magi.contracts[CORE]["code"] = "new"
        self.assertTrue(self.run_check().auto_resume)
        with self.store.patched():
            held = ms.disable_trading(None, NOW + timedelta(hours=1))
        self.assertEqual((held["level"], held["manual"]), (ms.STOP, True))
        self.assertEqual(self.run_check(now=NOW + timedelta(days=5)).level, ms.STOP)

    def test_disable_trading_with_nothing_held_stops(self):
        self.baseline()
        with self.store.patched():
            ms.disable_trading(None, NOW)
        d = self.run_check()
        self.assertEqual((d.level, d.manual), (ms.STOP, True))

    def test_a_hold_made_manual_during_the_cycle_stays(self):
        self.baseline()
        self.magi.contracts[CORE]["code"] = "new"
        self.run_check()

        def operator_first(conn, now):
            ms.disable_trading(conn, now)
            return Store.expire_hold(self.store, conn, now)

        self.store.expire_hold = operator_first
        d = self.run_check(now=NOW + timedelta(hours=25))
        self.assertEqual((d.level, d.manual), (ms.STOP, True))
        self.assertIn(ms.HOLD_ITEM, self.store.watch)

    def test_risk_list_release_with_an_unchanged_verdict_stops_until_an_operator(self):
        self.baseline()
        for url in NODES:
            self.magi.nodes[url] = node(commit="c2")
        get = fetcher([gofile("modules/wasm/x.go")])
        d = self.run_check(get=get)
        self.assertEqual((d.level, d.manual), (ms.STOP, True))
        self.assertEqual(self.store.watch["node:git_commit"]["accepted"], "c1")
        self.assertEqual(self.run_check(get=get, now=NOW + timedelta(days=5)).level, ms.STOP)

    def test_lassecash_owner_change_stops(self):
        self.baseline()
        self.magi.contracts[CORE]["owner"] = "someone"
        self.assertEqual(self.run_check().level, ms.STOP)

    def test_router_update_queued_pulls_every_pool(self):
        self.baseline()
        self.magi.pending[ROUTER] = [{"code": "x", "activation_height": 5}]
        d = self.run_check()
        self.assertEqual((d.level, d.pools), (ms.EXIT_ALL_POOLS, set()))
        self.assertEqual(ms.exit_pools(d, d.positions, safety()), {POOL})

    def test_consensus_proposal_is_a_full_exit(self):
        self.baseline()
        for url in NODES:
            self.magi.nodes[url] = node(proposals=[{"target": "v2", "activation_epoch": 9}])
        d = self.run_check()
        self.assertEqual((d.level, d.paid_exit, d.manual), (ms.FULL_EXIT, True, True))
        # A consensus change stays disabled until an operator reactivates trading.
        self.assertEqual(self.run_check(now=NOW + timedelta(days=30)).level, ms.FULL_EXIT)

    def test_processing_suspended_is_a_full_exit(self):
        self.baseline()
        self.magi.nodes[NODES[0]] = node(suspended=True)
        self.assertEqual(self.run_check().level, ms.FULL_EXIT)

    def test_too_few_nodes_pauses_without_a_hold(self):
        self.baseline()
        del self.magi.nodes[NODES[1]]
        self.assertEqual(self.run_check().level, ms.PAUSE)
        self.magi.nodes[NODES[1]] = node()
        self.assertTrue(self.run_check().trading_allowed)

    def test_nodes_that_disagree_stop(self):
        self.baseline()
        self.magi.nodes[NODES[1]] = node(line="v2")
        self.assertEqual(self.run_check().level, ms.STOP)

    def test_withdrawal_address_change_stops(self):
        cfg = dict(bridged=(("btc", "tok", "bc1old", None),))
        self.baseline(**cfg)
        d = self.run_check(safety(bridged=(("btc", "tok", "bc1new", None),)))
        self.assertEqual(d.level, ms.STOP)

    def test_docs_release_advances_the_baseline(self):
        self.baseline()
        for url in NODES:
            self.magi.nodes[url] = node(commit="c2")
        get = fetcher([gofile("docs/a.md")])
        self.assertEqual(self.run_check(get=get).level, ms.NONE)
        self.assertEqual(self.store.watch["node:git_commit"]["accepted"], "c2")

    def test_risky_release_holds_and_a_later_verdict_cannot_lift_it(self):
        self.baseline()
        for url in NODES:
            self.magi.nodes[url] = node(commit="c2")
        get = fetcher([gofile("modules/wasm/x.go")])
        self.risk_check.side_effect = ms.RiskCheckError("down")
        self.assertEqual(self.run_check(get=get).level, ms.EXIT_ALL_POOLS)
        self.assertEqual(self.store.watch["node:git_commit"]["accepted"], "c1")
        # Retried after retry_minutes; a clean verdict now does not lower the hold.
        self.risk_check.side_effect = None
        self.risk_check.return_value = {**GOOD, "verdict": "decreased"}
        d = self.run_check(get=get, now=NOW + timedelta(minutes=11))
        self.assertEqual(d.level, ms.EXIT_ALL_POOLS)
        self.assertEqual(self.risk_check.call_count, 2)

    def test_an_unassessed_release_on_custody_code_is_a_full_exit_with_one_hour(self):
        # Ruling of 2026-12-24. The gateway code controls the account that holds HIVE and HBD.
        self.baseline()
        for url in NODES:
            self.magi.nodes[url] = node(commit="c2")
        d = self.run_check(risk_settings=risk(enabled=False), now=NOW + timedelta(minutes=10),
                           get=fetcher([gofile("modules/gateway/multisig.go")]))
        self.assertEqual((d.level, d.manual, d.paid_exit), (ms.FULL_EXIT, True, False))
        self.assertEqual(d.exit_by, (NOW + timedelta(hours=1)).isoformat(timespec="seconds"))

    def test_failed_review_waits_before_retrying(self):
        self.baseline()
        for url in NODES:
            self.magi.nodes[url] = node(commit="c2")
        get = fetcher([gofile("modules/p2p/x.go")])
        self.risk_check.side_effect = ms.RiskCheckError("down")
        self.run_check(get=get)
        self.run_check(get=get, now=NOW + timedelta(minutes=5))
        self.assertEqual(self.risk_check.call_count, 1)

    def test_operator_accept_and_clear_resume_trading(self):
        self.baseline()
        self.magi.contracts[CORE]["code"] = "new"
        self.assertEqual(self.run_check().level, ms.STOP)
        for row in self.store.watch.values():
            row["accepted"] = row["seen"] if row is not self.store.watch[ms.HOLD_ITEM] else row["accepted"]
        del self.store.watch[ms.HOLD_ITEM]
        self.assertTrue(self.run_check().trading_allowed)


class GuardedCheckTests(unittest.TestCase):
    def test_magi_error_pauses_without_a_hold(self):
        store = Store()
        with store.patched(), patch.object(ms, "check", side_effect=MagiError("down")):
            d = ms.guarded_check(FakeDB(), None, safety(), risk(), NOW)
        self.assertEqual((d.level, d.positions), (ms.PAUSE, {}))
        self.assertNotIn(ms.HOLD_ITEM, store.watch)

    def test_unknown_error_stops_and_holds(self):
        store = Store()
        with store.patched(), patch.object(ms, "check", side_effect=KeyError("x")):
            d = ms.guarded_check(FakeDB(), None, safety(), risk(), NOW)
        self.assertEqual(d.level, ms.STOP)
        self.assertIn(ms.HOLD_ITEM, store.watch)

    def test_held_exit_survives_a_failed_read(self):
        store = Store()
        store.save_hold(None, ms.most_serious([ms.Finding(ms.EXIT_ALL_POOLS, "x", "", (POOL,))]), NOW)
        with store.patched(), patch.object(ms, "check", side_effect=MagiError("down")):
            d = ms.guarded_check(FakeDB(), None, safety(), risk(), NOW)
        self.assertEqual(d.level, ms.EXIT_ALL_POOLS)

    def test_database_down_is_a_stop(self):
        db = Mock()
        db.engine.begin.side_effect = RuntimeError("db down")
        with patch.object(ms, "check", side_effect=KeyError("x")), \
                contextlib.redirect_stdout(io.StringIO()):
            d = ms.guarded_check(db, None, safety(), risk(), NOW)
        self.assertEqual(d.level, ms.STOP)


# --- pool discovery and the exit hierarchy -----------------------------------------------
POOL2 = "vsc1BoaniA5HW56GuQy6pVdoZfMcVaaDfnC8kp"    # HBD/HIVE, reached through the router
NOT_POOL = "vsc1NotAPool"


def deposit_tx(trx, height, pool, status="CONFIRMED", kind="deposit", signer=ACCOUNT):
    """A router execute call; the ledger pays the router and the pool, as on chain."""
    return {"trx_id": trx, "height": height, "status": status, "auths": [f"hive:{signer}"],
            "calls": [(ROUTER, "execute", json.dumps({"type": kind, "asset0": "hbd",
                                                       "asset1": "hive"}))],
            "ledger_to": [f"contract:{ROUTER}", f"contract:{pool}", f"hive:{ACCOUNT}"]}


def add_liquidity_tx(trx, height, contract, signer=ACCOUNT):
    return {"trx_id": trx, "height": height, "status": "CONFIRMED", "auths": [f"hive:{signer}"],
            "calls": [(contract, "add_liquidity", "573532082517|195839000")],
            "ledger_to": [f"contract:{contract}"]}


class DiscoveryTests(unittest.TestCase):
    def test_router_deposits_and_direct_adds_name_pools(self):
        records = [deposit_tx("t2", 20, POOL2), add_liquidity_tx("t1", 10, POOL),
                   deposit_tx("t3", 30, POOL2)]
        self.assertEqual(ms.deposit_pools(records, safety()), {POOL: "t1", POOL2: "t2"})

    def test_only_confirmed_deposits_count_and_swaps_never_do(self):
        records = [deposit_tx("t1", 10, POOL2, status="FAILED"),
                   deposit_tx("t2", 11, POOL2, status="UNCONFIRMED"),
                   deposit_tx("t3", 12, POOL2, kind="swap"),
                   {**deposit_tx("t4", 13, POOL2), "calls": [(ROUTER, "execute", "not json")]}]
        self.assertEqual(ms.deposit_pools(records, safety()), {})

    def test_the_lassecash_core_and_router_are_never_pools(self):
        # The account adds liquidity to the core pool, whose rewards are
        # time-weighted: the check never tracks or exits it (ruling of 2026-12-21).
        records = [add_liquidity_tx("t1", 10, CORE), add_liquidity_tx("t2", 11, ms.TOKEN_ID),
                   deposit_tx("t3", 12, CORE)]
        self.assertEqual(ms.deposit_pools(records, safety()), {})
        self.assertNotIn(CORE, ms.tracked_pools(safety(), {CORE: {}}, {CORE: "t1"}))

    def test_the_cursor_waits_for_transactions_that_are_not_final(self):
        records = [deposit_tx("t1", 50, POOL2), deposit_tx("t2", 40, POOL2, status="INCLUDED"),
                   deposit_tx("t3", 45, POOL2, status="UNCONFIRMED")]
        self.assertEqual(ms.next_scan_block(records, 10), 40)
        self.assertEqual(ms.next_scan_block(records[:1], 10), 50)
        self.assertEqual(ms.next_scan_block([], 10), 10)

    def test_a_failed_scan_alerts_once_and_keeps_the_cursor(self):
        magi = FakeMagi()
        magi.tx_error = "indexer down"
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            start = {"block": 70, "failing": False, "full_at": NOW.isoformat()}
            found, scan = ms.discover_pools(magi, safety(), start, NOW)
            found2, scan2 = ms.discover_pools(magi, safety(), scan, NOW)
            magi.tx_error = None
            magi.txs = [deposit_tx("t1", 80, POOL2)]
            found3, scan3 = ms.discover_pools(magi, safety(), scan2, NOW)
        self.assertEqual((found, scan), ({}, {**start, "failing": True}))
        self.assertEqual(scan2, {**start, "failing": True})
        self.assertEqual(out.getvalue().count("ALERT:"), 1)
        self.assertIn("pool discovery recovered", out.getvalue())
        self.assertEqual(found3, {POOL2: "t1"})
        self.assertEqual((scan3["block"], scan3["failing"]), (80, False))
        self.assertEqual(magi.scans, [70, 70, 70])


class PoolHierarchyTests(unittest.TestCase):
    """Pools come from the account's deposits; a pool's own change leaves that
    pool; a change that reaches every pool leaves every pool with LP."""

    def setUp(self):
        self.store = Store()
        self.magi = FakeMagi()
        self.magi.contracts[POOL2] = {"code": f"code-{POOL2}", "owner": "vsc.dao"}
        self.magi.pools[POOL2] = pool_state(a1="hive", lp=7_000)
        self.magi.txs = [deposit_tx("t1", 100, POOL2)]
        self.risk_check = Mock(return_value=GOOD)
        self.out = io.StringIO()

    def run_check(self, settings=None, now=NOW):
        with self.store.patched(), contextlib.redirect_stdout(self.out):
            return ms.check(FakeDB(), self.magi, settings or safety(), risk(), now, no_fetch,
                            self.risk_check)

    def baseline(self):
        self.assertEqual(self.run_check().level, ms.PAUSE)
        self.assertTrue(self.run_check().trading_allowed)

    def removals(self, d, settings=None):
        steps = ms.plan_exits(d, d.positions, d.previous_positions, d.balances, [],
                              settings or safety(), ms.SHADOW)
        return sorted(s.target for s in steps if s.kind == ms.STEP_REMOVE)

    def test_a_deposit_pool_is_tracked_watched_and_recorded(self):
        self.baseline()
        self.assertEqual(self.store.registry[POOL2]["source"], ms.SOURCE_DEPOSIT)
        self.assertEqual(self.store.registry[POOL2]["first_tx"], "t1")
        self.assertEqual(self.store.registry[POOL]["source"], ms.SOURCE_TRADE_POOL)
        self.assertEqual(self.store.watch[f"contract:{POOL2}:code"]["accepted"], f"code-{POOL2}")
        # The first scan reads the whole history; later scans start at the newest block.
        self.assertEqual(self.magi.scans, [0, 100])
        self.assertEqual((self.store.scan["block"], self.store.scan["failing"]), (100, False))

    def test_a_pool_upgrade_exits_only_that_pool(self):
        self.baseline()
        self.magi.contracts[POOL2]["code"] = "v2"
        d = self.run_check()
        self.assertEqual((d.level, d.pools), (ms.EXIT_POOL, {POOL2}))
        self.assertEqual(self.removals(d), [POOL2])

    def test_a_router_upgrade_exits_every_pool_with_lp(self):
        self.baseline()
        self.magi.pending[ROUTER] = [{"code": "x", "activation_height": 5}]
        d = self.run_check()
        self.assertEqual(d.level, ms.EXIT_ALL_POOLS)
        self.assertEqual(self.removals(d), sorted([POOL, POOL2]))
        self.assertIn("ALERT: Magi safety level exit_all_pools", ms.level_alert(d))

    def test_a_full_exit_never_touches_the_core_pool(self):
        self.magi.txs.append(add_liquidity_tx("t2", 101, CORE))
        self.magi.pools[CORE] = pool_state(lp=10**5)
        settings = ms.SafetySettings.from_config(
            {"magi_safety": {"pools": [CORE]}, "lassecash_arb": {}})
        settings = replace(settings, magi_nodes=NODES)
        self.assertEqual(self.run_check(settings).level, ms.PAUSE)
        for url in NODES:
            self.magi.nodes[url] = node(suspended=True)
        d = self.run_check(settings)
        self.assertEqual(d.level, ms.FULL_EXIT)
        self.assertNotIn(CORE, d.positions)
        self.assertEqual(self.removals(d, settings), sorted([POOL, POOL2]))
        # Even a decision that names the core pool leaves it in place.
        d.pools.add(CORE)
        d.positions[CORE] = position()
        self.assertNotIn(CORE, ms.exit_pools(d, d.positions, settings))

    def test_a_change_on_a_pool_without_lp_is_baseline_not_a_finding(self):
        self.magi.pools[POOL2] = pool_state(a1="hive", lp=0)
        self.baseline()
        self.magi.contracts[POOL2]["code"] = "v2"
        self.assertTrue(self.run_check().trading_allowed)
        self.assertEqual(self.store.watch[f"contract:{POOL2}:code"]["accepted"], "v2")
        # A new deposit there starts from the current code: no finding.
        self.magi.pools[POOL2] = pool_state(a1="hive", lp=500)
        self.assertTrue(self.run_check().trading_allowed)
        self.magi.contracts[POOL2]["code"] = "v3"
        self.assertEqual(self.run_check().pools, {POOL2})

    def test_the_trade_pool_stops_trading_even_without_lp(self):
        self.magi.pools[POOL] = pool_state(lp=0)
        self.baseline()
        self.magi.contracts[POOL]["code"] = "v2"
        d = self.run_check()
        self.assertEqual((d.level, d.pools), (ms.EXIT_POOL, {POOL}))
        self.assertEqual(self.removals(d), [])

    def test_a_contract_that_is_not_a_pool_is_not_tracked(self):
        self.magi.pools[NOT_POOL] = {}
        self.magi.txs.append(deposit_tx("t2", 101, NOT_POOL))
        self.baseline()
        self.assertNotIn(NOT_POOL, self.store.registry)
        self.assertNotIn(f"contract:{NOT_POOL}:code", self.store.watch)

    def test_a_failed_scan_keeps_the_known_pools(self):
        self.baseline()
        self.magi.tx_error = "indexer down"
        self.magi.pending[ROUTER] = [{"code": "x", "activation_height": 5}]
        d = self.run_check()
        self.run_check()
        self.assertEqual(self.removals(d), sorted([POOL, POOL2]))
        self.assertEqual((self.store.scan["block"], self.store.scan["failing"]), (100, True))
        self.assertEqual(self.out.getvalue().count("ALERT: Magi pool discovery failed"), 1)

    def test_a_pool_with_no_earlier_reading_waits_one_cycle(self):
        # Deposit and router upgrade show up in the same cycle: the new pool has
        # no earlier price for the guard, so its removal waits one cycle.
        self.magi.txs = []
        self.baseline()
        self.magi.txs = [deposit_tx("t1", 100, POOL2)]
        self.magi.pending[ROUTER] = [{"code": "x", "activation_height": 5}]
        d = self.run_check()
        steps = ms.plan_exits(d, d.positions, d.previous_positions, d.balances, [], safety(),
                              ms.SHADOW)
        status = {s.target: s for s in steps}
        self.assertEqual((status[POOL].status, status[POOL2].status), (ms.SHADOW, ms.SKIPPED))
        self.assertIn("no earlier reading", status[POOL2].reason)
        d = self.run_check()
        self.assertEqual(self.removals(d), sorted([POOL, POOL2]))

    # --- review of PR #146: F1, F2, F3 and F7 -----------------------------------------
    def add_pool(self, pool_id, lp=9_000):
        self.magi.contracts[pool_id] = {"code": f"code-{pool_id}", "owner": "vsc.dao"}
        self.magi.pools[pool_id] = pool_state(a1="hive", lp=lp)

    def test_the_discovery_alert_prints_once_when_the_check_also_fails(self):
        # Magi is down: the transaction read and the balance read both fail, so
        # the check ends early each cycle. The failing flag is saved before the
        # balance read, so the alert does not repeat (money-safety.md section 4).
        self.baseline()
        self.magi.tx_error = "all nodes down"

        def down(account):
            raise MagiError("all nodes down")

        self.magi.account_balances = down
        for minutes in (10, 20, 30):
            with self.store.patched(), contextlib.redirect_stdout(self.out):
                d = ms.guarded_check(FakeDB(), self.magi, safety(), risk(),
                                     NOW + timedelta(minutes=minutes), no_fetch, self.risk_check)
            self.assertEqual(d.level, ms.PAUSE)
        self.assertEqual(self.out.getvalue().count("ALERT: Magi pool discovery failed"), 1)
        self.assertTrue(self.store.scan["failing"])
        self.assertEqual(self.store.scan["block"], 100)

    def test_a_deposit_pool_read_empty_once_is_tracked_next_cycle(self):
        # A node answers the new pool's state with nothing on the cycle that
        # finds the deposit. The pool stays a candidate and is tracked next cycle.
        self.magi.pools[POOL2] = {}
        self.assertEqual(self.run_check().level, ms.PAUSE)
        self.assertNotIn(POOL2, self.store.registry)
        self.assertEqual(self.store.scan["candidates"][POOL2], {"first_tx": "t1", "misses": 1})
        self.magi.pools[POOL2] = pool_state(a1="hive", lp=7_000)
        self.magi.pending[ROUTER] = [{"code": "x", "activation_height": 5}]
        self.run_check()
        self.assertEqual(self.store.registry[POOL2]["first_tx"], "t1")
        self.assertEqual(self.store.scan["candidates"], {})
        d = self.run_check()
        self.assertEqual(self.removals(d), sorted([POOL, POOL2]))

    def test_a_contract_that_never_reads_as_a_pool_is_dropped_after_three_reads(self):
        self.magi.pools[NOT_POOL] = {}
        self.magi.txs.append(deposit_tx("t2", 101, NOT_POOL))
        for _ in range(ms.CANDIDATE_READS):
            self.run_check()
        self.assertNotIn(NOT_POOL, self.store.scan["candidates"])
        self.assertEqual(self.store.scan["not_pools"], [NOT_POOL])
        reads = []
        self.magi.get_state = lambda cid, keys, encoding=None: reads.append(cid) or {}
        self.run_check(now=NOW + timedelta(hours=1))
        self.assertNotIn(NOT_POOL, reads)
        # Each full scan reads the contract again, up to three times (ruling of 2026-12-22).
        for minutes in range(5):
            self.run_check(now=NOW + timedelta(hours=25, minutes=minutes))
        self.assertEqual(reads.count(NOT_POOL), ms.CANDIDATE_READS)
        self.assertEqual(self.store.scan["not_pools"], [NOT_POOL])

    def test_a_dropped_pool_that_reads_again_is_tracked_after_the_next_full_scan(self):
        # A node answers the pool's state with nothing for three cycles.
        self.magi.pools[POOL2] = {}
        for _ in range(ms.CANDIDATE_READS):
            self.run_check()
        self.assertEqual(self.store.scan["not_pools"], [POOL2])
        self.magi.pools[POOL2] = pool_state(a1="hive", lp=7_000)
        self.run_check(now=NOW + timedelta(hours=1))
        self.assertNotIn(POOL2, self.store.registry)
        self.run_check(now=NOW + timedelta(hours=25))
        self.assertEqual(self.store.registry[POOL2]["first_tx"], "t1")
        self.assertEqual(self.store.scan["not_pools"], [])
        self.magi.pending[ROUTER] = [{"code": "x", "activation_height": 5}]
        self.assertEqual(self.removals(self.run_check(now=NOW + timedelta(hours=26))),
                         sorted([POOL, POOL2]))

    def test_a_router_deposit_with_no_pool_alerts_once(self):
        lost = {**deposit_tx("t2", 101, POOL2), "ledger_to": [f"contract:{ROUTER}"]}
        self.magi.txs.append(lost)
        self.baseline()
        self.run_check(now=NOW + timedelta(hours=25))   # the full rescan reads t2 again
        self.assertEqual(self.out.getvalue().count("ALERT: Magi deposit t2 names no pool"), 1)
        self.assertEqual(self.store.scan["unnamed"], ["t2"])

    def test_a_full_rescan_finds_a_deposit_below_the_cursor(self):
        # An incremental scan starts at the cursor (block 100). A deposit that
        # the index shows at block 60 only later is found by the daily full scan.
        pool3 = "vsc1Pool3"
        self.add_pool(pool3)
        self.baseline()
        self.magi.txs.append(deposit_tx("t3", 60, pool3))
        self.run_check(now=NOW + timedelta(hours=1))
        self.assertNotIn(pool3, self.store.registry)
        self.run_check(now=NOW + timedelta(hours=25))
        self.assertEqual(self.store.registry[pool3]["first_tx"], "t3")
        self.assertEqual(self.magi.scans[-2:], [100, 0])

    def test_a_deposit_the_account_did_not_sign_is_not_a_pool(self):
        # findTransaction(byAccount) also lists transactions other accounts
        # signed. A contract named only in such a transaction is never tracked.
        bait = "vsc1Bait"
        self.add_pool(bait)
        self.magi.txs.append(add_liquidity_tx("t9", 102, bait, signer="mallory"))
        self.magi.txs.append(deposit_tx("t8", 103, bait, signer="mallory"))
        self.baseline()
        self.assertNotIn(bait, self.store.registry)
        self.assertEqual(ms.deposit_pools(self.magi.txs, safety()), {POOL2: "t1"})

    def test_a_stored_pool_read_empty_keeps_its_row_and_exposure(self):
        # The node answers a stored pool's state with nothing in the cycle its
        # code changes. The row stays, the pool stays exposed, and the change
        # still sets exit_pool. The removal waits until the pool reads again.
        self.baseline()
        self.magi.pools[POOL2] = {}
        self.magi.contracts[POOL2]["code"] = "v2"
        d = self.run_check()
        self.assertEqual((d.level, d.pools), (ms.EXIT_POOL, {POOL2}))
        self.assertEqual(self.store.positions[POOL2]["lp"], 7_000)
        self.assertEqual(self.removals(d), [])
        self.assertEqual(self.out.getvalue().count(f"ALERT: Magi pool {POOL2} could not be read"), 1)
        self.magi.pools[POOL2] = pool_state(a1="hive", lp=7_000)
        d = self.run_check()
        self.assertEqual(self.removals(d), [POOL2])

    def test_one_unreadable_pool_does_not_stop_the_other_exits(self):
        # Ruling of 2026-12-21 (PR #146 review, Q1): skip the pool that cannot
        # be read, alert once, and exit the pools that read.
        self.baseline()
        self.magi.state_errors[POOL2] = "GraphQL error: resolver failed"
        self.magi.pending[ROUTER] = [{"code": "x", "activation_height": 5}]
        d = self.run_check()
        self.assertEqual(d.level, ms.EXIT_ALL_POOLS)
        self.assertFalse(d.trading_allowed)
        self.assertEqual(self.removals(d), [POOL])
        self.run_check()
        self.assertEqual(self.out.getvalue().count(f"ALERT: Magi pool {POOL2} could not be read"), 1)
        self.assertIn(f"pool {POOL2} still unreadable", self.out.getvalue())
        del self.magi.state_errors[POOL2]
        d = self.run_check()
        self.assertIn(f"pool {POOL2} reads again", self.out.getvalue())
        self.assertEqual(self.removals(d), sorted([POOL, POOL2]))

    def test_an_unreadable_pool_pauses_trading(self):
        self.baseline()
        self.magi.state_errors[POOL2] = "timeout"
        d = self.run_check()
        self.assertEqual(d.level, ms.PAUSE)
        self.assertFalse(d.trading_allowed)

    # --- second review of PR #146 (2026-12-22): F1 to F6 -------------------------------
    QUEUED = [{"code": "v2", "activation_height": 5}]

    def guarded(self, now=NOW):
        with self.store.patched(), contextlib.redirect_stdout(self.out):
            return ms.guarded_check(FakeDB(), self.magi, safety(), risk(), now, no_fetch,
                                    self.risk_check)

    @contextlib.contextmanager
    def balances_down(self):
        def down(account):
            raise MagiError("balance read failed")
        with patch.object(self.magi, "account_balances", down):
            yield

    def clear_hold(self):
        del self.store.watch[ms.HOLD_ITEM]

    # --- third review of PR #146: F1 and F3 -------------------------------------------
    def during_the_reads(self, command):
        """Run an operator command while the cycle reads Magi."""
        read = self.magi.account_balances

        def reads(account):
            command()
            return read(account)

        return patch.object(self.magi, "account_balances", reads)

    def test_disable_trading_during_the_reads_keeps_the_hold_manual(self):
        self.baseline()
        self.magi.contracts[CORE]["code"] = "v2"
        self.assertTrue(self.run_check().auto_resume)
        with self.during_the_reads(lambda: ms.disable_trading(None, NOW)):
            d = self.run_check(now=NOW + timedelta(hours=1))
        self.assertEqual((d.level, d.manual), (ms.STOP, True))
        self.assertTrue(self.store.load_hold(None)["manual"])
        # The upgrade hold's resume time passes, and trading still stays off.
        self.assertEqual(self.run_check(now=NOW + timedelta(days=5)).level, ms.STOP)

    def test_disable_trading_during_the_reads_stops_a_cycle_with_no_hold(self):
        self.baseline()
        with self.during_the_reads(lambda: ms.disable_trading(None, NOW)):
            d = self.run_check()
        self.assertFalse(d.trading_allowed)
        self.assertEqual((d.level, d.manual), (ms.STOP, True))

    def test_a_hold_cleared_during_the_reads_stays_cleared(self):
        self.baseline()
        self.magi.contracts[CORE]["code"] = "v2"
        self.assertEqual(self.run_check().level, ms.STOP)
        with self.during_the_reads(self.clear_hold):
            d = self.run_check()
        self.assertTrue(d.trading_allowed)
        self.assertNotIn(ms.HOLD_ITEM, self.store.watch)

    def test_a_baseline_accepted_during_the_reads_stays_accepted(self):
        # F2 of the fourth PR #146 review. The operator accepts an owner change
        # and clears its manual hold while a cycle reads Magi.
        self.baseline()
        self.magi.contracts[CORE]["owner"] = "new.owner"
        self.assertTrue(self.run_check().manual)

        def accept_and_clear():
            for row in self.store.watch.values():
                row["accepted"] = row["seen"]
            self.clear_hold()

        with self.during_the_reads(accept_and_clear):
            d = self.run_check()
        self.assertTrue(d.trading_allowed)
        self.assertNotIn(ms.HOLD_ITEM, self.store.watch)

    def test_a_failing_full_scan_still_finds_new_deposits(self):
        # Only the read of the whole history fails. The read from the cursor
        # finds the new pool, and the full scan stays due until it works.
        pool3 = "vsc1Pool3"
        self.add_pool(pool3)
        self.baseline()
        full_at = self.store.scan["full_at"]
        self.magi.txs.append(deposit_tx("t3", 120, pool3))
        self.magi.full_scan_error = "read timed out"
        self.magi.scans.clear()
        for hours in (25, 26):
            self.run_check(now=NOW + timedelta(hours=hours))
        self.assertEqual(self.store.registry[pool3]["first_tx"], "t3")
        self.assertEqual(self.magi.scans, [0, 100, 0, 120])
        self.assertEqual(self.store.scan["full_at"], full_at)
        self.assertFalse(self.store.scan["failing"])
        self.assertEqual(self.out.getvalue().count("ALERT:"), 1)
        self.assertIn("ALERT: Magi full pool scan failed", self.out.getvalue())
        self.magi.full_scan_error = None
        self.run_check(now=NOW + timedelta(hours=27))
        self.assertIn("full pool scan recovered", self.out.getvalue())
        self.assertEqual(self.store.scan["full_at"],
                         (NOW + timedelta(hours=27)).isoformat(timespec="seconds"))
        self.assertNotIn("full_failing", self.store.scan)

    def test_a_full_scan_and_a_cursor_read_that_both_fail_alert_once(self):
        self.baseline()
        self.magi.tx_error = "indexer down"
        for hours in (25, 26):
            self.run_check(now=NOW + timedelta(hours=hours))
        self.assertEqual(self.out.getvalue().count("ALERT:"), 1)
        self.assertIn("ALERT: Magi pool discovery failed", self.out.getvalue())
        self.assertEqual(self.store.scan["block"], 100)

    def test_a_new_deposit_pool_with_a_queued_update_is_exited(self):
        self.magi.txs = []
        self.baseline()
        self.magi.txs = [deposit_tx("t1", 100, POOL2)]
        self.magi.pending[POOL2] = self.QUEUED
        d = self.run_check()
        self.assertEqual((d.level, d.pools), (ms.EXIT_POOL, {POOL2}))
        self.assertTrue(d.auto_resume)
        # The finding does not repeat while LP stays: a cleared hold stays cleared.
        self.clear_hold()
        self.assertTrue(self.run_check().trading_allowed)

    def test_an_update_queued_at_lp_zero_raises_when_lp_appears(self):
        self.magi.pools[POOL2] = pool_state(a1="hive", lp=0)
        self.baseline()
        self.magi.pending[POOL2] = self.QUEUED
        self.assertTrue(self.run_check().trading_allowed)
        self.magi.pools[POOL2] = pool_state(a1="hive", lp=500)
        d = self.run_check()
        self.assertEqual((d.level, d.pools), (ms.EXIT_POOL, {POOL2}))
        self.clear_hold()
        self.assertTrue(self.run_check().trading_allowed)

    def test_a_queued_update_is_found_when_the_contract_read_failed_as_lp_appeared(self):
        # The LP is saved in the cycle where the contract read fails. The next
        # cycle must still treat the pool as new.
        self.magi.pools[POOL2] = pool_state(a1="hive", lp=0)
        self.baseline()
        self.magi.pending[POOL2] = self.QUEUED
        self.assertTrue(self.run_check().trading_allowed)
        self.magi.pools[POOL2] = pool_state(a1="hive", lp=500)
        self.magi.contract_errors[POOL2] = "timeout"
        self.assertEqual(self.run_check().level, ms.PAUSE)
        self.assertEqual(self.store.positions[POOL2]["lp"], 500)
        self.magi.contract_errors = {}
        # A cycle that reads the contract but fails later loses nothing.
        with self.balances_down():
            self.assertEqual(self.guarded().level, ms.PAUSE)
        d = self.run_check()
        self.assertEqual((d.level, d.pools), (ms.EXIT_POOL, {POOL2}))
        self.assertEqual(self.store.scan["unread_contracts"], {})

    def test_one_failed_contract_read_does_not_stop_the_exits(self):
        self.baseline()
        self.magi.pending[ROUTER] = self.QUEUED
        self.magi.contract_errors[POOL2] = "resolver failed"
        for _ in range(2):
            d = self.run_check()
            self.assertEqual(d.level, ms.EXIT_ALL_POOLS)
            self.assertFalse(d.trading_allowed)
            self.assertEqual(self.removals(d), sorted([POOL, POOL2]))
        self.assertEqual(self.out.getvalue().count(f"ALERT: Magi contract {POOL2} (pool)"), 1)
        self.magi.contract_errors = {}
        self.run_check()
        self.assertIn(f"contract {POOL2} reads again", self.out.getvalue())

    def test_a_failed_pool_contract_read_pauses_and_keeps_the_baseline(self):
        self.baseline()
        self.magi.contracts[POOL2]["code"] = "v2"
        self.magi.contract_errors[POOL2] = "timeout"
        d = self.run_check()
        self.assertEqual((d.level, d.trading_allowed), (ms.PAUSE, False))
        self.assertEqual(self.store.watch[f"contract:{POOL2}:code"]["accepted"], f"code-{POOL2}")
        self.magi.contract_errors = {}
        self.assertEqual(self.run_check().pools, {POOL2})

    def test_the_contract_alert_prints_once_when_the_check_also_fails(self):
        self.baseline()
        self.magi.contract_errors[POOL2] = "timeout"
        with self.balances_down():
            for _ in range(3):
                self.assertEqual(self.guarded().level, ms.PAUSE)
        self.assertEqual(self.out.getvalue().count(f"ALERT: Magi contract {POOL2}"), 1)

    def test_a_candidate_is_kept_when_a_later_read_fails(self):
        # Cycle 1 reads the pool empty and moves the cursor past the deposit.
        # Cycle 2 reads it as a pool, but the balance read fails, so its
        # position is not saved. Cycle 3 must track it without a full scan.
        self.magi.txs.append(deposit_tx("t2", 200, POOL))
        self.magi.pools[POOL2] = {}
        self.run_check()
        self.magi.pools[POOL2] = pool_state(a1="hive", lp=7_000)
        with self.balances_down():
            self.assertEqual(self.guarded().level, ms.PAUSE)
        self.assertIn(POOL2, self.store.scan["candidates"])
        self.assertNotIn(POOL2, self.store.registry)
        self.run_check(now=NOW + timedelta(hours=1))
        self.assertEqual(self.store.registry[POOL2]["first_tx"], "t1")
        self.assertEqual(self.store.scan["candidates"], {})
        self.assertEqual(self.magi.scans, [0, 200, 200])

    def test_lp_that_vanishes_as_the_code_changes_is_a_finding(self):
        self.baseline()
        self.magi.pools[POOL2] = pool_state(a1="hive", lp=0)
        self.magi.contracts[POOL2]["code"] = "v2"
        d = self.run_check()
        self.assertEqual((d.level, d.pools), (ms.EXIT_POOL, {POOL2}))
        self.assertIn("ALERT: Magi safety level exit_pool", ms.level_alert(d))
        self.assertEqual(self.removals(d), [])

    def test_vanished_lp_is_a_finding_after_a_failed_contract_read(self):
        # The LP reads 0 and is saved while the contract read fails. The code
        # change shows one cycle later and must still raise the level.
        self.baseline()
        self.magi.pools[POOL2] = pool_state(a1="hive", lp=0)
        self.magi.contracts[POOL2]["code"] = "v2"
        self.magi.contract_errors[POOL2] = "timeout"
        self.assertEqual(self.run_check().level, ms.PAUSE)
        self.assertEqual(self.store.positions[POOL2]["lp"], 0)
        self.magi.contract_errors = {}
        d = self.run_check()
        self.assertEqual((d.level, d.pools), (ms.EXIT_POOL, {POOL2}))

    def test_a_missing_contract_record_is_a_failed_read(self):
        # Magi answers an id it does not hold with no row and no error. That is
        # a failed read: pause, alert once, keep the baseline, read again
        # (ruling of 2026-12-22). It is never a contract change.
        self.baseline()
        for cid in (ROUTER, CORE, ms.TOKEN_ID):
            with self.subTest(cid=cid):
                record = self.magi.contracts.pop(cid)
                for _ in range(2):
                    d = self.guarded()
                    self.assertEqual((d.level, d.positions), (ms.PAUSE, {}))
                self.assertNotIn(ms.HOLD_ITEM, self.store.watch)
                self.assertEqual(self.store.watch[f"contract:{cid}:code"]["accepted"],
                                 f"code-{cid}")
                self.assertEqual(self.out.getvalue().count(f"ALERT: Magi contract {cid}"), 1)
                self.magi.contracts[cid] = record
                self.assertTrue(self.guarded().trading_allowed)
                self.assertIn(f"contract {cid} reads again", self.out.getvalue())

    def test_a_missing_pool_record_pauses_without_an_exit(self):
        self.baseline()
        del self.magi.contracts[POOL2]
        d = self.run_check()
        self.assertEqual((d.level, d.pools), (ms.PAUSE, set()))
        self.assertNotIn(ms.HOLD_ITEM, self.store.watch)


# --- exits --------------------------------------------------------------------------------
class WalletContractTests(unittest.TestCase):
    """A queued update of a contract that holds bridged funds is reviewed for
    the safety of the funds (ruling of 2026-12-24)."""

    ITEM = f"contract:{BTC_WALLET}:pending"

    def setUp(self):
        self.store = Store()
        self.magi = FakeMagi()
        self.magi.contracts[BTC_WALLET] = {
            "id": BTC_WALLET, "name": "btc_mapping", "code": "btc-v1", "owner": "hive:vsc.dao",
            "description": "utxo-mapping main d930795 (PR #48 interface fee), Bitcoin mainnet"}
        self.risk_check = Mock(return_value=GOOD)
        self.compare = {"status": "ahead", "files": [gofile("btc-mapping-contract/contract/main.go")]}
        self.urls = []

    def get(self, url):
        self.urls.append(url)
        if isinstance(self.compare, Exception):
            raise self.compare
        return json.dumps(self.compare)

    def run_check(self, now=NOW, risk_settings=None):
        with self.store.patched():
            return ms.check(FakeDB(), self.magi, safety(), risk_settings or risk(), now, self.get,
                            self.risk_check)

    def baseline(self):
        self.assertEqual(self.run_check(NOW - timedelta(minutes=30)).level, ms.PAUSE)
        self.assertTrue(self.run_check(NOW - timedelta(minutes=15)).trading_allowed)

    def queue(self, code="btc-v2", owner="hive:vsc.dao", at=NOW + timedelta(hours=48), **fields):
        self.magi.pending[BTC_WALLET] = [{
            "code": code, "owner": owner, "activation_height": 57_600, "activation_ts": iso(at),
            "description": "utxo-mapping main 9124d4c (next), Bitcoin mainnet", **fields}]

    def land(self):
        (update,) = self.magi.pending.pop(BTC_WALLET)
        self.magi.contracts[BTC_WALLET].update(
            {k: update[k] for k in ("code", "owner", "description")})

    def test_the_source_commit_comes_from_the_description(self):
        for text, commit in (
                ("utxo-mapping main d930795 (PR #48 interface fee), Bitcoin mainnet", "d930795"),
                ("utxo-mapping release/0.20 fb02ea46aa", "fb02ea46aa"),
                ("BTC mainnet mapping contract", None), (None, None),
                ("old-utxo-mapping main d930795", None), ("account-mapping main 9db0422", None)):
            with self.subTest(text=text):
                self.assertEqual(ms.source_commit(text, "vsc-eco/utxo-mapping"), commit)
        self.assertIsNone(ms.source_commit("utxo-mapping main d930795", ""))

    def test_a_safe_update_is_an_ordinary_contract_upgrade(self):
        self.baseline()
        self.queue()
        d = self.run_check()
        self.assertEqual((d.level, d.auto_resume, d.exit_by), (ms.STOP, True, ""))
        self.assertEqual(d.resume_at, iso(NOW + timedelta(hours=72)))
        self.assertIn("/vsc-eco/utxo-mapping/compare/d930795...9124d4c", self.urls[0])
        prompt = self.risk_check.call_args.args[0]
        self.assertIn("wallet contract btc_mapping", prompt)
        self.assertIn("+changed", prompt)
        # The next cycles do not review it again.
        self.run_check(NOW + timedelta(hours=1))
        self.assertEqual(self.risk_check.call_count, 1)
        # It lands: no review, and trading resumes 24 hours later.
        self.land()
        d = self.run_check(NOW + timedelta(hours=48))
        self.assertEqual((d.level, d.auto_resume), (ms.STOP, True))
        self.assertTrue(self.run_check(NOW + timedelta(hours=72)).trading_allowed)
        self.assertEqual(self.risk_check.call_count, 1)

    def test_a_verdict_that_is_not_clearly_safe_is_a_full_exit(self):
        for verdict, confidence, level in (
                ("increased", "low", ms.FULL_EXIT), ("increased", "high", ms.FULL_EXIT),
                ("unclear", "high", ms.FULL_EXIT), ("unchanged", "low", ms.FULL_EXIT),
                ("unchanged", "medium", ms.STOP), ("decreased", "high", ms.STOP)):
            with self.subTest(verdict=verdict, confidence=confidence):
                self.setUp()
                self.baseline()
                self.queue()
                self.risk_check.return_value = {**GOOD, "verdict": verdict, "confidence": confidence}
                d = self.run_check()
                self.assertEqual((d.level, d.manual), (level, level == ms.FULL_EXIT))
                if level == ms.FULL_EXIT:
                    self.assertTrue(d.paid_exit)
                    # 48 hours from the last check before the update was seen.
                    self.assertEqual(d.exit_by, iso(NOW + timedelta(hours=47, minutes=45)))

    def test_an_update_that_nobody_can_assess_is_a_full_exit(self):
        def no_commit():
            self.queue(description="BTC mainnet mapping contract")

        def set_compare(value):
            def change():
                self.compare = value
            return change

        def fail_check():
            self.risk_check.side_effect = ms.RiskCheckError("API down")

        cases = {
            "name no": no_commit,
            "diff unreadable": set_compare(OSError("403")),
            "does not follow": set_compare({"status": "behind", "files": []}),
            "no source change": set_compare({"status": "ahead", "files": [gofile("docs/a.md")]}),
            "too large": set_compare({"status": "ahead", "files": [{"filename": "a.go"}]}),
            "API down": fail_check,
        }
        for text, change in cases.items():
            with self.subTest(case=text):
                self.setUp()
                self.baseline()
                self.queue()
                change()
                d = self.run_check()
                self.assertEqual((d.level, d.manual), (ms.FULL_EXIT, True))
                self.assertIn(text, d.reasons[-1])
        self.setUp()
        self.baseline()
        self.queue()
        d = self.run_check(risk_settings=risk(enabled=False))
        self.assertEqual(d.level, ms.FULL_EXIT)
        self.assertIn("the risk check is off", d.reasons[-1])

    def test_an_owner_change_is_a_full_exit_even_with_the_same_code(self):
        self.baseline()
        self.queue(code="btc-v1", owner="hive:magi.dao")
        d = self.run_check()
        self.assertEqual((d.level, d.manual), (ms.FULL_EXIT, True))
        self.assertIn("changes the owner", d.reasons[-1])
        self.risk_check.assert_not_called()

    def test_the_hold_keeps_the_first_window(self):
        self.baseline()
        self.queue(owner="hive:other")
        first = self.run_check().exit_by
        self.assertEqual(self.run_check(NOW + timedelta(hours=5)).exit_by, first)
        # A consensus change can only move the end earlier.
        self.magi.nodes = {url: node(line="v2") for url in NODES}
        self.assertEqual(self.run_check(NOW + timedelta(hours=6)).exit_by,
                         iso(NOW + timedelta(hours=6)))

    def test_an_accepted_update_does_not_trip_again_when_it_lands(self):
        self.baseline()
        self.queue(owner="hive:magi.dao")
        self.assertEqual(self.run_check().level, ms.FULL_EXIT)
        for row in self.store.watch.values():       # --accept-baseline --clear-stop
            row["accepted"] = row["seen"]
        del self.store.watch[ms.HOLD_ITEM]
        self.assertTrue(self.run_check(NOW + timedelta(hours=1)).trading_allowed)
        self.land()
        d = self.run_check(NOW + timedelta(hours=48))
        self.assertEqual((d.level, d.auto_resume), (ms.STOP, True))

    def test_code_or_owner_that_no_update_announced_has_no_time_left(self):
        for part in ("code", "owner"):
            with self.subTest(part=part):
                self.setUp()
                self.baseline()
                self.magi.contracts[BTC_WALLET][part] = "surprise"
                d = self.run_check()
                self.assertEqual((d.level, d.exit_by), (ms.FULL_EXIT, iso(NOW)))
                self.assertTrue(ms.window_closing(d, NOW))

    def test_the_deploy_of_the_wallet_watch_records_a_baseline_and_trips_nothing(self):
        self.baseline()
        for item in [i for i in self.store.watch if any(w in i for w in ms.DEFAULT_WALLET_CONTRACTS)]:
            del self.store.watch[item]
        for hours in range(3):
            self.assertTrue(self.run_check(NOW + timedelta(hours=hours)).trading_allowed)
        self.assertEqual(self.store.watch[self.ITEM]["accepted"], "[]")

    def test_an_update_queued_before_the_watch_began_is_reviewed(self):
        self.baseline()
        for item in [i for i in self.store.watch if BTC_WALLET in i]:   # a deploy adds the watch
            del self.store.watch[item]
        self.queue(at=NOW + timedelta(hours=3))
        self.risk_check.return_value = {**GOOD, "verdict": "increased"}
        d = self.run_check()
        self.assertEqual((d.level, d.exit_by), (ms.FULL_EXIT, iso(NOW + timedelta(hours=3))))

    def test_a_wallet_contract_that_cannot_be_read_pauses_and_the_exits_go_on(self):
        self.baseline()
        self.magi.contract_errors[BTC_WALLET] = "timed out"
        self.magi.contracts[POOL]["code"] = "v2"
        d = self.run_check()
        self.assertEqual((d.level, d.pools), (ms.EXIT_POOL, {POOL}))
        self.assertIn(BTC_WALLET, self.store.scan["unread_contracts"])
        self.assertEqual(self.store.watch[f"contract:{BTC_WALLET}:code"]["accepted"], "btc-v1")

    def test_a_pool_or_router_change_never_sends_hbd_home(self):
        # Ruling of 2026-12-24: leaving Magi does not make those funds safer.
        self.baseline()
        self.magi.contracts[POOL]["code"] = "v2"
        self.magi.contracts[ROUTER]["code"] = "v2"
        for hours in (0, 23, 200):
            d = self.run_check(NOW + timedelta(hours=hours))
            self.assertLess(d.level, ms.FULL_EXIT)

    def test_a_consensus_window_starts_at_the_last_check(self):
        self.baseline()
        self.magi.nodes = {url: node(line="v2") for url in NODES}
        d = self.run_check()
        self.assertEqual((d.level, d.exit_by), (ms.FULL_EXIT, iso(NOW + timedelta(minutes=45))))
        self.assertEqual(d.check_gap, timedelta(minutes=15))
        self.assertIn(f"time window ends {d.exit_by} UTC", ms.level_alert(d))


def position(lp=10**5, r0=2_000_000, r1=10**10):
    return {"pool_id": POOL, "asset0": "hbd", "asset1": "lassecash", "reserve0": r0,
            "reserve1": r1, "total_lp": 10**6, "lp": lp}


def iso(when):
    return when.isoformat(timespec="seconds")


def decision(level, pools=(POOL,), paid=False):
    d = ms.Decision(level=level, pools=set(pools), paid_exit=paid)
    return d


class PlanTests(unittest.TestCase):
    def plan(self, d, positions=None, previous=None, balances=None, bridged=(), refused=None,
             closing=False, unread_lp=(), **settings):
        return ms.plan_exits(d, {POOL: position()} if positions is None else positions,
                             {POOL: position()} if previous is None else previous,
                             balances or {"hbd": 0, "hive": 0}, list(bridged),
                             safety(**settings), ms.SHADOW, refused, closing=closing,
                             unread_lp=unread_lp)

    def test_stop_plans_nothing(self):
        self.assertEqual(self.plan(decision(ms.STOP)), [])

    def test_exit_pool_removes_all_lp(self):
        steps = self.plan(decision(ms.EXIT_POOL))
        self.assertEqual([(s.kind, s.target, s.amount, s.status) for s in steps],
                         [(ms.STEP_REMOVE, POOL, "100000", ms.SHADOW)])
        self.assertEqual(json.loads(steps[0].body["payload"]),
                         {"lp_amount": "100000", "recipient": f"hive:{ACCOUNT}"})
        self.assertEqual((steps[0].op_id, steps[0].body["action"], steps[0].body["net_id"]),
                         ("vsc.call", "remove_liquidity", "vsc-mainnet"))

    def test_price_move_guard_skips_for_one_cycle(self):
        moved = position(r1=10**10 * 106 // 100)
        steps = self.plan(decision(ms.EXIT_POOL), positions={POOL: moved},
                          previous={POOL: position()})
        self.assertEqual(steps[0].status, ms.SKIPPED)
        steps = self.plan(decision(ms.EXIT_POOL), positions={POOL: moved},
                          previous={POOL: position(r1=10**10 * 104 // 100)})
        self.assertEqual(steps[0].status, ms.SHADOW)

    def test_full_exit_waits_for_pools_before_withdrawing(self):
        steps = self.plan(decision(ms.FULL_EXIT, paid=True), balances={"hbd": 9_000, "hive": 1})
        self.assertEqual([(s.kind, s.target, s.status) for s in steps],
                         [(ms.STEP_REMOVE, POOL, ms.SHADOW), (ms.STEP_WITHDRAW, "hbd", ms.SKIPPED)])
        self.assertIn(f"waits for the LP of pool {POOL}; the HIVE withdrawal", steps[1].reason)
        self.assertIsNone(steps[1].body)

    def test_full_exit_with_a_skipped_removal_sends_hive_home_and_keeps_hbd(self):
        balances = {"hbd": 9_000, "hive": 2_500}
        refused = self.plan(decision(ms.FULL_EXIT), balances=balances,
                            refused={POOL: "dry run refused: paused"})
        moved = self.plan(decision(ms.FULL_EXIT), balances=balances,
                          positions={POOL: position(r1=10**10 * 106 // 100)},
                          previous={POOL: position()})
        for steps in (refused, moved):
            self.assertEqual([(s.kind, s.target, s.status) for s in steps],
                             [(ms.STEP_REMOVE, POOL, ms.SKIPPED), (ms.STEP_WITHDRAW, "hive", ms.SHADOW),
                              (ms.STEP_WITHDRAW, "hbd", ms.SKIPPED)])
        self.assertEqual(refused[0].reason, "dry run refused: paused")

    def test_hbd_goes_home_alone_after_every_other_step(self):
        steps = self.plan(decision(ms.FULL_EXIT), positions={POOL: position(lp=0)},
                          balances={"hbd": 9_000, "hive": 0})
        self.assertEqual([(s.target, s.amount, s.status) for s in steps],
                         [("hbd", "8.000", ms.SHADOW)])
        self.assertEqual(steps[0].op_id, "vsc.withdraw")
        self.assertEqual(steps[0].body, {"net_id": "vsc-mainnet", "from": f"hive:{ACCOUNT}",
                                         "to": f"hive:{ACCOUNT}", "amount": "8.000",
                                         "asset": "hbd", "memo": ""})

    def test_everything_goes_in_order_when_the_window_closes(self):
        steps = self.plan(decision(ms.FULL_EXIT), balances={"hbd": 9_000, "hive": 2_500},
                          closing=True, unread_lp=["vsc1Down"])
        self.assertEqual([(s.kind, s.target, s.amount, s.status) for s in steps],
                         [(ms.STEP_REMOVE, POOL, "100000", ms.SHADOW),
                          (ms.STEP_WITHDRAW, "hive", "2.500", ms.SHADOW),
                          (ms.STEP_WITHDRAW, "hbd", "8.000", ms.SHADOW)])

    def test_a_closing_window_never_sends_hbd_below_full_exit(self):
        for level in (ms.EXIT_POOL, ms.EXIT_ALL_POOLS):
            steps = self.plan(decision(level), balances={"hbd": 9_000, "hive": 1}, closing=True)
            self.assertEqual([s.kind for s in steps], [ms.STEP_REMOVE])

    def test_hbd_waits_for_an_unreadable_pool_that_held_lp(self):
        steps = self.plan(decision(ms.FULL_EXIT), positions={}, balances={"hbd": 9_000, "hive": 0},
                          unread_lp=["vsc1Down"])
        self.assertEqual([(s.target, s.status) for s in steps], [("hbd", ms.SKIPPED)])
        self.assertIn("vsc1Down, which could not be read", steps[0].reason)

    def test_hbd_waits_only_for_a_bridged_balance_over_the_bar(self):
        for row, status in ((("btc", 5, 150_000, "bc1", 1_000), ms.SKIPPED),
                            (("btc", 5, 50_000, "bc1", None), ms.SHADOW),
                            (("btc", 5, None, "bc1", None), ms.SHADOW)):
            with self.subTest(row=row):
                steps = self.plan(decision(ms.FULL_EXIT, paid=True), bridged=[row],
                                  positions={POOL: position(lp=0)},
                                  balances={"hbd": 9_000, "hive": 0})
                self.assertEqual((steps[-1].target, steps[-1].status), ("hbd", status))
        self.assertIn("manual withdrawal of BTC",
                      self.plan(decision(ms.FULL_EXIT, paid=True), positions={POOL: position(lp=0)},
                                bridged=[("btc", 5, 150_000, "bc1", 1_000)],
                                balances={"hbd": 9_000, "hive": 0})[-1].reason)

    def test_bridged_assets(self):
        empty = {POOL: position(lp=0)}
        rows = [("btc", 5, 50_000, "bc1", None),        # 50 HBD: stays
                ("eth", 5, 200_000, "0xabc", 20_000),   # fee 10%: stays
                ("usdc", 5, 200_000, "", None),         # no address: stays
                ]
        steps = self.plan(decision(ms.FULL_EXIT, paid=True), positions=empty, bridged=rows)
        self.assertTrue(all(s.status == ms.SKIPPED for s in steps))
        self.assertIn("stays on Magi", steps[0].reason)
        self.assertIn("over 5", steps[1].reason)
        self.assertIn("no withdrawal address", steps[2].reason)

    def test_bridged_asset_above_the_bar_alerts_and_is_never_built(self):
        steps = self.plan(decision(ms.FULL_EXIT, paid=True), positions={POOL: position(lp=0)},
                          bridged=[("btc", 5, 150_000, "bc1", 1_000)])
        self.assertEqual(steps[0].status, ms.SKIPPED)
        self.assertTrue(steps[0].reason.startswith("ALERT"))
        self.assertIsNone(steps[0].body)
        with self.assertRaises(ms.NotVerified):
            ms.bridge_out_body("btc", 5, "bc1")
        with self.assertRaises(ms.NotVerified):
            ms.withdraw_body(ACCOUNT, "btc", 5)

    def test_bridged_assets_stay_without_a_paid_exit(self):
        steps = self.plan(decision(ms.FULL_EXIT, paid=False), positions={POOL: position(lp=0)},
                          bridged=[("btc", 5, 10**9, "bc1", None)])
        self.assertIn("paid exit not allowed", steps[0].reason)

    def test_value_from_an_hbd_pool(self):
        pool = {"pool_id": "p", "asset0": "btc", "asset1": "hbd", "reserve0": 10**8,
                "reserve1": 100_000_000}
        self.assertEqual(ms.value_in_hbd_milli(10**6, pool, "btc"), 1_000_000)
        with self.assertRaises(ValueError):
            ms.value_in_hbd_milli(1, {**pool, "asset1": "hive"}, "btc")

    def test_lassecash_is_never_a_bridged_asset(self):
        cfg = {"magi_safety": {"bridged_assets": {"btc": {"token_id": "t", "address": "a"}}}}
        self.assertEqual([b[0] for b in ms.SafetySettings.from_config(cfg).bridged], ["btc"])
        self.assertNotIn("lassecash", ms.BRIDGED_ASSETS)


class RunExitTests(unittest.TestCase):
    def setUp(self):
        self.store = Store()
        self.magi = FakeMagi()
        self.sent = []
        self.fail_with = None
        self.window = iso(NOW + timedelta(hours=48))

    def broadcast(self, op_id, body):
        if self.fail_with:
            raise RuntimeError(self.fail_with)
        self.sent.append((op_id, body))
        return {"trx_id": f"t{len(self.sent)}"}

    def run_exits(self, d, act=False, now=NOW, balances=None):
        d.exit_by = d.exit_by or self.window
        d.positions = {POOL: position()}
        d.previous_positions = {POOL: position()}
        d.balances = balances or {"hbd": 0, "hive": 0}
        with self.store.patched():
            return ms.run_exits(FakeDB(), self.magi, safety(act=act), d, self.broadcast, now)

    def settle(self, now, find=None, expired=None):
        out = io.StringIO()
        with self.store.patched(), contextlib.redirect_stdout(out):
            ms.settle_exits(FakeDB(), self.magi, now, find=find, expired=expired)
        return out.getvalue()

    def test_act_off_logs_shadow_and_signs_nothing(self):
        self.run_exits(decision(ms.EXIT_POOL))
        self.assertEqual([r["status"] for r in self.store.exits.values()], [ms.SHADOW])
        self.assertEqual(self.sent, [])
        self.run_exits(decision(ms.EXIT_POOL))
        self.assertEqual(len(self.store.exits), 1)  # not repeated within 6 hours

    def test_act_on_dry_runs_then_signs(self):
        self.run_exits(decision(ms.EXIT_POOL), act=True)
        self.assertEqual(self.magi.dry_runs[0][0]["action"], "remove_liquidity")
        self.assertEqual(self.sent[0][0], "vsc.call")
        row = self.store.exits[1]
        self.assertEqual((row["status"], row["trx_id"]), (ms.BROADCAST, "t1"))
        self.run_exits(decision(ms.EXIT_POOL), act=True)
        self.assertEqual(len(self.sent), 1)  # no second send while the first is unsettled

    def test_a_seven_pool_exit_stays_under_the_block_limit(self):
        # Hive rejects the 6th custom_json of one account in a 3-second block.
        # The client from make_hive sends one per second, so all seven go out.
        clock = [1000.0]
        blocks = []

        class Chain:
            def finalizeOp(self, ops, account, permission):
                block = int(clock[0] // 3)
                if blocks.count(block) >= 5:
                    raise RuntimeError("HIVE_CUSTOM_OP_BLOCK_LIMIT")
                blocks.append(block)
                return {"trx_id": f"t{len(blocks)}"}

        hive = pacing.pace_broadcasts(Chain())
        pools = {f"vsc1Pool{n}": {**position(), "pool_id": f"vsc1Pool{n}"} for n in range(7)}
        d = decision(ms.EXIT_ALL_POOLS)
        d.positions, d.previous_positions, d.balances = pools, dict(pools), {}
        for state in (pacing._last_broadcast_started, pacing._hold_off_until):
            stack = patch.dict(state, clear=True)
            stack.start()
            self.addCleanup(stack.stop)
        with self.store.patched(), \
                patch.object(pacing.time, "monotonic", lambda: clock[0]), \
                patch.object(pacing.time, "sleep",
                             lambda s: clock.__setitem__(0, clock[0] + s)):
            ms.run_exits(FakeDB(), self.magi, safety(act=True), d,
                         lambda op_id, body: hive.finalizeOp([body], ACCOUNT, "active"), NOW)
        self.assertEqual([r["status"] for r in self.store.exits.values()], [ms.BROADCAST] * 7)
        self.assertEqual(clock[0], 1006.0)

    def exit_pools(self, count=3, level=ms.EXIT_ALL_POOLS, balances=None, now=NOW, act=True):
        """Run one exit cycle over `count` pools; the window ends at self.window. Returns stdout."""
        pools = {f"vsc1Pool{n}": {**position(), "pool_id": f"vsc1Pool{n}"} for n in range(count)}
        d = decision(level)
        d.exit_by = self.window
        d.positions, d.previous_positions, d.balances = pools, dict(pools), balances or {}
        out = io.StringIO()
        with self.store.patched(), contextlib.redirect_stdout(out):
            ms.run_exits(FakeDB(), self.magi, safety(act=act), d, self.broadcast, now)
        return out.getvalue()

    def test_a_removal_reserves_the_rc_its_dry_run_needs(self):
        for gas, rc_limit in ((1, ms.REMOVE_RC_FLOOR), (200_000_000, 6_000), (500_000_000, 15_000),
                              (0, ms.REMOVE_RC_LIMIT)):
            with self.subTest(gas=gas):
                self.setUp()
                self.magi.gas = gas
                self.run_exits(decision(ms.EXIT_POOL), act=True)
                self.assertEqual(self.sent[0][1]["rc_limit"], rc_limit)

    def test_removals_that_the_rc_does_not_cover_wait_and_alert_every_cycle(self):
        self.magi.gas = 200_000_000     # rc_limit 6,000 each
        self.magi.rc = 14_000
        out = self.exit_pools()
        self.assertEqual([r["status"] for r in self.store.exits.values()],
                         [ms.BROADCAST, ms.BROADCAST, ms.SKIPPED])
        self.assertIn("RC short: 2000 of 14000 RC left, need 6000", self.store.exits[3]["reason"])
        self.assertEqual(out.count("ALERT: Magi exit RC short"), 1)
        self.assertIn("vsc1Pool2", out)
        self.assertIn("add at least 4.000 HBD on Magi", out)     # 18,000 RC needed, 14,000 there
        # Still short: the line repeats every cycle. The removals already sent take no RC again.
        self.magi.rc = 2_000
        for hours in (1, 2, 3):
            out = self.exit_pools(now=NOW + timedelta(hours=hours))
            self.assertEqual(out.count("ALERT: Magi exit RC short for 1 pool removal(s)"), 1)
            self.assertIn("vsc1Pool2: RC short: 2000 of 2000 RC left, need 6000", out)
        # The operator adds HBD: the last removal goes out, and the alert stops.
        self.magi.rc = 6_000
        self.assertNotIn("RC short", self.exit_pools(now=NOW + timedelta(hours=4)))
        self.assertEqual(len(self.sent), 3)
        self.assertEqual(list(self.store.exits.values())[-1]["status"], ms.BROADCAST)

    def test_a_larger_rc_need_does_not_block_a_smaller_one(self):
        gas = {"vsc1Pool0": 500_000_000, "vsc1Pool1": 100_000_000}
        self.magi.simulate_calls = lambda caller, calls: [
            {"success": True, "err_msg": "", "gas_used": gas[calls[0]["contract_id"]], "ret": "ok"}]
        self.magi.rc = 5_000
        self.exit_pools(count=2)
        self.assertEqual([r["status"] for r in self.store.exits.values()],
                         [ms.SKIPPED, ms.BROADCAST])

    def test_unknown_rc_never_holds_an_exit_back(self):
        for rc in (None, MagiError("read timed out")):
            with self.subTest(rc=rc):
                self.setUp()
                self.magi.rc = rc
                self.assertNotIn("ALERT", self.exit_pools())
                self.assertEqual(len(self.sent), 3)

    def assets_sent(self):
        return [body.get("asset") or body["action"] for _, body in self.sent]

    def test_removals_short_of_rc_keep_hbd_on_magi_until_the_window_closes(self):
        self.magi.rc = 0
        balances = {"hbd": 9_000, "hive": 2_500}
        self.exit_pools(level=ms.FULL_EXIT, balances=balances)
        self.assertEqual(self.assets_sent(), ["hive"])
        self.exit_pools(level=ms.FULL_EXIT, balances={"hbd": 9_000}, now=NOW + timedelta(hours=47))
        self.assertEqual(self.assets_sent(), ["hive"])
        self.exit_pools(level=ms.FULL_EXIT, balances={"hbd": 9_000},
                        now=NOW + timedelta(hours=47, minutes=45))
        self.assertEqual(self.assets_sent(), ["hive", "hbd"])

    def test_a_closing_window_sends_the_removals_then_hive_then_hbd(self):
        self.window = iso(NOW + timedelta(minutes=10))
        self.exit_pools(count=2, level=ms.FULL_EXIT, balances={"hbd": 9_000, "hive": 2_500})
        self.assertEqual(self.assets_sent(), ["remove_liquidity", "remove_liquidity", "hive", "hbd"])

    def test_the_window_closes_one_check_before_it_ends(self):
        d = decision(ms.FULL_EXIT)
        d.exit_by = iso(NOW + timedelta(hours=1))
        for gap, minutes, closing in ((None, 44, False), (None, 45, True), (5, 44, False),
                                      (40, 19, False), (40, 20, True), (90, 0, True)):
            with self.subTest(gap=gap, minutes=minutes):
                d.check_gap = gap and timedelta(minutes=gap)
                self.assertEqual(ms.window_closing(d, NOW + timedelta(minutes=minutes)), closing)
        d.exit_by = ""      # a hold saved before exit_by existed
        self.assertTrue(ms.window_closing(d, NOW))
        self.assertFalse(ms.window_closing(decision(ms.EXIT_ALL_POOLS), NOW))

    def test_a_shadow_run_logs_the_change_from_waiting_to_going_out(self):
        balances = {"hbd": 9_000}
        self.exit_pools(count=1, level=ms.FULL_EXIT, balances=balances, act=False)
        self.exit_pools(count=1, level=ms.FULL_EXIT, balances=balances, act=False,
                        now=NOW + timedelta(hours=1))      # the same rows: not repeated
        self.window = iso(NOW + timedelta(hours=2))
        self.exit_pools(count=1, level=ms.FULL_EXIT, balances=balances, act=False,
                        now=NOW + timedelta(hours=2))
        self.assertEqual([(r["target"], r["status"]) for r in self.store.exits.values()],
                         [("vsc1Pool0", ms.SHADOW), ("hbd", ms.SKIPPED), ("hbd", ms.SHADOW)])
        self.assertEqual(self.sent, [])

    def test_a_shadow_run_shows_an_rc_shortage(self):
        self.magi.rc = 0
        self.assertIn("ALERT: Magi exit RC short", self.exit_pools(act=False))
        self.assertEqual({r["status"] for r in self.store.exits.values()}, {ms.SKIPPED})
        self.assertEqual(self.sent, [])

    def test_refused_dry_run_is_skipped(self):
        self.magi.refuse_dry_run = "pool paused"
        self.run_exits(decision(ms.EXIT_POOL), act=True)
        self.assertEqual(self.store.exits[1]["status"], ms.SKIPPED)
        self.assertEqual(self.sent, [])

    def test_broadcast_that_never_reached_the_chain_fails_the_row(self):
        def fail(op_id, body):
            raise RuntimeError("HSBI_NEVER_BROADCAST: offline")
        d = decision(ms.EXIT_POOL)
        d.positions, d.previous_positions, d.balances = {POOL: position()}, {POOL: position()}, {}
        with self.store.patched():
            ms.run_exits(FakeDB(), self.magi, safety(act=True), d, fail, NOW)
        self.assertEqual(self.store.exits[1]["status"], ms.FAILED)

    def test_settle_exits(self):
        self.run_exits(decision(ms.EXIT_POOL), act=True)
        self.magi.verdicts["t1"] = (ms.CONFIRMED, None)
        with self.store.patched():
            ms.settle_exits(FakeDB(), self.magi, NOW)
        self.assertEqual(self.store.exits[1]["status"], ms.CONFIRMED)

    def test_a_shadow_row_does_not_hold_back_the_live_exit(self):
        self.run_exits(decision(ms.EXIT_POOL))  # act off: SHADOW
        self.run_exits(decision(ms.EXIT_POOL), act=True, now=NOW + timedelta(hours=1))
        self.assertEqual(len(self.sent), 1)
        self.assertEqual([r["status"] for r in self.store.exits.values()],
                         [ms.SHADOW, ms.BROADCAST])

    def test_full_exit_with_a_refused_removal_sends_hive_and_keeps_hbd(self):
        self.magi.refuse_dry_run = "pool paused"
        self.run_exits(decision(ms.FULL_EXIT), act=True, balances={"hbd": 9_000, "hive": 2_500})
        self.assertEqual(self.assets_sent(), ["hive"])
        self.assertEqual((self.store.exits[1]["step"], self.store.exits[1]["status"]),
                         (ms.STEP_REMOVE, ms.SKIPPED))

    def test_full_exit_with_a_raising_dry_run_sends_hive_and_keeps_hbd(self):
        self.magi.simulate_calls = Mock(side_effect=MagiError("simulateContractCalls returned no result"))
        self.run_exits(decision(ms.FULL_EXIT), act=True, balances={"hbd": 9_000, "hive": 2_500})
        self.assertEqual(self.assets_sent(), ["hive"])
        row = self.store.exits[1]
        self.assertEqual((row["step"], row["status"]), (ms.STEP_REMOVE, ms.SKIPPED))
        self.assertIn("dry run failed: simulateContractCalls returned no result", row["reason"])

    def test_full_exit_with_an_unreadable_bridged_balance_withdraws_the_rest(self):
        def token_balance(token_id, account):
            if token_id == "tok-btc":
                raise MagiError("balanceOf timed out")
            return 0
        self.magi.token_balance = token_balance
        d = decision(ms.FULL_EXIT, paid=True)
        d.positions = {POOL: position(lp=0)}
        d.previous_positions, d.balances = {}, {"hbd": 9_000, "hive": 0}
        d.exit_by = self.window
        settings = safety(act=True, bridged=(("btc", "tok-btc", "bc1", None),))
        out = io.StringIO()
        with self.store.patched(), contextlib.redirect_stdout(out):
            ms.run_exits(FakeDB(), self.magi, settings, d, self.broadcast, NOW)
        self.assertEqual(self.assets_sent(), ["hbd"])
        self.assertIn("ALERT: Magi exit: btc balance unreadable: balanceOf timed out", out.getvalue())

    def test_an_exit_that_settles_failed_alerts(self):
        self.run_exits(decision(ms.EXIT_POOL), act=True)
        self.magi.verdicts["t1"] = (ms.FAILED, "pool paused")
        out = self.settle(NOW + timedelta(minutes=5))
        self.assertEqual(self.store.exits[1]["status"], ms.FAILED)
        self.assertIn("ALERT: FAILED Magi exit id=1 step=", out)
        self.assertIn(": pool paused", out)

    def test_an_exit_broadcast_that_never_reached_the_chain_alerts(self):
        self.fail_with = "HSBI_NEVER_BROADCAST: offline"
        d = decision(ms.EXIT_POOL)
        d.positions, d.previous_positions, d.balances = {POOL: position()}, {POOL: position()}, {}
        out = io.StringIO()
        with self.store.patched(), contextlib.redirect_stdout(out):
            ms.run_exits(FakeDB(), self.magi, safety(act=True), d, self.broadcast, NOW)
        self.assertEqual(self.store.exits[1]["status"], ms.FAILED)
        self.assertIn("ALERT: FAILED Magi exit id=1", out.getvalue())

    def test_broadcast_exit_with_no_verdict_fails_after_expiry_and_is_sent_again(self):
        self.run_exits(decision(ms.EXIT_POOL), act=True)
        self.settle(NOW + timedelta(minutes=20), expired=Mock(return_value=True))
        self.assertEqual(self.store.exits[1]["status"], ms.BROADCAST)  # inside CONFIRM_TIMEOUT
        not_yet = Mock(return_value=False)
        self.settle(NOW + timedelta(minutes=40), expired=not_yet)
        self.assertEqual(self.store.exits[1]["status"], ms.BROADCAST)  # not expired yet
        not_yet.assert_called_once_with(NOW)
        out = self.settle(NOW + timedelta(minutes=40), expired=Mock(return_value=True))
        self.assertEqual((self.store.exits[1]["status"], self.store.exits[1]["error_message"]),
                         (ms.FAILED, ms.NO_VERDICT))
        self.assertIn(f"ALERT: FAILED Magi exit id=1 step={ms.STEP_REMOVE}", out)
        self.run_exits(decision(ms.EXIT_POOL), act=True, now=NOW + timedelta(minutes=45))
        self.assertEqual(len(self.sent), 2)

    def test_a_stale_unsettled_exit_alerts(self):
        self.run_exits(decision(ms.EXIT_POOL), act=True)
        out = self.settle(NOW + timedelta(hours=7))  # no expiry check: the row waits
        self.assertIn("ALERT: stuck BROADCAST Magi exit id=1", out)
        self.assertEqual(self.store.exits[1]["status"], ms.BROADCAST)
        self.assertNotIn("ALERT", self.settle(NOW + timedelta(hours=1)))

    def test_pending_exit_resolves_through_history(self):
        self.fail_with = "read timeout"
        self.run_exits(decision(ms.EXIT_POOL), act=True)
        self.assertEqual(self.store.exits[1]["status"], ms.PENDING)
        out = self.settle(NOW + timedelta(minutes=40), find=Mock(side_effect=RuntimeError("lags")))
        self.assertEqual(self.store.exits[1]["status"], ms.PENDING)
        self.assertIn("stays PENDING: lags", out)
        find = Mock(return_value="t9")
        self.settle(NOW + timedelta(minutes=40), find=find)
        self.assertEqual((self.store.exits[1]["status"], self.store.exits[1]["trx_id"]),
                         (ms.BROADCAST, "t9"))
        row = find.call_args.args[0]
        self.assertEqual((row["op_id"], json.loads(row["body_json"])["action"]),
                         ("vsc.call", "remove_liquidity"))

    def test_pending_exit_proven_absent_fails_and_is_sent_again(self):
        self.fail_with = "read timeout"
        self.run_exits(decision(ms.EXIT_POOL), act=True)
        find = Mock(return_value=None)
        self.settle(NOW + timedelta(minutes=10), find=find)
        find.assert_not_called()  # inside CONFIRM_TIMEOUT
        out = self.settle(NOW + timedelta(hours=7), find=find)
        self.assertEqual(self.store.exits[1]["status"], ms.FAILED)
        self.assertNotIn("ALERT: stuck", out)  # it settled, so the stuck-row alert stays quiet
        self.assertIn("ALERT: FAILED Magi exit id=1", out)
        self.fail_with = None
        self.run_exits(decision(ms.EXIT_POOL), act=True, now=NOW + timedelta(hours=7))
        self.assertEqual(self.store.exits[2]["status"], ms.BROADCAST)


class SettingsTests(unittest.TestCase):
    def test_everything_is_off_by_default(self):
        s, r = ms.SafetySettings.from_config({}), ms.RiskSettings.from_config({})
        self.assertEqual((s.enabled, s.act, r.enabled), (False, False, False))
        self.assertEqual((s.min_fee_exit_value_milli, s.keep_hbd_milli, s.max_bridge_fee_pct),
                         (100_000, 1_000, 5.0))
        self.assertEqual(s.pools, (POOL,))
        self.assertEqual(s.router_id, ROUTER)
        self.assertEqual((r.model, r.effort, r.auto_withdraw_min_confidence),
                         ("claude-opus-5-5", "high", "high"))

    def test_example_config_ships_off(self):
        with open("config.example.json") as fh:
            cfg = json.load(fh)
        self.assertFalse(cfg["magi_safety"]["enabled"])
        self.assertFalse(cfg["magi_safety"]["act"])
        self.assertFalse(cfg["magi_risk_assessment"]["enabled"])
        self.assertNotIn("api_key", json.dumps(cfg["magi_risk_assessment"]))
        for spec in cfg["magi_safety"]["bridged_assets"].values():
            self.assertEqual(spec["address"], "")

    def test_bad_confidence_falls_back_to_high(self):
        r = ms.RiskSettings.from_config({"magi_risk_assessment": {"auto_withdraw_min_confidence": "x"}})
        self.assertEqual(r.auto_withdraw_min_confidence, "high")

    def test_the_trade_pool_is_always_a_pool_and_the_core_never_is(self):
        cfg = {"magi_safety": {"pools": ["vsc1Extra", CORE, ms.TOKEN_ID, ROUTER, POOL]}}
        s = ms.SafetySettings.from_config(cfg)
        self.assertEqual(s.pools, (POOL, "vsc1Extra"))
        self.assertEqual(s.trade_pool, POOL)
        self.assertEqual(s.never_exit, {CORE, ms.TOKEN_ID, ROUTER, *ms.DEFAULT_WALLET_CONTRACTS})
        moved = ms.SafetySettings.from_config({"lassecash_arb": {"altera_pool_id": "vsc1Other"}})
        self.assertEqual((moved.pools, moved.trade_pool), (("vsc1Other",), "vsc1Other"))

    def test_config_adds_wallet_contracts_and_never_drops_one(self):
        s = ms.SafetySettings.from_config({"magi_safety": {"wallet_contracts": {
            "vsc1Ltc": "vsc-eco/utxo-mapping", BTC_WALLET: "fork/utxo-mapping", EVM_WALLET: None}}})
        roles = dict(s.contracts)
        self.assertEqual({roles[c] for c in ("vsc1Ltc", BTC_WALLET, EVM_WALLET, ZK_WALLET)},
                         {ms.ROLE_WALLET})
        sources = dict(s.wallet_sources)
        self.assertEqual((sources["vsc1Ltc"], sources[BTC_WALLET], sources[EVM_WALLET]),
                         ("vsc-eco/utxo-mapping", "fork/utxo-mapping", ""))
        with open("config.example.json") as fh:
            example = json.load(fh)["magi_safety"]["wallet_contracts"]
        self.assertEqual(example, ms.DEFAULT_WALLET_CONTRACTS)

    def test_with_pools_watches_new_pools_and_keeps_the_other_roles(self):
        s = safety().with_pools({POOL: {}, "vsc1New": {}, CORE: {}}, {"vsc1New"})
        self.assertEqual(s.pools, (POOL, "vsc1New"))
        self.assertEqual(dict(s.contracts)[CORE], ms.ROLE_LASSECASH)
        self.assertEqual((s.exposed("vsc1New"), s.exposed(POOL)), (True, False))
        self.assertTrue(safety().exposed("anything"))

    def test_the_old_risk_path_category_name_still_reads(self):
        r = ms.RiskSettings.from_config(
            {"magi_risk_assessment": {"risk_paths": {"exit_altera": ["wasm", "vm"]}}})
        self.assertEqual(dict(r.risk_paths)[ms.EXIT_ALL_POOLS_FILES], ("wasm", "vm"))
        self.assertEqual(ms.LEVEL_NAMES[ms.EXIT_ALL_POOLS], "exit_all_pools")
        # A hold saved before the rename keeps its level: levels are stored as numbers.
        self.assertEqual(ms.EXIT_ALL_POOLS, 4)


class SourceGuardTests(unittest.TestCase):
    def test_only_the_operator_command_clears_a_hold(self):
        with open("hivesbi/magi_safety.py") as fh:
            module = fh.read()
        with open("hsbi_lassecash_arb.py") as fh:
            runner = fh.read()
        self.assertEqual(module.count("clear_hold("), 1)  # its definition
        self.assertEqual(module.count("accept_all("), 1)
        self.assertEqual(runner.count("clear_hold("), 1)  # inside operator_command
        self.assertEqual(runner.count("accept_all("), 1)
        # The one other way a hold ends: expire_hold, gated on hold_expired.
        self.assertEqual(module.count("DELETE FROM magi_watch"), 2)
        expire = module[module.index("def expire_hold("):module.index("def disable_trading(")]
        self.assertIn("if not hold_expired(held, now):", expire)
        self.assertEqual(module.count("expire_hold("), 2)  # its definition and check()


# --- the runner ---------------------------------------------------------------------------
class RunnerTests(unittest.TestCase):
    def run_job(self, cfg, level=ms.NONE, argv=None, key_row=None):
        rt = {"cfg": cfg, "db2": Mock(),
              "storages": {"keys": Mock(get=Mock(return_value=key_row))}}
        hv = Mock(prefix="STM")
        fake_settings = types.ModuleType("hivesbi.settings")
        fake_settings.get_runtime = Mock(return_value=rt)
        fake_settings.make_hive = Mock(return_value=hv)
        fake_ops = types.ModuleType("nectarbase.operations")
        fake_ops.Custom_json = Mock(side_effect=lambda **kw: ("op", kw))
        self.modules = {"hivesbi.settings": fake_settings,
                        "nectarbase": types.ModuleType("nectarbase"),
                        "nectarbase.operations": fake_ops}
        mocks = {"make_hive": fake_settings.make_hive}
        d = ms.Decision(level=level)
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.dict(sys.modules, self.modules))
            stack.enter_context(patch.object(job, "MagiClient"))
            for name in ("settle_trips", "alert_stuck_trips", "trade"):
                mocks[name] = stack.enter_context(patch.object(job, name))
            for name, value in (("guarded_check", d), ("settle_exits", None), ("run_exits", None),
                                ("accept_all", 3), ("load_hold", None), ("clear_hold", 1),
                                ("disable_trading", {"level": ms.STOP, "manual": True})):
                mocks[name] = stack.enter_context(patch.object(ms, name, return_value=value))
            rt["db2"].engine.begin.return_value = contextlib.nullcontext(object())
            self.out = io.StringIO()
            stack.enter_context(contextlib.redirect_stdout(self.out))
            job.run(argv)
        return mocks, hv

    on = {"lassecash_arb": {"enabled": True}, "magi_safety": {"enabled": True}}

    def test_check_runs_before_trading(self):
        mocks, _ = self.run_job(self.on)
        mocks["guarded_check"].assert_called_once()
        mocks["trade"].assert_called_once()
        mocks["run_exits"].assert_not_called()

    def test_a_held_stop_prints_an_alert_every_cycle(self):
        for _ in range(2):
            self.run_job(self.on, level=ms.STOP)
            self.assertIn("ALERT: Magi safety level stop", self.out.getvalue())
        self.run_job(self.on, level=ms.PAUSE)
        self.assertNotIn("ALERT", self.out.getvalue())

    def test_stop_skips_the_trade(self):
        mocks, _ = self.run_job(self.on, level=ms.STOP)
        mocks["trade"].assert_not_called()
        mocks["run_exits"].assert_not_called()

    def test_exit_level_runs_exits_and_skips_the_trade(self):
        mocks, _ = self.run_job(self.on, level=ms.EXIT_POOL)
        mocks["run_exits"].assert_called_once()
        mocks["trade"].assert_not_called()
        # Exit rows settle through the Hive history and the expiry check.
        kwargs = mocks["settle_exits"].call_args.kwargs
        self.assertTrue(callable(kwargs["find"]) and callable(kwargs["expired"]))

    def test_disable_trading_runs_and_exits(self):
        mocks, _ = self.run_job(self.on, argv=["--disable-trading"])
        mocks["disable_trading"].assert_called_once()
        mocks["clear_hold"].assert_not_called()
        mocks["guarded_check"].assert_not_called()
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            self.run_job(self.on, argv=["--disable-trading", "--clear-stop"])

    def test_safety_runs_even_with_the_arbitrage_off(self):
        mocks, _ = self.run_job({"magi_safety": {"enabled": True}}, level=ms.EXIT_POOL)
        mocks["run_exits"].assert_called_once()
        mocks["trade"].assert_not_called()

    def test_operator_commands_run_and_exit(self):
        mocks, _ = self.run_job(self.on, argv=["--accept-baseline", "--clear-stop"])
        mocks["accept_all"].assert_called_once()
        mocks["clear_hold"].assert_called_once()
        mocks["make_hive"].assert_not_called()
        mocks["guarded_check"].assert_not_called()

    def test_act_loads_the_key_and_exit_broadcast_allows_only_two_ids(self):
        cfg = {"magi_safety": {"enabled": True, "act": True}}
        mocks, hv = self.run_job(cfg, level=ms.FULL_EXIT, key_row={"wif": "w"})
        self.assertFalse(mocks["make_hive"].call_args.kwargs["nobroadcast"])
        broadcast_exit = mocks["run_exits"].call_args.args[4]
        with patch.dict(sys.modules, self.modules):
            broadcast_exit("vsc.withdraw", {"a": 1})
            with self.assertRaises(ValueError):
                broadcast_exit("vsc.transfer", {"a": 1})
        op = hv.finalizeOp.call_args.args[0][0][1]
        self.assertEqual((op["id"], op["required_auths"]), ("vsc.withdraw", [ACCOUNT]))

    def test_risk_check_is_built_only_when_enabled(self):
        cfg = dict(self.on, magi_risk_assessment={"enabled": True})
        with patch.object(ms, "claude_risk_check", return_value="checker") as build:
            mocks, _ = self.run_job(cfg)
        build.assert_called_once()
        self.assertEqual(mocks["guarded_check"].call_args.kwargs["risk_check"], "checker")
        mocks, _ = self.run_job(self.on)
        self.assertIsNone(mocks["guarded_check"].call_args.kwargs["risk_check"])


# --- database helpers ---------------------------------------------------------------
_DB_ENGINE = None
_DB_SKIP_REASON = ""
try:
    import dataset
    from hivesbi.settings import Config

    _DB_ENGINE = dataset.connect(Config.load()["databaseConnector2"]).engine
    with _DB_ENGINE.connect() as _probe:
        if not _probe.exec_driver_sql("SHOW TABLES LIKE 'magi_exit_log'").fetchall():
            _DB_SKIP_REASON = "magi_exit_log missing; apply sql/20261216_magi_safety.sql"
            _DB_ENGINE = None
except Exception as exc:  # pragma: no cover - environment dependent
    _DB_SKIP_REASON = f"sbi database unavailable: {exc}"
    _DB_ENGINE = None


@unittest.skipIf(_DB_ENGINE is None, _DB_SKIP_REASON)
class DBTests(unittest.TestCase):
    def setUp(self):
        self.conn = _DB_ENGINE.connect()
        self.trans = self.conn.begin()
        self.conn.exec_driver_sql("DELETE FROM magi_exit_log")
        self.conn.exec_driver_sql("DELETE FROM magi_watch WHERE item IN (%s, %s)",
                                  (ms.HOLD_ITEM, ms.SCAN_ITEM))

    def tearDown(self):
        self.trans.rollback()
        self.conn.close()

    def insert(self, status, kind=ms.STEP_REMOVE, target=POOL, at=NOW):
        step = ms.ExitStep(kind, target, "1", status, "r", op_id="vsc.call", body={"a": 1})
        return ms.insert_exit_row(self.conn, step, ms.EXIT_POOL, at)

    def test_recent_exit_targets_splits_live_rows_from_log_only_rows(self):
        old = NOW - timedelta(hours=7)
        self.insert(ms.PENDING, at=old)
        self.insert(ms.BROADCAST, target="p1", at=old)
        self.insert(ms.SHADOW, target=ROUTER)
        self.insert(ms.SHADOW, target="p2", at=old)
        self.insert(ms.SKIPPED, kind=ms.STEP_WITHDRAW, target="hbd")
        self.insert(ms.SKIPPED, target="p3")
        self.insert(ms.FAILED, target="p4")
        in_flight, logged = ms.recent_exit_targets(self.conn, NOW)
        self.assertEqual(in_flight, {(ms.STEP_REMOVE, POOL), (ms.STEP_REMOVE, "p1")})
        self.assertEqual(logged, {(ms.STEP_REMOVE, ROUTER, ms.SHADOW),
                                  (ms.STEP_WITHDRAW, "hbd", ms.SKIPPED)})

    def test_exit_rows_carry_the_op_and_body(self):
        row_id = self.insert(ms.PENDING)
        (row,) = ms.exit_rows_with_status(self.conn, (ms.PENDING, ms.BROADCAST))
        self.assertEqual((row["id"], row["step"], row["target"], row["op_id"]),
                         (row_id, ms.STEP_REMOVE, POOL, "vsc.call"))
        self.assertEqual(json.loads(row["body_json"]), {"a": 1})

    def test_expire_hold_deletes_only_an_expired_upgrade_hold(self):
        upgrade = ms.Finding(ms.STOP, "u", "", resume_at=NOW.isoformat(timespec="seconds"))
        ms.save_hold(self.conn, ms.most_serious([upgrade]), NOW)
        self.assertFalse(ms.expire_hold(self.conn, NOW - timedelta(minutes=1)))
        self.assertTrue(ms.expire_hold(self.conn, NOW))
        self.assertIsNone(ms.load_hold(self.conn))
        ms.save_hold(self.conn, ms.most_serious([upgrade, ms.Finding(ms.STOP, "o", "")]), NOW)
        self.assertFalse(ms.expire_hold(self.conn, NOW + timedelta(days=5)))

    def test_disable_trading_saves_a_manual_stop(self):
        held = ms.disable_trading(self.conn, NOW)
        self.assertEqual((held["level"], held["manual"]), (ms.STOP, True))
        self.assertEqual(ms.load_hold(self.conn)["manual"], True)

    def test_the_registry_keeps_why_a_pool_is_tracked(self):
        pos = {**position(), "pool_id": "vsc1RegistryTest"}
        ms.save_position(self.conn, ACCOUNT, pos, NOW, source=ms.SOURCE_DEPOSIT, first_tx="t1")
        ms.save_position(self.conn, ACCOUNT, {**pos, "lp": 0}, NOW + timedelta(hours=1))
        row = self.conn.exec_driver_sql(
            "SELECT source, first_tx, discovered_at, seen_at, lp FROM magi_positions "
            "WHERE pool_id = %s AND account = %s", ("vsc1RegistryTest", ACCOUNT)).fetchone()
        self.assertEqual(tuple(row), (ms.SOURCE_DEPOSIT, "t1", NOW, NOW + timedelta(hours=1), "0"))
        self.assertEqual(ms.load_positions(self.conn, ACCOUNT)["vsc1RegistryTest"]["lp"], 0)

    def test_the_scan_cursor_survives_accept_baseline(self):
        self.assertIsNone(ms.load_scan(self.conn))
        ms.save_scan(self.conn, {"block": 100, "failing": False}, NOW)
        ms.save_scan(self.conn, {"block": 120, "failing": True}, NOW)
        ms.save_hold(self.conn, ms.most_serious([ms.Finding(ms.STOP, "x", "")]), NOW)
        ms.accept_all(self.conn, NOW)
        self.assertEqual(ms.load_scan(self.conn), {"block": 120, "failing": True})
        self.assertEqual(ms.load_hold(self.conn)["level"], ms.STOP)


if __name__ == "__main__":
    unittest.main()
