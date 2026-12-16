"""Tests for the Magi safety check: hivesbi/magi_safety.py and its wiring in
hsbi_lassecash_arb.py.

Everything runs without nectar, a database, the network or the Claude API:
Magi is a fake that answers node info, contract and pool reads, GitHub is a
fake fetch, the Claude client is a mock, and the module's table helpers are
replaced by an in-memory store.

The rule these tests guard above all: the safety level only rises. No risk
verdict, failed check or later cycle can lower a level, lift a held stop or
start trading again; only the operator commands do (--accept-baseline,
--clear-stop).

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
from datetime import datetime, timedelta
from unittest.mock import Mock, patch

import hsbi_lassecash_arb as job
from hivesbi import magi_safety as ms
from hivesbi.magi import MagiError

NOW = datetime(2026, 12, 16, 22, 0, 0)
ACCOUNT = "sbi-tokens"
POOL = ms.ALTERA_POOL_ID
ROUTER = ms.ROUTER_ID
CORE = ms.DEFAULT_CONTRACT_ID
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
                          for cid in (CORE, ms.TOKEN_ID, POOL, ROUTER)}
        self.pending = {}
        self.pools = {POOL: pool_state()}
        self.balances = {"hbd": 50_000, "hive": 3_000}
        self.tokens = {}
        self.refuse_dry_run = None
        self.dry_runs = []
        self.verdicts = {}

    def node_info(self, url):
        info = self.nodes.get(url)
        if info is None:
            raise MagiError("down")
        return info

    def find_contract(self, cid):
        return self.contracts.get(cid)

    def pending_contract_updates(self, cid):
        return self.pending.get(cid, [])

    def account_balances(self, account):
        return dict(self.balances)

    def get_state(self, cid, keys, encoding=None):
        assert encoding == "hex"
        return dict(self.pools[cid])

    def token_balance(self, token_id, account):
        return self.tokens.get(token_id, 0)

    def simulate_calls(self, caller, calls):
        self.dry_runs.append(calls)
        if self.refuse_dry_run:
            return [{"success": False, "err_msg": self.refuse_dry_run, "gas_used": 1, "ret": None}]
        return [{"success": True, "err_msg": "", "gas_used": 1, "ret": "ok"} for _ in calls]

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

    def load_hold(self, conn):
        row = self.watch.get(ms.HOLD_ITEM)
        return json.loads(row["accepted"]) if row else None

    def save_hold(self, conn, decision, now):
        value = json.dumps(decision.as_hold())
        self.watch[ms.HOLD_ITEM] = {"accepted": value, "seen": value}

    def load_positions(self, conn, account):
        return {k: dict(v) for k, v in self.positions.items()}

    def save_position(self, conn, account, pos, now):
        self.positions[pos["pool_id"]] = dict(pos)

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
                                        reason=step.reason, op_id=step.op_id, trx_id=None,
                                        created_at=now, updated_at=now)
        return self.next_id

    def update_exit_row(self, conn, row_id, now, **fields):
        self.exits[row_id].update(fields, updated_at=now)

    def recent_exit_targets(self, conn, now):
        return {(r["step"], r["target"]) for r in self.exits.values()
                if r["status"] in (ms.PENDING, ms.BROADCAST)
                or (r["status"] == ms.SHADOW and now - r["created_at"] < ms.SHADOW_REPEAT_AFTER)}

    def exit_rows_with_status(self, conn, statuses):
        return [dict(r) for r in self.exits.values() if r["status"] in statuses]

    @contextlib.contextmanager
    def patched(self):
        names = ("load_watch", "save_seen", "accept_item", "load_hold", "save_hold",
                 "load_positions", "save_position", "load_review", "save_review",
                 "insert_exit_row", "update_exit_row", "recent_exit_targets",
                 "exit_rows_with_status")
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
        held = {"level": ms.EXIT_ALTERA, "pools": [POOL], "paid_exit": False, "reasons": ["x"]}
        d = ms.most_serious([ms.Finding(ms.NONE, "fine", "")], held)
        self.assertEqual((d.level, d.pools), (ms.EXIT_ALTERA, {POOL}))

    def test_paid_exit_comes_only_from_a_full_exit_finding(self):
        d = ms.most_serious([ms.Finding(ms.STOP, "a", "", paid_exit=True)])
        self.assertFalse(d.paid_exit)
        d = ms.most_serious([ms.Finding(ms.FULL_EXIT, "a", "", paid_exit=True)])
        self.assertTrue(d.paid_exit)

    def test_only_adds_refuses_a_lower_level(self):
        self.assertEqual(ms.only_adds(ms.STOP, ms.EXIT_POOL), ms.EXIT_POOL)
        with self.assertRaises(AssertionError):
            ms.only_adds(ms.STOP, ms.PAUSE)


class VerdictTests(unittest.TestCase):
    categories = (ms.FULL_EXIT_FILES, ms.EXIT_ALTERA_FILES, ms.STOP_FILES, ms.PAUSE_FILES)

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

    def test_unclear_or_failed_pulls_pools_on_execution_files_and_stops_elsewhere(self):
        for verdict in (None, {"verdict": "unclear", "confidence": "high"},
                        {"verdict": "increased", "confidence": "medium"}):
            self.assertEqual(ms.level_for_verdict(ms.FULL_EXIT_FILES, verdict)[0], ms.EXIT_ALTERA)
            self.assertEqual(ms.level_for_verdict(ms.EXIT_ALTERA_FILES, verdict)[0], ms.EXIT_ALTERA)
            self.assertEqual(ms.level_for_verdict(ms.STOP_FILES, verdict)[0], ms.STOP)
            self.assertEqual(ms.level_for_verdict(ms.PAUSE_FILES, verdict)[0], ms.STOP)

    def test_unchanged_is_a_pause_and_fee_changes_stop(self):
        ok = {"verdict": "unchanged", "confidence": "high", "fees_changed": False}
        self.assertEqual(ms.level_for_verdict(ms.FULL_EXIT_FILES, ok), (ms.PAUSE, False))
        self.assertEqual(ms.level_for_verdict(ms.PAUSE_FILES, {**ok, "fees_changed": True})[0],
                         ms.STOP)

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
            "modules/wasm/runtime.go": ms.EXIT_ALTERA_FILES,
            "modules/state-processing/apply.go": ms.EXIT_ALTERA_FILES,
            "modules/incentive-pendulum/wasm/applier.go": ms.EXIT_ALTERA_FILES,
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

    def test_high_increase_on_a_full_exit_file_leaves_magi(self):
        bad = {**GOOD, "verdict": "increased", "confidence": "high", "funds_path": "gateway"}
        d, _, _ = self.review([gofile("modules/gateway/w.go")], verdict=bad)
        self.assertEqual((d.level, d.paid_exit, d.pools), (ms.FULL_EXIT, True, {POOL}))

    def test_risk_check_off_counts_as_unclear(self):
        d, record, check = self.review([gofile("modules/wasm/x.go")],
                                       risk_settings=risk(enabled=False))
        self.assertEqual((d.level, record["status"]), (ms.EXIT_ALTERA, "FAILED"))
        check.assert_not_called()

    def test_failed_check_counts_as_unclear(self):
        d, record, _ = self.review([gofile("modules/rc-system/x.go")],
                                   verdict=ms.RiskCheckError("down"))
        self.assertEqual((d.level, record["status"], record["error"]), (ms.STOP, "FAILED", "down"))

    def test_missing_patch_or_huge_diff_is_unclear_without_asking(self):
        d, _, check = self.review([gofile("modules/wasm/x.go", None)])
        self.assertEqual(d.level, ms.EXIT_ALTERA)
        check.assert_not_called()
        d, _, check = self.review([gofile("modules/p2p/x.go", "+" * 50)],
                                  risk_settings=risk(max_diff_chars=10))
        self.assertEqual(d.level, ms.STOP)
        check.assert_not_called()

    def test_unreadable_diff_pulls_pools(self):
        d, record, check = self.review(None)
        self.assertEqual((d.level, d.pools, record["status"]), (ms.EXIT_ALTERA, {POOL}, "FAILED"))
        check.assert_not_called()

    def test_router_or_held_pool_on_a_changed_line(self):
        d, _, _ = self.review([gofile("modules/p2p/x.go", f"+{ROUTER}")])
        self.assertEqual((d.level, d.pools), (ms.EXIT_ALTERA, {POOL}))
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
        self.assertEqual(d.level, ms.EXIT_ALTERA)

    def test_github_file_list_at_its_limit_is_unreadable(self):
        files = [gofile(f"docs/{i}.md") for i in range(300)]
        d, record, _ = self.review(files)
        self.assertEqual((d.level, record["status"]), (ms.EXIT_ALTERA, "FAILED"))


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
        self.assertEqual(self.run_check().level, ms.EXIT_POOL)  # held until an operator clears it

    def test_lassecash_owner_change_stops(self):
        self.baseline()
        self.magi.contracts[CORE]["owner"] = "someone"
        self.assertEqual(self.run_check().level, ms.STOP)

    def test_router_update_queued_pulls_every_pool(self):
        self.baseline()
        self.magi.pending[ROUTER] = [{"code": "x", "activation_height": 5}]
        d = self.run_check()
        self.assertEqual((d.level, d.pools), (ms.EXIT_ALTERA, {POOL}))

    def test_consensus_proposal_is_a_full_exit(self):
        self.baseline()
        for url in NODES:
            self.magi.nodes[url] = node(proposals=[{"target": "v2", "activation_epoch": 9}])
        d = self.run_check()
        self.assertEqual((d.level, d.paid_exit), (ms.FULL_EXIT, True))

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
        self.assertEqual(self.run_check(get=get).level, ms.EXIT_ALTERA)
        self.assertEqual(self.store.watch["node:git_commit"]["accepted"], "c1")
        # Retried after retry_minutes; a clean verdict now does not lower the hold.
        self.risk_check.side_effect = None
        self.risk_check.return_value = {**GOOD, "verdict": "decreased"}
        d = self.run_check(get=get, now=NOW + timedelta(minutes=11))
        self.assertEqual(d.level, ms.EXIT_ALTERA)
        self.assertEqual(self.risk_check.call_count, 2)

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
        store.save_hold(None, ms.most_serious([ms.Finding(ms.EXIT_ALTERA, "x", "", (POOL,))]), NOW)
        with store.patched(), patch.object(ms, "check", side_effect=MagiError("down")):
            d = ms.guarded_check(FakeDB(), None, safety(), risk(), NOW)
        self.assertEqual(d.level, ms.EXIT_ALTERA)

    def test_database_down_is_a_stop(self):
        db = Mock()
        db.engine.begin.side_effect = RuntimeError("db down")
        with patch.object(ms, "check", side_effect=KeyError("x")), \
                contextlib.redirect_stdout(io.StringIO()):
            d = ms.guarded_check(db, None, safety(), risk(), NOW)
        self.assertEqual(d.level, ms.STOP)


# --- exits --------------------------------------------------------------------------------
def position(lp=10**5, r0=2_000_000, r1=10**10):
    return {"pool_id": POOL, "asset0": "hbd", "asset1": "lassecash", "reserve0": r0,
            "reserve1": r1, "total_lp": 10**6, "lp": lp}


def decision(level, pools=(POOL,), paid=False):
    d = ms.Decision(level=level, pools=set(pools), paid_exit=paid)
    return d


class PlanTests(unittest.TestCase):
    def plan(self, d, positions=None, previous=None, balances=None, bridged=(), **settings):
        return ms.plan_exits(d, {POOL: position()} if positions is None else positions,
                             previous or {}, balances or {"hbd": 0, "hive": 0}, list(bridged),
                             safety(**settings), ms.SHADOW)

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
        self.assertEqual([s.kind for s in steps], [ms.STEP_REMOVE])

    def test_full_exit_sends_hbd_and_hive_home_keeping_one_hbd(self):
        steps = self.plan(decision(ms.FULL_EXIT), positions={POOL: position(lp=0)},
                          balances={"hbd": 9_000, "hive": 2_500})
        self.assertEqual([(s.target, s.amount) for s in steps], [("hbd", "8.000"), ("hive", "2.500")])
        self.assertEqual(steps[0].op_id, "vsc.withdraw")
        self.assertEqual(steps[0].body, {"net_id": "vsc-mainnet", "from": f"hive:{ACCOUNT}",
                                         "to": f"hive:{ACCOUNT}", "amount": "8.000",
                                         "asset": "hbd", "memo": ""})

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

    def broadcast(self, op_id, body):
        self.sent.append((op_id, body))
        return {"trx_id": f"t{len(self.sent)}"}

    def run_exits(self, d, act=False, now=NOW):
        d.positions = {POOL: position()}
        d.previous_positions, d.balances = {}, {"hbd": 0, "hive": 0}
        with self.store.patched():
            return ms.run_exits(FakeDB(), self.magi, safety(act=act), d, self.broadcast, now)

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

    def test_refused_dry_run_is_skipped(self):
        self.magi.refuse_dry_run = "pool paused"
        self.run_exits(decision(ms.EXIT_POOL), act=True)
        self.assertEqual(self.store.exits[1]["status"], ms.SKIPPED)
        self.assertEqual(self.sent, [])

    def test_broadcast_that_never_reached_the_chain_fails_the_row(self):
        def fail(op_id, body):
            raise RuntimeError("HSBI_NEVER_BROADCAST: offline")
        d = decision(ms.EXIT_POOL)
        d.positions, d.previous_positions, d.balances = {POOL: position()}, {}, {}
        with self.store.patched():
            ms.run_exits(FakeDB(), self.magi, safety(act=True), d, fail, NOW)
        self.assertEqual(self.store.exits[1]["status"], ms.FAILED)

    def test_settle_exits(self):
        self.run_exits(decision(ms.EXIT_POOL), act=True)
        self.magi.verdicts["t1"] = (ms.CONFIRMED, None)
        with self.store.patched():
            ms.settle_exits(FakeDB(), self.magi, NOW)
        self.assertEqual(self.store.exits[1]["status"], ms.CONFIRMED)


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
                                ("accept_all", 3), ("load_hold", None), ("clear_hold", 1)):
                mocks[name] = stack.enter_context(patch.object(ms, name, return_value=value))
            rt["db2"].engine.begin.return_value = contextlib.nullcontext(object())
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            job.run(argv)
        return mocks, hv

    on = {"lassecash_arb": {"enabled": True}, "magi_safety": {"enabled": True}}

    def test_check_runs_before_trading(self):
        mocks, _ = self.run_job(self.on)
        mocks["guarded_check"].assert_called_once()
        mocks["trade"].assert_called_once()
        mocks["run_exits"].assert_not_called()

    def test_stop_skips_the_trade(self):
        mocks, _ = self.run_job(self.on, level=ms.STOP)
        mocks["trade"].assert_not_called()
        mocks["run_exits"].assert_not_called()

    def test_exit_level_runs_exits_and_skips_the_trade(self):
        mocks, _ = self.run_job(self.on, level=ms.EXIT_POOL)
        mocks["run_exits"].assert_called_once()
        mocks["trade"].assert_not_called()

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


if __name__ == "__main__":
    unittest.main()
