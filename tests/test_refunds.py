"""Tests for HBD as unit transfers only: hivesbi/refunds.py, the HBD paths of
hivesbi/parse_hist_op.py, the settle step of hsbi_transfer.py and the operator
command hsbi_refunds.py.

No test signs or reaches the network. The refund account's TokenIssuer, the
Hive history and the memo parser are fakes. DBTestCase classes use the local
docker MariaDB (`sbi` via config.json databaseConnector2) inside one
transaction that is rolled back, and skip when the database or refund_log is
missing.
"""

import contextlib
import io
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

import hsbi_refunds as command
import hsbi_transfer as job
from hivesbi import parse_hist_op as pho
from hivesbi import refunds
from hivesbi.chain_history import CONFIRM_TIMEOUT, HistoryNotCovered
from hivesbi.issuance_log import NEVER_BROADCAST_PREFIX
from hivesbi.memo_parser import MemoParser

NOW = datetime(2026, 12, 23, 12, 0, 0)
SWITCH = datetime(2026, 12, 22, 0, 0, 0)
SBI = "steembasicincome"
PAYER = "sbi-tokens"

_DB_ENGINE = None
_DB_SKIP_REASON = ""
try:
    from hivesbi.settings import get_config

    import sqlalchemy

    _DB_ENGINE = sqlalchemy.create_engine(get_config()["databaseConnector2"])
    with _DB_ENGINE.connect() as _conn:
        _conn.exec_driver_sql("SELECT 1 FROM refund_log LIMIT 1")
except Exception as exc:  # noqa: BLE001 - no database is a skip, not a failure
    _DB_ENGINE = None
    _DB_SKIP_REASON = f"local MariaDB with refund_log is unavailable: {exc}"


class FakeAmount:
    def __init__(self, value, blockchain_instance=None):
        number, self.symbol = value.split()
        self.amount = float(number)

    def __float__(self):
        return self.amount

    def __str__(self):
        return f"{self.amount:.3f} {self.symbol}"


class FakeDB:
    """dataset stand-in whose engine.begin() yields the test's open connection."""

    def __init__(self, conn):
        self.engine = SimpleNamespace(begin=lambda: contextlib.nullcontext(conn))


class MemoStore:
    def __init__(self):
        self.rows = []

    def has_op(self, to, index):
        return any(r["to"] == to and r["index"] == index for r in self.rows)

    def add(self, row):
        self.rows.append(row)


def transfer(amount, memo="@bob", index=7, sender="alice", to=SBI, at=NOW, trx_id="src1"):
    return {"type": "transfer", "from": sender, "to": to, "amount": amount, "memo": memo,
            "index": index, "trx_id": trx_id, "timestamp": at.isoformat()}


def make_parser(shares=0, account=SBI, members=("alice", "bob", "sbi-tokens")):
    """A ParseAccountHist with fake storages. The memo parser names the memo's first word."""
    pah = pho.ParseAccountHist.__new__(pho.ParseAccountHist)
    pah.hive = MagicMock(hbd_symbol="HBD")
    pah.account = {"name": account}
    pah.member_data = {m: {"shares": 0, "balance_rshares": 0, "avg_share_age": 0} for m in members}
    if "alice" in pah.member_data:
        pah.member_data["alice"]["shares"] = shares
    pah.memberStorage, pah.trxStorage, pah.auditStorage = MagicMock(), MagicMock(), None
    pah.transactionStorage = MemoStore()
    pah.excluded_accounts, pah.rshares_per_hbd = [], 1
    pah.cfg = {"refund_issuance": PAYER}
    pah.hbd_unit_only_from = SWITCH

    def parse_memo(memo, count, account):
        # parse_op passes ascii(memo), which keeps the quotes. MemoParser strips them.
        words = memo.strip("'\"").split()
        name = words[0].lstrip("@") if words else ""
        return account, {name: count} if name else {}, [], False
    pah.memo_parser = SimpleNamespace(parse_memo=parse_memo)
    return pah


class ParserMixin:
    db = None

    def parse(self, pah, op):
        out = io.StringIO()
        with patch.object(pho, "Amount", FakeAmount), \
                patch.object(pho, "get_runtime", lambda: {"cfg": {}, "db2": self.db}), \
                contextlib.redirect_stdout(out):
            pah.parse_op(op)
        return out.getvalue()

    def enrolled(self, pah):
        return [(c.args[0]["shares"], c.args[0]["share_type"])
                for c in pah.trxStorage.add.call_args_list
                if c.args[0]["share_type"] != "Transfer"]


class NoEnrollmentTests(ParserMixin, unittest.TestCase):
    """Rulings of 2026-12-22 (Q10): no HBD transfer is an enrollment."""

    def assert_stored(self, pah, op, alerts=1):
        out = self.parse(pah, op)
        self.assertEqual(self.enrolled(pah), [])
        self.assertEqual([(r["index"], r["to"], r["sender"]) for r in pah.transactionStorage.rows],
                         [(op["index"], op["to"], op["from"])])
        self.assertEqual(out.count("ALERT: HBD transfer moved no units"), alerts)
        return pah

    def test_hbd_that_names_no_valid_unit_transfer_is_stored_and_alerts(self):
        for amount in ("0.500 HBD", "5.000 HBD"):
            for name, pah, op in (
                ("nominee is no member", make_parser(900), transfer(amount, memo="@stranger")),
                ("sender is no member", make_parser(members=("bob",)), transfer(amount)),
                ("sender names itself", make_parser(900), transfer(amount, memo="@alice")),
                ("empty memo", make_parser(900), transfer(amount, memo="")),
                ("another SBI account", make_parser(900, account="sbi2"),
                 transfer(amount, to="sbi2")),
            ):
                with self.subTest(case=name, amount=amount):
                    self.assert_stored(pah, op)

    def test_the_real_memo_parser_stores_an_empty_and_an_unknown_name(self):
        for memo, known in (("", True), ("@strangr", False), ("thanks!", False)):
            pah = make_parser(900)
            pah.memo_parser = MemoParser(blockchain_instance=MagicMock())
            lookup = MagicMock() if known else Mock(side_effect=ValueError("no such account"))
            with self.subTest(memo=memo), patch("hivesbi.memo_parser.Account", lookup):
                self.assert_stored(pah, transfer("5.000 HBD", memo=memo))

    def test_a_second_read_of_the_op_stores_and_alerts_nothing(self):
        pah = make_parser(900)
        op = transfer("5.000 HBD", memo="@stranger")
        self.assert_stored(pah, op)
        self.assertNotIn("ALERT:", self.parse(pah, op))
        self.assertEqual(len(pah.transactionStorage.rows), 1)

    def test_dust_is_stored_without_an_alert(self):
        self.assert_stored(make_parser(900), transfer("0.001 HBD"), alerts=0)

    def test_hbd_before_the_switch_keeps_its_enrollment(self):
        before = SWITCH - timedelta(seconds=1)
        for op, expected in ((transfer("5.000 HBD", memo="@stranger", at=before), [(5, "HBD")]),
                             (transfer("5.000 HBD", memo="@stranger", at=SWITCH), [])):
            pah = make_parser(900)
            self.parse(pah, op)
            self.assertEqual(self.enrolled(pah), expected)

    def test_a_replayed_op_with_an_aware_datetime_is_gated_too(self):
        op = transfer("5.000 HBD", memo="@stranger")
        op["timestamp"] = SWITCH.replace(tzinfo=timezone.utc)
        self.assertTrue(make_parser()._hbd_unit_only(op))

    def test_hive_still_enrolls_and_small_hive_is_stored_without_an_alert(self):
        pah = make_parser(900)
        self.parse(pah, transfer("5.000 HIVE"))
        self.assertEqual(self.enrolled(pah), [(5, "Standard")])
        pah = make_parser(900)
        out = self.parse(pah, transfer("0.500 HIVE", memo="@stranger"))
        self.assertEqual(len(pah.transactionStorage.rows), 1)
        self.assertNotIn("ALERT:", out)

    def test_the_switch_time_is_required(self):
        self.assertEqual(refunds.unit_only_from({"hbd_unit_only_from": SWITCH}), SWITCH)
        for conf in (None, {}, {"hbd_unit_only_from": None}):
            with self.assertRaisesRegex(RuntimeError, "20261222_refund_log.sql"):
                refunds.unit_only_from(conf)


@unittest.skipUnless(_DB_ENGINE is not None, _DB_SKIP_REASON)
class DBTestCase(ParserMixin, unittest.TestCase):
    def setUp(self):
        self.conn = _DB_ENGINE.connect()
        self.trans = self.conn.begin()
        self.conn.exec_driver_sql("DELETE FROM refund_log")
        self.db = FakeDB(self.conn)
        self.issuer = MagicMock()
        self.issuer.hive_account.get_balance.return_value = 100.0
        self.issuer.transfer.return_value = {"trx_id": "refund1"}
        self.out = io.StringIO()
        for ctx in (patch.object(refunds, "get_issuer", lambda name: self.issuer),
                    patch.object(refunds, "utcnow", lambda: self.now),
                    contextlib.redirect_stdout(self.out)):
            ctx.__enter__()
            self.addCleanup(ctx.__exit__, None, None, None)
        self.now = NOW

    def tearDown(self):
        self.trans.rollback()
        self.conn.close()

    def rows(self):
        return refunds._rows(self.conn.exec_driver_sql(f"{refunds._SELECT} ORDER BY id"))

    def states(self):
        return [(r["attempt"], r["status"], r["manual_due"]) for r in self.rows()]

    def sent(self):
        return [(c.args[0], c.args[1]) for c in self.issuer.transfer.call_args_list]

    def alerts(self):
        return self.out.getvalue().count("ALERT:")

    def record(self, units=300, index=7, **fields):
        return refunds.record_refund(self.db, transfer("0.500 HBD", index=index), SBI, "alice",
                                     units, "HBD", "bob", PAYER, **fields)[0]

    def settle(self, find, later=CONFIRM_TIMEOUT):
        self.now += later
        refunds.settle_refunds(self.db, find)


class ParserRefundTests(DBTestCase):
    def test_a_sender_without_shares_gets_a_refund_and_no_enrollment(self):
        for index, amount in ((1, "0.500 HBD"), (2, "5.000 HBD")):
            pah = make_parser(shares=0)
            self.parse(pah, transfer(amount, index=index))
            self.assertEqual(pah.trxStorage.add.call_args_list, [])
            self.assertEqual(pah.transactionStorage.rows, [])
        self.assertEqual(self.sent(), [("alice", 0.5), ("alice", 5.0)])

    def test_covered_units_move_and_the_rest_is_refunded(self):
        pah = make_parser(shares=200)
        self.parse(pah, transfer("0.500 HBD"))
        self.assertEqual((pah.member_data["alice"]["shares"], pah.member_data["bob"]["shares"]),
                         (0, 200))
        self.assertEqual(self.sent(), [("alice", 0.3)])
        row = self.rows()[0]
        self.assertEqual((row["status"], row["trx_id"], row["source_index"], row["sender_account"]),
                         ("BROADCAST", "refund1", 7, PAYER))

    def test_fully_covered_units_write_no_refund(self):
        self.parse(make_parser(shares=900), transfer("0.500 HBD"))
        self.assertEqual((self.rows(), self.sent()), ([], []))

    def test_a_second_read_refunds_nothing_even_when_the_sender_has_shares_now(self):
        self.parse(make_parser(shares=0), transfer("0.500 HBD"))
        pah = make_parser(shares=900)
        self.parse(pah, transfer("0.500 HBD"))
        self.assertEqual(pah.member_data["alice"]["shares"], 900)
        self.assertEqual((len(self.rows()), len(self.sent())), (1, 1))

    def test_a_crash_after_the_refund_row_resumes_the_unit_move(self):
        self.record(units=300)                      # the run ended before any share moved
        pah = make_parser(shares=200)
        self.parse(pah, transfer("0.500 HBD"))
        self.assertEqual(pah.member_data["bob"]["shares"], 200)
        self.assertEqual((len(self.rows()), self.sent()), (1, []))
        refunds.settle_refunds(self.db, Mock())     # the next run sends the refund
        self.assertEqual(self.sent(), [("alice", 0.3)])

    def test_the_row_is_committed_before_any_share_moves(self):
        pah = make_parser(shares=200)
        pah.memberStorage.update.side_effect = RuntimeError("database gone")
        with self.assertRaises(RuntimeError):
            self.parse(pah, transfer("0.500 HBD"))
        self.assertEqual((self.states(), self.sent()), ([(1, "PENDING", 0)], []))

    def test_an_op_before_the_switch_keeps_its_enrollment_and_an_operator_refunds(self):
        pah = make_parser(shares=0)
        self.parse(pah, transfer("5.000 HBD", at=SWITCH - timedelta(days=1)))
        self.assertEqual(self.enrolled(pah), [(5, "HBD")])
        self.assertEqual((self.states(), self.sent()), ([(1, "FAILED", 1)], []))


class RefundLifecycleTests(DBTestCase):
    def test_a_low_balance_signs_nothing_and_alerts_once(self):
        self.issuer.hive_account.get_balance.return_value = 0.299
        self.assertEqual(refunds.send_refund(self.db, self.record()), "FAILED")
        for _ in range(3):
            self.settle(Mock(), later=timedelta(hours=8))
            refunds.alert_stuck_refunds(self.db)
        self.assertEqual((self.states(), self.sent(), self.alerts()), ([(1, "FAILED", 1)], [], 1))
        self.assertIn("insufficient balance", self.rows()[0]["error_message"])

    def test_an_unreadable_balance_or_a_missing_key_waits_unsigned(self):
        row = self.record()
        self.issuer.hive_account.refresh.side_effect = RuntimeError("node down")
        self.assertEqual(refunds.send_refund(self.db, row), "PENDING")
        with patch.object(refunds, "get_issuer", return_value=None):
            self.assertEqual(refunds.send_refund(self.db, row), "PENDING")
        self.assertIsNone(self.rows()[0]["broadcast_at"])
        self.issuer.hive_account.refresh.side_effect = None
        self.settle(Mock(), later=timedelta(0))
        self.assertEqual((self.states(), len(self.sent())), ([(1, "BROADCAST", 0)], 1))

    def test_the_broadcast_time_is_committed_before_the_send(self):
        def send(*args, **kwargs):
            self.assertEqual(self.rows()[0]["broadcast_at"], NOW)
            return {"trx_id": "refund1"}
        self.issuer.transfer.side_effect = send
        self.assertEqual(refunds.send_refund(self.db, self.record()), "BROADCAST")

    def test_an_unclear_error_stays_pending_until_history_settles_it(self):
        self.issuer.transfer.side_effect = RuntimeError("timeout")
        refunds.send_refund(self.db, self.record())
        find = Mock(return_value="found1")
        self.settle(find, later=CONFIRM_TIMEOUT - timedelta(seconds=1))
        find.assert_not_called()
        self.settle(Mock(side_effect=HistoryNotCovered("lagging node")))
        self.assertEqual((self.states(), len(self.sent())), ([(1, "PENDING", 0)], 1))
        self.settle(find)
        self.assertEqual((self.states(), self.rows()[0]["trx_id"]), ([(1, "CONFIRMED", 0)], "found1"))
        self.assertEqual(len(self.sent()), 1)

    def test_a_refund_proven_absent_gets_a_new_row_and_no_fourth_attempt(self):
        refunds.send_refund(self.db, self.record())
        for _ in range(6):
            self.settle(Mock(return_value=None))
        self.assertEqual(self.states(), [(1, "FAILED", 0), (2, "FAILED", 0), (3, "FAILED", 1)])
        self.assertEqual(len(self.sent()), 3)
        self.assertEqual(self.out.getvalue().count("ALERT: FAILED refund attempt"), 2)
        self.assertEqual(self.out.getvalue().count("ALERT: pay this refund by hand"), 1)

    def test_an_error_that_never_reached_the_chain_fails_at_once_and_is_retried(self):
        self.issuer.transfer.side_effect = RuntimeError(f"{NEVER_BROADCAST_PREFIX}x")
        self.assertEqual(refunds.send_refund(self.db, self.record()), "FAILED")
        self.issuer.transfer.side_effect = None
        self.settle(Mock(), later=timedelta(minutes=1))
        self.assertEqual(self.states(), [(1, "FAILED", 0), (2, "BROADCAST", 0)])

    def test_a_retry_that_the_account_cannot_pay_goes_to_an_operator(self):
        refunds.send_refund(self.db, self.record())
        self.issuer.hive_account.get_balance.return_value = 0.0
        self.settle(Mock(return_value=None))
        self.settle(Mock(return_value=None))
        self.assertEqual(self.states(), [(1, "FAILED", 0), (2, "FAILED", 1)])

    def test_a_signed_or_settled_row_is_never_sent_again(self):
        row = self.record()
        refunds.send_refund(self.db, row)
        for stale in self.rows():
            with self.assertRaises(ValueError):
                refunds.send_refund(self.db, stale)

    def test_an_op_without_an_index_goes_to_an_operator(self):
        for _ in range(2):
            self.assertEqual(self.record(index=0)["manual_due"], 1)
        self.assertEqual(self.sent(), [])

    def test_a_stuck_row_alerts_every_run(self):
        refunds.send_refund(self.db, self.record())
        self.assertEqual(refunds.alert_stuck_refunds(self.db, NOW + timedelta(hours=5)), 0)
        for _ in range(2):
            self.assertEqual(refunds.alert_stuck_refunds(self.db, NOW + timedelta(hours=6)), 1)
        self.assertEqual(self.alerts(), 2)

    def test_history_ops_match_on_memo_recipient_and_amount(self):
        row = self.record()
        op = {"from": PAYER, "to": "alice", "amount": "0.300 HBD", "memo": row["memo"],
              "timestamp": NOW.isoformat(), "trx_id": "t9"}
        self.assertIn(f"[ref {SBI}/7]", row["memo"])
        self.assertTrue(refunds.is_refund_op(op, row, FakeAmount))
        for change in ({"to": "bob"}, {"from": "bob"}, {"amount": "0.301 HBD"},
                       {"amount": "0.300 HIVE"}, {"memo": row["memo"].replace("/7", "/8")}):
            self.assertFalse(refunds.is_refund_op({**op, **change}, row, FakeAmount))

    def test_find_refund_searches_the_refund_account(self):
        refunds.send_refund(self.db, self.record())
        row = self.rows()[0]
        hv = Mock()
        hv.get_dynamic_global_properties.return_value = {
            "head_block_number": 100, "last_irreversible_block_num": 99,
            "time": (NOW + timedelta(hours=1)).isoformat()}
        old = {"timestamp": (NOW - timedelta(hours=1)).isoformat()}
        hit = {"from": PAYER, "to": "alice", "amount": "0.300 HBD", "memo": row["memo"],
               "timestamp": NOW.isoformat(), "trx_id": "t9"}
        with patch.object(job, "Account") as account, patch.object(job, "Amount", FakeAmount):
            account.return_value.history_reverse.side_effect = [iter([hit, old]), iter([old])]
            self.assertEqual(job.find_refund(hv, row), "t9")
            self.assertIsNone(job.find_refund(hv, row))
        self.assertEqual(account.call_args.args[0], PAYER)

    def test_a_settle_failure_never_blocks_the_transfer_job(self):
        with patch.object(refunds, "settle_refunds", side_effect=RuntimeError("boom")):
            job.settle_open_refunds(self.db, {})
        self.assertIn("refunds could not be settled: RuntimeError: boom", self.out.getvalue())


class OperatorTests(DBTestCase):
    def setUp(self):
        super().setUp()
        self.issuer.hive_account.get_balance.return_value = 0.0
        self.row = self.record()
        refunds.send_refund(self.db, self.row)
        self.paid = [("steembasicincome", "alice", 0.3, "HBD")]

    def test_the_check_writes_nothing_and_apply_settles_once(self):
        before = self.rows()
        refunds.record_manual_payment(self.db, self.row["id"], "tx1", self.paid, apply=False)
        self.assertEqual(self.rows(), before)
        refunds.record_manual_payment(self.db, self.row["id"], "tx1", self.paid, apply=True)
        self.assertEqual((self.states(), self.rows()[0]["trx_id"]), ([(1, "CONFIRMED", 0)], "tx1"))
        with self.assertRaisesRegex(ValueError, "does not wait"):
            refunds.record_manual_payment(self.db, self.row["id"], "tx2", self.paid, apply=True)
        self.settle(Mock(return_value=None))
        self.assertEqual(self.sent(), [])

    def test_a_payment_that_does_not_match_is_refused(self):
        for bad in ([], [("x", "bob", 0.3, "HBD")], [("x", "alice", 0.2, "HBD")],
                    [("x", "alice", 0.3, "HIVE")]):
            with self.assertRaisesRegex(ValueError, "holds no transfer"):
                refunds.record_manual_payment(self.db, self.row["id"], "tx1", bad, apply=True)
        with self.assertRaisesRegex(ValueError, "no refund"):
            refunds.record_manual_payment(self.db, self.row["id"] + 999, "tx1", self.paid, True)

    def test_one_transaction_settles_one_refund(self):
        other = self.record(index=8)
        refunds.send_refund(self.db, other)
        refunds.record_manual_payment(self.db, self.row["id"], "tx1", self.paid, apply=True)
        with self.assertRaisesRegex(ValueError, "already settles"):
            refunds.record_manual_payment(self.db, other["id"], "tx1", self.paid, apply=True)

    def test_the_command_lists_checks_applies_and_refuses(self):
        tx = {"operations": [{"type": "transfer_operation", "value": {
            "from": SBI, "to": "alice", "amount": "0.300 HBD", "memo": ""}}]}
        with patch.object(command, "get_runtime", return_value={"db2": self.db, "cfg": {}}), \
                patch.object(command, "make_hive"), patch.object(command, "Amount", FakeAmount), \
                patch.object(command, "Blockchain") as chain:
            chain.return_value.get_transaction.return_value = tx
            args = ["--paid", str(self.row["id"]), "TX1"]
            self.assertEqual(command.main([]), 0)
            self.assertIn("1 refunds to pay by hand", self.out.getvalue())
            self.assertEqual((command.main(args), self.states()), (0, [(1, "FAILED", 1)]))
            self.assertEqual((command.main(args + ["--apply"]), self.states()),
                             (0, [(1, "CONFIRMED", 0)]))
            self.assertEqual(command.main(args + ["--apply"]), 1)
        self.assertEqual(self.rows()[0]["trx_id"], "tx1")

    def test_transfers_of_reads_both_node_formats(self):
        value = {"from": "a", "to": "b", "amount": "1.000 HBD"}
        for op in ({"type": "transfer_operation", "value": value}, ["transfer", value]):
            self.assertEqual(command.transfers_of({"operations": [op, ["vote", {}]]}, FakeAmount),
                             [("a", "b", 1.0, "HBD")])


if __name__ == "__main__":
    unittest.main()
