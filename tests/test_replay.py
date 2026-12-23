"""Tests for hsbi_replay.py: the row limit that the operator procedure in
docs/replay_memos.md relies on. No database and no chain: every collaborator
is a mock, and the fake parser records the rows it gets."""

import contextlib
import io
import unittest
from datetime import datetime, timezone
from unittest.mock import Mock, patch

import hsbi_replay as job


def row(index, amount=0.3):
    return {"id": index, "index": index, "sender": "alice", "to": "steembasicincome",
            "memo": "@bob", "amount": amount, "amount_symbol": "HBD",
            "timestamp": datetime.now(timezone.utc)}


class LimitTests(unittest.TestCase):
    def replay(self, rows, argv, fail=()):
        """Run main() over rows. Returns (indexes given to the parser, stdout)."""
        seen = []

        def parse_op(op, parse_vesting):
            seen.append(op["index"])
            if op["index"] in fail:
                raise RuntimeError("node error")

        out = io.StringIO()
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch("sys.argv", ["hsbi_replay.py", *argv]))
            stack.enter_context(patch.object(job, "get_runtime", return_value={
                "cfg": {}, "db": None, "db2": None}))
            for name in ("make_hive", "Account", "TrxDB", "TransactionOutDB", "AuditDB"):
                stack.enter_context(patch.object(job, name))
            stack.enter_context(patch.object(
                job, "MemberDB", return_value=Mock(get_all_accounts=Mock(return_value=[]))))
            stack.enter_context(patch.object(
                job, "TransactionMemoDB", return_value=Mock(get_all=Mock(return_value=rows))))
            stack.enter_context(patch.object(
                job, "ParseAccountHist", return_value=Mock(parse_op=parse_op)))
            stack.enter_context(contextlib.redirect_stdout(out))
            job.main()
        return seen, out.getvalue()

    def test_a_failed_row_counts_toward_the_limit(self):
        # The operator checked only row 101. Row 102 must not be replayed.
        seen, out = self.replay([row(101), row(102)], ["--sender", "alice", "--limit", "1"],
                                fail={101})
        self.assertEqual(seen, [101])
        self.assertIn("processed=0 skipped=0 failed=1", out)

    def test_the_limit_stops_after_a_replayed_row(self):
        seen, out = self.replay([row(101), row(102)], ["--sender", "alice", "--limit", "1"])
        self.assertEqual(seen, [101])
        self.assertIn("processed=1 skipped=0 failed=0", out)

    def test_the_dry_run_and_the_live_run_take_the_same_row(self):
        rows = [row(100, amount=0.001), row(101), row(102)]
        argv = ["--sender", "alice", "--limit", "1"]
        seen, out = self.replay(rows, argv + ["--dry-run"])
        self.assertEqual(seen, [])
        self.assertIn("Would reprocess id=101", out)
        self.assertNotIn("id=102", out)
        self.assertEqual(self.replay(rows, argv)[0], [101])
