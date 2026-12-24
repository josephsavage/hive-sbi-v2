"""Tests for hivesbi/pacing.py: every transaction of every job goes out at most
once per second per account (ruling of 2026-12-22).

The interval and the hold-off themselves are pinned in
tests/test_virtual_tokens.py (BroadcastThrottleTests). These tests pin the
reach: make_hive paces the client, each nectar call that the jobs use
broadcasts through finalizeOp, and no job builds a client another way.
"""

import inspect
import re
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from hivesbi import pacing

ROOT = Path(__file__).resolve().parent.parent


class PaceBroadcastsTests(unittest.TestCase):
    def setUp(self):
        for state in (pacing._last_broadcast_started, pacing._hold_off_until):
            patcher = patch.dict(state, clear=True)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.clock = [500.0]
        self.sleeps = []

        def sleep(seconds):
            self.sleeps.append(round(seconds, 3))
            self.clock[0] += seconds

        for name, value in (("monotonic", lambda: self.clock[0]), ("sleep", sleep)):
            patcher = patch.object(pacing.time, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def client(self, **kwargs):
        raw = Mock(return_value={"trx_id": "t1"}, **kwargs)
        hive = Mock()
        hive.finalizeOp = raw
        return pacing.pace_broadcasts(hive), raw

    def test_the_interval_is_per_account_across_clients(self):
        # nectar passes an account name or an Account, which is a dict.
        first, raw = self.client()
        second, _ = self.client()
        self.assertEqual(first.finalizeOp(["op"], "alice", "active", x=1), {"trx_id": "t1"})
        raw.assert_called_once_with(["op"], "alice", "active", x=1)
        second.finalizeOp(["op"], {"name": "alice"}, "posting")
        self.assertEqual(self.sleeps, [1.0])
        second.finalizeOp(["op"], "bob", "posting")
        self.assertEqual(self.sleeps, [1.0])

    def test_a_block_limit_rejection_holds_the_account_off(self):
        error = RuntimeError("HIVE_CUSTOM_OP_BLOCK_LIMIT: already submitted 5")
        hive, raw = self.client(side_effect=error)
        with self.assertRaises(RuntimeError) as caught:
            hive.finalizeOp(["op"], "alice", "active")
        self.assertIs(caught.exception, error)
        raw.side_effect = None
        hive.finalizeOp(["op"], "alice", "active")
        self.assertEqual(self.sleeps, [pacing.BLOCK_LIMIT_HOLD_OFF])

    def test_another_error_sets_no_hold_off(self):
        hive, _ = self.client(side_effect=TimeoutError("read timed out"))
        with self.assertRaises(TimeoutError):
            hive.finalizeOp(["op"], "alice", "active")
        self.assertEqual(pacing._hold_off_until, {})


class ReachTests(unittest.TestCase):
    def test_make_hive_returns_a_paced_client(self):
        from hivesbi import settings

        raw = Mock(return_value={"trx_id": "t1"})
        fake = Mock()
        fake.finalizeOp = raw
        with patch.object(settings, "Hive", return_value=fake), \
                patch.object(settings, "make_nodes"), \
                patch.object(pacing, "throttle_broadcast") as throttle:
            hive = settings.make_hive({})
            hive.finalizeOp(["op"], "alice", "active")
        throttle.assert_called_once_with("alice")
        raw.assert_called_once()

    def test_every_nectar_call_the_jobs_use_broadcasts_through_finalize_op(self):
        # A nectar version that broadcasts another way would pass the gate by.
        from nectar.account import Account
        from nectar.blockchaininstance import BlockChainInstance

        for method in (Account.transfer, Account.claim_reward_balance, BlockChainInstance.vote,
                       BlockChainInstance.post, BlockChainInstance.custom_json):
            with self.subTest(method=method.__qualname__):
                source = inspect.getsource(method)
                self.assertRegex(source, r"\.finalizeOp\(")
                self.assertNotIn(".broadcast(", source)

    def test_only_make_hive_builds_a_hive_client(self):
        pattern = re.compile(r"^[^#\n]*(?<![\w.])(?:Hive|TransactionBuilder)\(", re.M)
        found = [path.name
                 for path in [*ROOT.glob("*.py"), *(ROOT / "hivesbi").glob("*.py")]
                 if pattern.search(path.read_text(encoding="utf-8"))]
        self.assertEqual(found, ["settings.py"])
