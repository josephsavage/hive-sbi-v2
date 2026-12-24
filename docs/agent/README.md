# Agent docs

CLAUDE.md points here. This directory holds working knowledge that the code, CHANGES.md and git history do not record:

- [money-safety.md](money-safety.md) is the standard for code that signs or broadcasts, moves funds or shares, or runs in `sbirunner.sh`: write-ahead rows, dry runs, crash recovery, `ALERT:` checks, rule changes gated by block, and the debugging loop.
- [../magi_ops.md](../magi_ops.md) is the operator page for the Magi and LasseCash settings: what each setting controls, the trip conditions, and what the jobs do on chain under each value.
- [../replay_memos.md](../replay_memos.md) is the operator page for `hsbi_replay.py`, the only script that anyone runs by hand: how to correct a row in `transaction_memo` and process it again.
- [../Pending_Items.md](../Pending_Items.md) lists work that the lead developer deferred, with what starts each item.
- [tests.md](tests.md) is the test index. It has one row per test file: what the file covers, and whether it needs MariaDB.
- [memory/](memory/) is the project memory. It has one file per project fact: a design invariant, a measured volume, or an environment quirk. Each file states why the fact matters and how to apply it.

## Memory index

- [Token issuance design invariants](memory/token-issuance-design-invariants.md): valid issuance rationales, the one-issuance-per-second guarantee, and the PR #138/#139 history.
- [Cycle cadence and issuance volume](memory/cycle-cadence-and-issuance-volume.md): the 144-minute and high-VP (about 15-minute) cycle regimes and the measured issuance peaks.
- [nectar fails in a fresh container](memory/nectar-fresh-container-config-store.md): the `Hive()` sqlite error in a new local app container, and how to seed the node key.
- [L-cash: Hive-voted posts first](memory/lassecash-hive-voted-priority.md): the 2026-10-25 ruling that orders the L-cash candidate queue.
- [L-cash: RC capacity is operator-managed](memory/lassecash-rc-capacity-operator-managed.md): `sbi-tokens` RC is shared with manual Magi calls; the operator adds HBD, and the job keeps no reserve.
- [L-cash: 30-day volume and weight thresholds](memory/lassecash-30-day-volume.md): why weights stay 100 up to 42 viral or 10 deep votes, and when to revisit the weight and the backfill cap.
- [L-cash: one instance at a time](memory/lassecash-single-instance.md): the 2026-10-27 and 2026-12-18 rulings that the vote job and the arbitrage job run only from `sbirunner.sh`, and why their write-aheads depend on that.
- [Live jobs: ALERT on a stuck write-ahead row](memory/live-job-stuck-row-alert.md): the 2026-10-27 ruling that a live job prints `ALERT:` for a row stuck past its age.
- [Broadcast pacing: every transaction](memory/broadcast-pacing-all-transactions.md): the 2026-12-22 ruling that every transaction goes out at most once per second per account, installed by `make_hive`.
- [Issuance: pre-broadcast error classification](memory/pre-broadcast-error-classification.md): the 2026-12-02 ruling that only a transient lookup error fails an issuance row; a permanent one stays PENDING and alerts.
- [Write-ahead rows: one per attempt, settle or fail](memory/write-ahead-attempt-rows-and-settlement.md): the 2026-12-21 rulings that each broadcast attempt gets a new row, that a job makes a reasonable effort to settle every PENDING row from chain history, and that an unsettled row moves to FAILED once later rows settle; supersedes parts of the stuck-row and pre-broadcast rulings.
- [Money-safety spec: rulings](memory/money-safety-alignment-rulings.md): the 2026-12-22 rulings that no HBD transfer is an enrollment, that an operator pays large refunds by hand, that votes and reward claims need no write-ahead row, that automatic refund and Unit Conversion retries need a proven failure, that an ambiguous issuance stays PENDING, and that only `hsbi_replay.py` is run by hand.
- [L-cash: settled rows are terminal](memory/lassecash-settled-rows-are-terminal.md): the 2026-11-19 rulings that the job never retries a FAILED vote and never reclassifies an IGNORED post.
- [L-cash: payout and claim lifecycle](memory/lassecash-claim-lifecycle.md): the contract's `payout`/`claim_curation` facts, and the 2026-10-27 ruling that a follow-up PR adds them without `settle_pending`.
- [LASSECASH arbitrage: sizing rulings](memory/lassecash-arb-sizing-rulings.md): the 2026-12-16 rulings on the 1% average slippage cap, the 0.001 HBD floor, one trip per cycle and the 100 HBD reserve.
- [LASSECASH arbitrage: outcome log](memory/lassecash-arb-outcome-log.md): the 2026-12-16 rulings that the log compares intent with outcome and flags front runs, and that a failed leg does not pause trading; the 2026-12-21 ruling that a trip with no Magi verdict is CONFIRMED only when its balance change matches the intent within tolerance.
- [Magi safety check: rulings](memory/magi-safety-rulings.md): the 2026-12-16 rulings on checking Magi every cycle, the risk check that may only add safety, free pool pulls on any risk sign, and the 100 HBD bar for leaving Magi with a bridge fee; the 2026-12-18 ruling that a contract-upgrade stop ends 24 hours after the upgrade lands, while a consensus upgrade or a risk-list release stays stopped until an operator clears it; the 2026-12-21 rulings that held stop and exit levels and FAILED live exits print `ALERT:` every cycle, that pool exits are a hierarchy (one pool's upgrade empties that pool, a router or contract-execution change empties every pool with LP, as `exit_all_pools`), that the pools come from the account's deposits on chain, and that the LasseCash core pool is never exited; the 2026-12-22 rulings that a dropped deposit contract is read again at each 24-hour scan, and that a missing contract record is a failed read that pauses; the 2026-12-24 rulings that the RC-short alert repeats every cycle, that HBD leaves last on a full exit but before the 48-hour or 1-hour window ends, that a pool or router change never becomes a `full_exit`, that an update of a wallet contract does when it is not clearly safe, and that a node release on the code that secures HIVE and HBD does when nobody can assess it.
- [Reuse helpers, do not copy them](memory/reuse-helpers-not-copies.md): the 2026-12-21 ruling that a second job imports an existing helper from `hivesbi/`, and that an overlapping `MagiClient` read is built on the general one.

## Rules

- Add a row to tests.md when you add a test file.
- Write one fact per memory file, with the frontmatter that the existing files use. Add one line for the file to the memory index above.
- Update or delete a memory file when its fact changes. Keep one file per fact.
- Do not record what the code, CLAUDE.md, CHANGES.md or git history already records.
- Write absolute dates, not relative dates.
