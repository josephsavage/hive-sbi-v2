---
generated_by: claude-opus-5-5
effort: unknown
date: 2026-12-16
---

# Money safety

CLAUDE.md points here. Read this before you write or change code that signs or
broadcasts an operation (a transfer, a vote, a token issue, a reward claim, a
`custom_json`), moves funds or shares, or changes a job in `sbirunner.sh`.

These jobs run unattended in a loop under systemd, with live keys. A mistake is
paid in HIVE, HBD or HSBIDAO and usually cannot be undone, so the bar is higher
than for ordinary code. Where a memory file already records a ruling, the
ruling wins; this file links to it.

## 1. Broadcasting: at most once, provably

- **Write the row before you sign.** A live job inserts a PENDING write-ahead
  row, then broadcasts, then settles the row. This is how `token_issuance_log`
  and the L-cash vote job work today. Never add a broadcast that has no row
  first. See [token-issuance-design-invariants](memory/token-issuance-design-invariants.md).
- **Key each row on the intent, not the attempt.** The same logical send must
  map to the same row on every retry. Store the txid on the row once it is
  known, and match chain to database by txid wherever you have one.
- **One ledger row per txid.** Never insert a row from chain data to fill a
  gap; that is how PR #138 created duplicates.
- **Classify errors by whether anything was signed.** Only an error that
  provably happened before the broadcast may fail a row and retry. Anything
  else stays PENDING and alerts. See
  [pre-broadcast-error-classification](memory/pre-broadcast-error-classification.md).
- **Verify on chain afterwards.** A sent row is a claim until the chain (or a
  check job) shows the operation.

## 2. One-off and repair scripts

Applies to any script that writes to `sbi`, issues tokens or broadcasts, such
as `hsbi_replay.py` or a new backfill.

1. **Back up first.** Dump the tables the script touches before the first real
   run on prod, and say where the dump is.
2. **Dry run by default**, or at least offer `--dry-run` as `hsbi_replay.py`
   does. The dry run prints exactly what the real run would write or send.
3. **A dry run on an already-applied state reports zero changes.** Test this.
   If a second dry run still proposes work, the script is not idempotent.
4. **Refuse a double apply loudly.** If the work is already done, exit
   non-zero and say so.
5. **Assert the expected count** of rows or sends before writing; stop if it
   differs from the dry run.
6. **Verify afterwards** against the chain or the database, not the script's
   own log. Report one fact the operator can check.

## 3. Surviving a crash mid-cycle

`sbirunner.sh` restarts the whole pipeline after a crash or redeploy, so every
live job runs again from the top.

- **Record each send as it lands**, one committed row at a time. Never collect
  a batch in memory and write it at the end.
- **Resume only the gap.** On start, read the rows already written (and, for
  PENDING rows, what the chain shows) and continue from there.
- **Run one instance.** The write-ahead pattern assumes a single runner. See
  [lassecash-single-instance](memory/lassecash-single-instance.md).

## 4. Checks and alerts

- **Two outcomes:** a routine line, or a line that starts with `ALERT:`. That
  prefix is the one string the operator searches for. See
  [live-job-stuck-row-alert](memory/live-job-stuck-row-alert.md); stuck
  write-ahead rows keep alerting every cycle as ruled there.
- **For any other new check, alert on a new problem, not a standing one.**
  Stay quiet until the problem changes or clears, or the alert gets ignored.
- **No hardcoded expected figures.** Derive the expected value from the
  database or chain at run time. A literal target goes stale silently.
- **Stop before the cycle is due.** The runner is sequential, so one job that
  hangs stalls every job after it. Give each job a wall-clock deadline that
  every retry and network call respects, and exit cleanly when it passes.

## 5. Changing how operations become shares

`hsbi_transfer.py` and the member jobs turn stored operations from
`sbi_steem_ops` into shares and balances, and `hsbi_replay.py` reprocesses
them. A rule change can silently rewrite history when old operations are
processed again.

- **Gate a rule change by block number** (or timestamp, where the code already
  keys on one). Operations before the switch keep the old rule; operations
  after it get the new one.
- **Test both sides of the switch** with an operation just before and just
  after it.
- **A test that pins a replay result is never edited to make a change pass.**
  If its expected value has to change, stop and ask the lead developer.

## 6. Debugging

1. **Reproduce first** with a fast failing test in `tests/`, run in the app
   container. If it does not fail, you have not found the bug.
2. **List 3 to 5 hypotheses**, each with the observation that would disprove
   it. Test the cheapest first.
3. **Tag temporary debug output** with one unique prefix so it all comes out
   in one search before the PR.
4. **Keep the failing test** as the regression test, and add its row to
   [tests.md](tests.md).
