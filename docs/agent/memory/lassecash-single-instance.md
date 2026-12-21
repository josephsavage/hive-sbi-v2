---
name: lassecash-single-instance
description: hsbi_lassecash_vote.py and hsbi_lassecash_arb.py run only from sbirunner.sh, one instance at a time; rulings of 2026-10-27 and 2026-12-18
type: project
---

`hsbi_lassecash_vote.py` runs only from `sbirunner.sh`, one instance at a time. The lead developer (josephsavage) ruled on 2026-10-27, during the PR #141 review, that nobody runs the job by hand while the runner loops.

On 2026-12-18, during the PR #143 review (question Q2), he extended the ruling to `hsbi_lassecash_arb.py`. He chose this ruling over a database lock (`GET_LOCK`).

The write-ahead in `cast_votes` is a plain `UPDATE ... WHERE id = %s`. It does not claim the row with `AND status = 'QUALIFIED'` and a rowcount check, and the job takes no lock.

The arbitrage job has the same shape. `trade()` reads `unsettled_trip_count` and inserts the PENDING trip in separate transactions, with no lock and no compare-and-set. `magi_safety.run_exits` reads the in-flight exits and inserts the PENDING exit row the same way.

**Why:** two concurrent vote instances can read the same QUALIFIED row, and both see no unsettled vote. Both then broadcast a vote call on one post. The second call replaces the weight, spends vote power again and reserves a second `rc_limit` for 5 days. Two concurrent arbitrage instances with `lassecash_arb.broadcast` on can both see no unsettled trip and send two trips on one quote. With `magi_safety.act` on, they can both send the same exit step. One instance at a time prevents these races.

**How to apply:**
- Do not run `hsbi_lassecash_vote.py` or `hsbi_lassecash_arb.py` by hand while `sbirunner` runs, also not at a deploy step.
- These commands sign nothing and return before any phase, so they can run while the runner loops: the vote job's `--backfill`, and the arbitrage job's `--accept-baseline`, `--clear-stop` and `--disable-trading`.
- If a second instance becomes necessary, first make each write-ahead a compare-and-set (for the vote job, `WHERE id = %s AND status = 'QUALIFIED'`, and broadcast only on rowcount 1), or take a job lock such as `GET_LOCK('hsbi_lassecash_arb', 0)`.

See [[lassecash-hive-voted-priority]] and [[magi-safety-rulings]].
