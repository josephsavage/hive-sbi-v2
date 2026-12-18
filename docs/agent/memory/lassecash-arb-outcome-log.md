---
name: lassecash-arb-outcome-log
description: why lassecash_arb_log records intent against outcome, and why a failed leg does not pause trading; rulings of 2026-12-16
type: project
---

On 2026-12-16 the lead developer (josephsavage) ruled that the LASSECASH arbitrage records each trip's intent (the dry run) against its outcome (the account's balances when the trip settles), and flags whether a worse outcome came from someone trading ahead of the trip (`front_run`, or `sandwich` when the same account traded back after it).

He also ruled that a failed leg does **not** pause trading, because the account already holds both HBD and LASSECASH. The log records which legs failed (`failed_legs`: `none`, `buy`, `sell`, `both`) so one-sided failures can be counted if they turn out more common than expected.

The one pause in the job is after two `front_run` or `sandwich` flags in a row (one cycle). The run that pauses writes a `PAUSED` row, and that row ends the streak, so the next run trades again. That pause was proposed in the plan, not asked for; revisit it if it skips good trips.

**Why:** a dry run and the real transaction see different pool states when another swap lands first. The log is how that cost is measured.

**How to apply:** query `lassecash_arb_log` by `outcome_flag` and `failed_legs`. Whether Magi runs the three calls of one transaction all-or-nothing is not verified (2026-12-16): a `buy` or `sell` value in `failed_legs` answers it. See [[lassecash-arb-sizing-rulings]].
