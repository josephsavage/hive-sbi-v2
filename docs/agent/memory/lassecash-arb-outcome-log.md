---
name: lassecash-arb-outcome-log
description: why lassecash_arb_log records intent against outcome, and why a failed leg does not pause trading; rulings of 2026-12-16 and 2026-12-21
type: project
---

On 2026-12-16 the lead developer (josephsavage) ruled that the LASSECASH arbitrage records each trip's intent (the dry run) against its outcome (the account's balances when the trip settles), and flags whether a worse outcome came from someone trading ahead of the trip (`front_run`, or `sandwich` when the same account traded back after it).

He also ruled that a failed leg does **not** pause trading, because the account already holds both HBD and LASSECASH. The log records which legs failed (`failed_legs`: `none`, `buy`, `sell`, `both`) so one-sided failures can be counted if they turn out more common than expected.

The one pause in the job is after two `front_run` or `sandwich` flags in a row (one cycle). The run that pauses writes a `PAUSED` row, and that row ends the streak, so the next run trades again. That pause was proposed in the plan, not asked for; revisit it if it skips good trips.

On 2026-12-21, during the PR #143 review (question Q1), the lead developer ruled on a trip that Magi gives no verdict for within `CONFIRM_TIMEOUT` (30 minutes): the balances settle it, but a balance change that shows both legs landed confirms the trip only when it matches the intent within the outcome tolerance (`matches_intent`: 1 milli-HBD on the HBD out, 1 base unit on the LASSECASH mid). Any other such change makes the row `FAILED` with `failed_legs = 'both'` and the `unexplained` flag. A curation claim or an exit's pool proceeds can raise the balances inside the settle window, and that rise must not read as a landed trip. The cost: a trip that did land at a price other than the dry run's, with no Magi verdict, is recorded as FAILED; `balances_after` and the note keep the evidence.

**Why:** a dry run and the real transaction see different pool states when another swap lands first. The log is how that cost is measured.

**How to apply:** query `lassecash_arb_log` by `outcome_flag` and `failed_legs`. Whether Magi runs the three calls of one transaction all-or-nothing is not verified (2026-12-16): a `buy` or `sell` value in `failed_legs` answers it. See [[lassecash-arb-sizing-rulings]].
