---
name: money-safety-alignment-rulings
description: rulings of 2026-12-22 on the money-safety spec, covering HBD as unit transfers only, refund and Unit Conversion retries, equal issuances, vote and claim exemptions, unused scripts, job deadlines
type: project
generated_by: claude-opus-5-6
effort: unknown
date: 2026-12-22
---

The lead developer (josephsavage) answered questions Q1 to Q10 of [the money-safety spec](../../specs/money-safety-alignment.md) on 2026-12-22. Section 6 of the spec holds the full table. These rulings change what a new job or a review must accept:

- **No HBD transfer is an enrollment.** HBD is only a unit transfer request (1 unit per 0.001 HBD). The job moves the units that the sender's shares cover and refunds the rest. The code still enrolls some HBD transfers until work package 1 lands.
- **An operator pays most refunds by hand.** The refund account does not hold enough HBD for most refund sizes, so a large refund fails.
- **Votes and reward claims need no write-ahead row.** A vote moves no money, and a repeat claim moves nothing extra. No change to how votes go out belongs in the current release.
- **Automatic retries need proof.** A job retries a refund or a Unit Conversion only from a row that is proven FAILED, in a new row. A refund stops after 3 attempts and prints `ALERT:`.
- **An ambiguous issuance stays PENDING.** Equal issuances whose chain matches differ in number are never marked FAILED by a later settlement. When the numbers are equal, settle them all.
- **Nobody runs a script by hand except `hsbi_replay.py`** ([replay_memos.md](../../replay_memos.md)). Unused scripts may move to `attic/`.
- **No `transfer_memos` type is enabled**, and only the welcome memo ever worked correctly. Do not enable a type before the module is rebuilt ([Pending_Items.md](../../Pending_Items.md)).

**Why:** "votes are not a money-transaction and a write-ahead rows adds additional complexity for little added value".

**How to apply:** do not report a missing write-ahead row for votes or claims as a finding. Report any path that enrolls HBD as a defect, and gate the fix by block number so that a replay keeps old enrollments. See [[write-ahead-attempt-rows-and-settlement]].
