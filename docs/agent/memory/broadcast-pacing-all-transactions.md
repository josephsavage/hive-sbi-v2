---
name: broadcast-pacing-all-transactions
description: ruling of 2026-12-22 that every transaction of every job, not only HSBIDAO issuance, goes out at most once per second per account
type: project
generated_by: claude-opus-5-6
effort: unknown
date: 2026-12-22
---

The lead developer (josephsavage) ruled on 2026-12-22, in answer to the third review of PR #146: "all transactions needs subject to the broadcast 1 per second limit we previously imposed".

`make_hive` in `hivesbi/settings.py` installs the limit on every Hive client (`pace_broadcasts` in `hivesbi/pacing.py`, on `Hive.finalizeOp`). The limit counts per account: 1 second between broadcast starts, and 6 seconds after a block-limit rejection. Transfers, votes, replies, reward claims, Hive Engine operations and Magi calls all pass through it. A transaction that holds several operations, such as an arbitrage round trip, counts as one broadcast.

**Why:** Hive rejects the 6th `custom_json` of one account in a 3-second block. Before the ruling, only HSBIDAO issuance was paced, so an exit of seven Magi pools could lose two removals for a cycle.

**How to apply:** build every Hive client with `make_hive`. Do not add a second throttle in a job, because each broadcast then waits twice. `tests/test_pacing.py` fails when a module builds a `Hive` client another way. The pacing state is process memory, so it relies on one runner instance ([[lassecash-single-instance]]). The issuance guarantee in [[token-issuance-design-invariants]] depends on the same limit.
