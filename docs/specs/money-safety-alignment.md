---
generated_by: claude-opus-5-5
effort: unknown
date: 2026-12-21
---

# Money-safety alignment specification

## 1. Context

[docs/agent/money-safety.md](../agent/money-safety.md) (PR #144) sets the
standard for every job that signs, broadcasts, or moves funds or shares. It
states: "A separate spec brings the existing jobs into line with this file."
This file is that spec.

The rulings of 2026-12-21
([write-ahead-attempt-rows-and-settlement](../agent/memory/write-ahead-attempt-rows-and-settlement.md))
add two duties: every broadcast attempt gets its own row, and a job settles
every PENDING row from chain history. The memory file records that HSBIDAO
issuance does not meet these duties yet.

This spec:

1. numbers the rules of the standard (section 2);
2. records which job meets which rule, with code references (sections 3 and 4);
3. defines one work package per gap, ordered by risk (section 5);
4. lists the questions that block a package (section 6).

Each work package becomes one pull request. A package starts only after the
lead developer answers its blocking questions.

## 2. Rules

| Id | Rule | Source in money-safety.md |
|---|---|---|
| R1 | Insert a PENDING write-ahead row before the job signs. | §1 |
| R2 | Insert one row per broadcast attempt. A retry never reuses a row. | §1 |
| R3 | Keep one ledger row per txid. Never insert a row from chain data to fill a gap. | §1 |
| R4 | Search chain history for each PENDING row, and settle a found row from the chain outcome. | §1 |
| R5 | Mark an unsettled row FAILED once a later row from the same account settles and the row's transaction has expired. | §1 |
| R6 | Mark a row FAILED at once when its recorded error proves that nothing reached the chain. | §1 |
| R7 | A repair script backs up first, offers a dry run, reports zero changes on an applied state, refuses a double apply, asserts the expected count, and verifies afterwards. | §2 |
| R8 | Commit each send as it lands. Never batch the records in memory. | §3 |
| R9 | On start, resume only the work that has no row yet. | §3 |
| R10 | Run one instance of each job. | §3 |
| R11 | Start every operator alert with `ALERT:`. | §4 |
| R12 | A new alert fires when a problem appears or changes, unless a ruling says every cycle. Keep the alert state in the database. | §4 |
| R13 | Derive expected figures at run time. Use no literal targets. | §4 |
| R14 | Give each job a wall-clock deadline that every retry and network call respects. | §4 |
| R15 | Gate a change to how operations become shares by block number or timestamp. | §5 |

## 3. Audit baseline

- Code: branch `feature/money-safety-standard` at `648e67d`, on top of
  `origin/main` `114a9b6`. Line numbers below refer to this commit.
- Tests: `docker compose run --rm app pytest -q` gives 373 passed and 30
  subtests passed (2026-12-21).
- Limits: the audit read code and the schema only. It read no production data.
  Each claim about production values is marked "unverified against prod".

### Jobs in scope

| Short name | Job and code | What it signs or moves |
|---|---|---|
| ISS | `hsbi_token_snapshot.py` (`issue_balance_tokens`, `issue_management_tokens`), `hivesbi/issue.py`, `hivesbi/issuance_log.py` | HSBIDAO `issue` (pik, Pending Balance Conversion, Management) |
| UC | `hivesbi/parse_hist_op.py` `issue_unit_conversion`, run by `hsbi_transfer.py` | HSBIDAO `issue` (Unit Conversion) |
| REF | `hivesbi/parse_hist_op.py` `_refund_excess_transfer`, run by `hsbi_transfer.py` and `hsbi_replay.py` | HBD or HIVE refund transfers from `refund_issuance` (`sbi-tokens` in `config.example.json`) |
| PT | `hivesbi/parse_hist_op.py` `_handle_point_transfer` | Member shares (database only) |
| MEMO | `hsbi_update_member_db.py` `memo_*` functions | 0.001 HIVE memo transfers |
| VOTE | `hsbi_upvote_post_comment.py` | Hive votes |
| CLAIM | `hsbi_claim_rewards.py` | `claim_reward_balance`, then `usp_curation_dividends` and `usp_member_accrual_cutoff` |
| LCV | `hsbi_lassecash_vote.py` | Magi `vsc.call` vote |
| ARB | `hsbi_lassecash_arb.py`, `hivesbi/magi_safety.py` | Magi round trips and exits |
| REPLAY | `hsbi_replay.py` | Calls `parse_op` again: shares, trx rows, UC, REF |
| ONEOFF | `hsbi_build_member_db.py`, `hsbi_reset_rshares.py`, `hsbi_update_curation_rshares.py`, `hsbi_check_member_db.py`, `hsbi_check_promotion_post.py` | Writes to `sbi` |

`hsbi_stream_post_comment.py`, `hsbi_check_delegation.py`,
`hsbi_store_ops_db.py` and `hsbi_manage_accrual.py` load no keys and sign
nothing. They are out of scope for R1 to R6. `hsbi_check_delegation.py`
changes `tokenholders.virtual_tokens` and stays in scope for R15.

## 4. Gap table

Legend: **ok** meets the rule. **gap** fails it (finding id in brackets).
**n/a** does not apply. **?** not decided by the audit.

| Rule | ISS | UC | REF | MEMO | VOTE | CLAIM | LCV | ARB | REPLAY | ONEOFF |
|---|---|---|---|---|---|---|---|---|---|---|
| R1 | ok | ok | gap [F1] | gap [F3] | gap [F5] | gap [F6] | ok | ok | via UC, REF | n/a |
| R2 | ok | ok | gap [F1] | gap [F3] | gap [F5] | gap [F6] | gap [F7] | ok | n/a | n/a |
| R3 | ok | ok | n/a | n/a | n/a | n/a | ok | ok | gap [F8] | ? |
| R4 | gap [F4] | gap [F4] | gap [F1] | gap [F3] | n/a | n/a | ok | ok | n/a | n/a |
| R5 | gap [F4] | gap [F4] | gap [F1] | gap [F3] | n/a | n/a | ok | ok | n/a | n/a |
| R6 | ok | gap [F4] | gap [F1] | gap [F3] | n/a | n/a | ok | ok | n/a | n/a |
| R7 | n/a | n/a | n/a | n/a | n/a | n/a | n/a | n/a | gap [F8] | gap [F9] |
| R8 | ok | ok | gap [F1] | gap [F3] | ok | gap [F6] | ok | ok | ? | ? |
| R9 | ok | ok | gap [F2] | gap [F3] | ok | gap [F6] | ok | ok | gap [F8] | ? |
| R10 | ok | ok | ok | ok | ok | ok | ok | ok | gap [F8] | gap [F9] |
| R11 | ok | ok | gap [F1] | gap [F3] | gap [F5] | gap [F6] | ok | ok | gap [F8] | n/a |
| R12 | Applies to every new alert in section 5. Existing every-cycle alerts follow rulings. | | | | | | | | | |
| R13 | No literal expected figure found in the audited paths. | | | | | | | | | |
| R14 | gap [F10] | gap [F10] | gap [F10] | gap [F10] | gap [F10] | gap [F10] | gap [F10] | gap [F10] | n/a | n/a |
| R15 | n/a | n/a | n/a | n/a | n/a | n/a | n/a | n/a | gap [F8] | n/a |

PT and `hsbi_check_delegation.py` appear only in F2 and F11.

### Findings

**F1. Refunds have no write-ahead row (REF).**
`_refund_excess_transfer` calls `issuer.transfer` at
`hivesbi/parse_hist_op.py:913` with no row before or after. A failed refund
prints `log.warning` and nothing retries it. A refund that lands while the
process dies is not recorded anywhere except the chain. A second processing of
the same op (F2, F8) sends the refund again. No duplicate guard exists, unlike
`has_issuance_for_source` for Unit Conversion.

**F2. A full refund also falls through to enrollment (PT, suspected defect).**
When the sender has no transferable shares, `_handle_point_transfer` refunds
the whole amount (`hivesbi/parse_hist_op.py:694`) and returns `False`
(line 701). `parse_op` then calls `parse_transfer_in_op(op)`
(line 1028) for the same op. If that path enrolls the transfer, the sender
gets the HBD back and the shares as well. Unverified: whether
`parse_transfer_in_op` enrolls such an op. Prove or disprove with a failing
test first (money-safety.md §6).

Related resume gap (R9): `hsbi_transfer.py:126-140` resumes after the index of
the last trx row for the account. An op that writes no trx row is processed
again in the next run, while no later op has written a row.

**F3. Memo transfers have no row and replay all history (MEMO).**
`memo_welcome`, `memo_sponsoring`, `memo_update_shares` and
`memo_sponsoring_update_shares` send 0.001 HIVE at
`hsbi_update_member_db.py:36, 54, 74, 110`. Each cycle the job rebuilds every
member from every `Valid` trx row (line 255 onward) and calls these functions
inside that loop. The member table is written once, at line 552, after the
loop.

- With `update_shares` or `sponsoring_update_shares` enabled, the job sends a
  memo for every historical row of an existing member, every cycle.
- A crash before line 552 leaves a new member out of the table, so the next
  cycle sends the welcome memo again.
- A failed send prints a plain line, not `ALERT:`.

Unverified against prod: which `transfer_memos` rows are enabled, and which
account has `transfer_memo_sender = 1`.

**F4. Issuance holds PENDING rows instead of settling them (ISS, UC).**
`issue_balance_tokens` (line 247) and `issue_management_tokens` (line 305)
write the row first and fail it early on proof (`record_broadcast_error`).
A row with an unproven error stays PENDING until an operator acts. The comment
"THE REMIT" (`hsbi_token_snapshot.py:76`) forbids a chain-history search. The
2026-12-21 rulings require that search (R4) and the late FAILED step (R5).
Unit Conversion keeps every error PENDING, also a proven one
(`hivesbi/parse_hist_op.py:31-49`), because nothing re-issues a FAILED Unit
Conversion.

**F5. Votes have no row and no alert (VOTE).**
`c.upvote` at `hsbi_upvote_post_comment.py:306` and `380` runs in a loop of up
to 5 tries, guarded by `Account(voter).has_voted(c)`. The guard reads the
chain, so a repeat vote on the same post is unlikely. The job writes
`update_last_vote` only after success (lines 329, 413). After 5 failures the
job prints the exception and moves on. No `ALERT:` line marks a post that
missed its vote.

**F6. Reward claims start dividends from process memory (CLAIM).**
`hsbi_claim_rewards.py:89` claims with no row. A repeated claim is harmless,
because a claim takes the balance that is pending at that time. The job calls
`usp_curation_dividends` (line 137) only when `claimed_count > 0` in the same
process. A crash or a procedure error after the claim skips that dividend
batch: the next run claims nothing and does not call the procedure. Errors
print plain lines, not `ALERT:`. Unverified: what `vw_metrics.divs_per`
measures, and therefore what a skipped batch costs members.

**F7. The L-cash vote reuses its row for a retry (LCV).**
A proven non-broadcast returns the row to `QUALIFIED`
(`hsbi_lassecash_vote.py:399`), and so does a PENDING row that history proves
absent (line 158). The next attempt reuses the same `lassecash_votes` row,
which breaks R2. The impact is low: the row keeps the latest error, and the
earlier attempt leaves no record.

**F8. `hsbi_replay.py` applies again without guards (REPLAY).**
A run without `--dry-run` calls `pah.parse_op` (line 227) for each matching
memo. That path adds trx rows again (R3), moves shares again, and sends
refunds again (F1). The dry run prints only "Would reprocess", not the writes
and sends (R7). Nothing refuses a double apply, asserts a count, asks for a
backup, or stops the script while `sbirunner` runs (R10). The script applies
today's point-transfer rules to old ops, with no block gate (R15).

**F9. One-off scripts write without a dry run (ONEOFF).**
`hsbi_build_member_db.py`, `hsbi_reset_rshares.py`,
`hsbi_update_curation_rshares.py`, `hsbi_check_member_db.py` and
`hsbi_check_promotion_post.py` write to `sbi` and have no `--dry-run`
argument. The audit did not read them in full.

**F10. No job has a deadline (all).**
No runner job reads a deadline. `sbirunner.sh` runs the jobs in sequence, so
one slow job delays every later job. The 5 vote retries sleep 6 seconds each,
and HSBIDAO issuance paces at one broadcast per second for up to several
hundred members (cycle-cadence-and-issuance-volume.md).

**F11. Share rule changes have no block gate (PT, `hsbi_check_delegation.py`).**
`_handle_point_transfer` applies its current rules to any op it reads. Normal
runs read only new ops, so the gap matters for REPLAY (F8) and for any future
rule change. Not audited: whether `hsbi_check_delegation.py` gates its
virtual-token rule.

## 5. Work packages

The order follows risk: real funds without a row first, then ledger
settlement, then tooling.

### WP0. Shared helpers (enables WP1 to WP4)

- **Move** `find_in_history`, `HistoryNotCovered`, `tx_expired`,
  `CONFIRM_TIMEOUT`, `TX_EXPIRATION_S`, `BROADCAST_SEARCH_MARGIN` and `utcnow`
  from `hivesbi/lassecash.py` to a new `hivesbi/chain_history.py`.
  `hivesbi/lassecash.py` imports them back, so the LasseCash jobs do not change
  (reuse-helpers-not-copies.md).
- **Add** `alert_stuck_rows(conn, table, statuses, age, label)`, built on
  `alert_stuck_trips` and `alert_stuck_votes`.
- **Add** an `alert_state` table for R12: one row per (job, key) with the last
  alerted value. A helper prints `ALERT:` only when the value changes.
- **Tests:** move the existing history tests; add tests for the alert-state
  helper.

### WP1. Refund write-ahead and the full-refund defect (F1, F2)

1. Write a failing test for F2: a point transfer from a sender with 0 shares.
   Assert the refund, and assert no enrollment row. Stop and ask if the test
   passes.
2. Add table `refund_log`: id, status (PENDING, BROADCAST, CONFIRMED, FAILED),
   source_trx_id, recipient, amount, symbol, sender_account, trx_id,
   error_message, broadcast_at, timestamps. Unique key on
   (source_trx_id, recipient, symbol) for live statuses, enforced by a guard
   query in the same transaction as the insert (as `has_issuance_for_source`).
3. `_refund_excess_transfer` inserts the row, broadcasts, and settles it with
   `issue_trx_id` and `never_reached_chain`.
4. Settle PENDING and BROADCAST rows at the start of `hsbi_transfer.py` with
   `chain_history.find_in_history` on the sender account's `transfer` ops.
5. Print `ALERT:` for a FAILED refund (once, R12) and for a row stuck past 6
   hours (every cycle, live-job-stuck-row-alert.md).
6. Decide (Q1) whether the job retries a FAILED refund in a new row.

- **Tests:** refund once per source op; second processing sends nothing;
  never-reached-chain error makes FAILED; unclear error stays PENDING;
  history search settles both ways.
- **Rollout:** SQL file `sql/<date>_refund_log.sql`; deploy; watch the
  journal for `ALERT:` over one day.

### WP2. Memo transfers (F3)

1. Read prod: `SELECT memo_type, enabled FROM transfer_memos;` and the memo
   sender account. Record the result in a memory file.
2. If every type is disabled, ask (Q2) whether to remove the memo code. Stop
   there if the answer is yes.
3. Otherwise add table `memo_transfer_log` keyed by (memo_type, recipient,
   trx row id). Send a memo only when no live row exists for its key. Insert
   the row before the send and settle it as in WP1.
4. Send each memo once per triggering trx row, never per cycle.
5. Print `ALERT:` for FAILED and stuck rows.

- **Tests:** a second cycle over the same trx rows sends nothing; a crash
  between send and member write does not resend the welcome memo.

### WP3. HSBIDAO issuance settlement (F4)

1. Rewrite "THE REMIT" in `hsbi_token_snapshot.py` to state the 2026-12-21
   rulings.
2. For each PENDING row whose transaction has expired, search the issuer
   account's `custom_json` history (`ssc-mainnet-hive`, action `issue`) from
   `issued_at` less `BROADCAST_SEARCH_MARGIN`. Match on recipient, quantity
   and symbol.
   - Exactly one unmatched candidate: settle SUCCESS with its trx_id, and
     debit the balance in the same transaction (pik, Pending Balance
     Conversion).
   - No candidate, and history covers the window: FAILED.
   - Two or more candidates, or history does not cover the window: keep
     PENDING and print `ALERT:` (Q3).
3. Once a later issuer row settles, mark each earlier unsettled row FAILED
   after its expiration (R5).
4. Never insert a row from chain data (R3, the PR #138 lesson).
5. Unit Conversion (Q4): add a re-issue path for a FAILED Unit Conversion row,
   in a new row with the same `source_trx_id`. Then apply R6 to Unit
   Conversion as to the other rationales.

- **Tests:** each match branch; a SUCCESS settle debits once; a held row
  older than a settled row moves to FAILED; two equal issuances in one window
  stay PENDING; Unit Conversion re-issue writes a new row.
- **Rollout:** shadow mode first: log each settlement decision with no write
  for one week, then compare with operator judgment.

### WP4. Repair-script safety (F8, F9, F11)

1. `hsbi_replay.py`: make the dry run the default; a real run needs `--apply`.
2. The dry run prints each trx row, share change, refund and issuance it would
   write or send.
3. Refuse an op whose `trx_id` already has a trx row; exit non-zero.
4. Take `--expect N`; stop when the planned count differs.
5. Refuse to run while `sbirunner` is active, with `GET_LOCK('hsbi_runner', 0)`
   that the runner jobs also take (lassecash-single-instance.md names
   `GET_LOCK` as the accepted alternative).
6. Print a backup command for the touched tables, and a verification query.
7. Apply the same frame to each ONEOFF script, or move it to an `attic/`
   folder if no one runs it (Q5).
8. R15: add a block gate before the next change to point-transfer or
   delegation rules. Record the current rules' start block in the code.

### WP5. Hive votes (F5)

Recommended: add a light `vote_log` row (authorperm, voter, weight, status,
trx_id) before `c.upvote`, settled by the existing `has_voted` read. Print
`ALERT:` for a post that ends with no vote after 5 tries. Alternative (Q6):
record a documented R1 exemption, with the `has_voted` guard as the reason,
and add only the alert.

### WP6. Reward claims and dividends (F6)

1. Record R1 and R2 as exempt for `claim_reward_balance`, with the reason: a
   repeat claim moves nothing (Q7).
2. Replace `claimed_count > 0` with a database flag: write "claimed, batch
   due" in the claim's transaction, and clear it in the transaction that runs
   `usp_curation_dividends`. The next run then runs a skipped batch.
3. Print `ALERT:` when the procedure fails.
4. First read `vw_metrics` to confirm what `divs_per` measures.

### WP7. L-cash vote attempt rows (F7)

Insert a new attempt row for each broadcast, linked to the candidate row,
instead of returning the candidate row to `QUALIFIED`. This needs a ruling
(Q8), because lassecash-settled-rows-are-terminal.md defines the row's
lifecycle.

### WP8. Job deadlines (F10)

1. Add `hivesbi/deadline.py`: a `Deadline` built from a per-job seconds value
   in `config.json` (`deadlines.<job>`), with `remaining()` and `expired()`.
2. Each signing job checks the deadline before each send and between retries.
   On expiry the job stops sending, settles what it can, prints one line, and
   exits 0.
3. Pass the remaining time as the timeout of network calls where nectar allows
   it.
4. Values per job: Q9.

## 6. Open questions for the lead developer

| Id | Blocks | Question |
|---|---|---|
| Q1 | WP1 | Does the job retry a FAILED refund automatically, in a new row, or does an operator decide? |
| Q2 | WP2 | If every `transfer_memos` type is disabled in prod, may the memo code be removed? |
| Q3 | WP3 | Two equal issuances (same recipient, quantity, window) cannot be told apart on chain. Is "keep PENDING and alert" the right rule? |
| Q4 | WP3 | May a FAILED Unit Conversion be re-issued automatically in a new row with the same `source_trx_id`? |
| Q5 | WP4 | Which ONEOFF scripts are still in use? May unused ones move to `attic/`? |
| Q6 | WP5 | Votes: write-ahead `vote_log` row, or a documented exemption plus an alert? |
| Q7 | WP6 | Is the claim exemption from R1 and R2 accepted? |
| Q8 | WP7 | May the vote job move to one attempt row per broadcast? This changes the 2026-11-19 lifecycle ruling. |
| Q9 | WP8 | What deadline does each job get? A starting proposal: issuance 600 s, votes 600 s, transfer 300 s, every other job 300 s. |

## 7. Out of scope

- The Magi safety rules in `hivesbi/magi_safety.py`. The arbitrage job already
  meets R1 to R11.
- The webserver and API in the separate `hive-sbi-unified` repository.
- BTC, ETH and USDC bridge-out calls (not verified from source).
- A migration framework. Schema changes keep the pattern of `sql/` files plus
  the `docker/mariadb/init/` snapshot.
