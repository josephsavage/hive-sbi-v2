---
name: reuse-helpers-not-copies
description: a new job imports an existing helper from hivesbi/ instead of copying it; ruling of 2026-12-21
type: project
---

On 2026-12-21, during the second PR #143 review (finding F4), the lead developer (josephsavage) approved the refactor that removed the arbitrage job's copies of the vote job's history helpers, and ruled: "we should be reusing helpers, not copying them".

- A helper that a second job needs moves into a `hivesbi/` module, and both jobs import it. The LASSECASH history proof (`find_in_history` and its helpers) and the settlement timing constants live in `hivesbi/lassecash.py`.
- A new `MagiClient` read that overlaps an existing one becomes the general read, and the existing method calls it and keeps its return shape (`simulate_call` on `simulate_calls`, `transaction_verdict` on `transaction_status`, `contract_vote_calls` on `contract_calls`, `account_hbd` on `account_balances`).

**Why:** two copies drift. A later fix to one copy makes two live jobs settle or fail write-ahead rows on different grounds for the same chain data.

**How to apply:** before writing a helper in a new job or module, search `hivesbi/` and the other `hsbi_*.py` jobs for one that does the same work, and import it. When the existing helper lives in a job file, move it into `hivesbi/` in the same change. CLAUDE.md "Ask before refactoring" still applies when the move edits a live job beyond its imports. `tests/test_lassecash.py` `test_both_lassecash_jobs_share_one_history_proof` checks the LASSECASH case. See [[live-job-stuck-row-alert]].
