---
name: write-ahead-attempt-rows-and-settlement
description: each broadcast attempt gets a new write-ahead row; a job makes a reasonable effort to settle every PENDING row, and marks an unsettled row FAILED once later rows settle; rulings of 2026-12-21
type: project
generated_by: claude-opus-5-5
effort: unknown
date: 2026-12-21
---

The lead developer (josephsavage) ruled on 2026-12-21, during the PR #144 review (findings F2 and F3), how every live job keeps and settles its write-ahead rows:

- **One row per broadcast attempt.** Each attempt to broadcast any transaction inserts a new row. A retry never reuses an earlier row.
- **Settle every PENDING row.** A job makes a reasonable effort to settle each PENDING row from chain history.
- **A row that never reached the chain cannot settle from history.** A transaction that never broadcast, or that the nodes rejected, never appears in chain history.
- **Fail the rows that later rows prove unsettled.** When later rows settle, an earlier row that failed to settle moves to FAILED. It does not stay PENDING, because a PENDING row blocks every later attempt for its intent (for issuance, its recipient and rationale).

**Exceptions (rulings of 2026-12-22):** votes and reward claims need no write-ahead row. An issuance row that matches chain history ambiguously stays PENDING, because it may have landed. See [[money-safety-alignment-rulings]].

**Why:** a PENDING row that can never settle blocks future issuance with no end.

**Supersedes in part:**
- [[live-job-stuck-row-alert]]: "A held issuance blocks a re-issue" by design. A held row now moves to FAILED once later rows settle.
- [[pre-broadcast-error-classification]]: "A permanent lookup error ... The row stays PENDING". A permanent error never broadcasts, so its row moves to FAILED once later rows settle.
- The comment headed THE REMIT in `hsbi_token_snapshot.py`, which keeps settlement from chain history out of issuance.

**Code status on 2026-12-21:** HSBIDAO issuance does not meet these rulings. A row whose error does not prove its fate stays PENDING until an operator settles it. The spec that brings the project into line with `docs/agent/money-safety.md` changes the code. The spec is planned after PR #144 merges.

**How to apply:** for a new live job, insert one row per attempt, search chain history for each PENDING row, and fail an unsettled row once a later row from the same account settles. Do not mark a row FAILED while its transaction can still land (before its expiration time). See [[token-issuance-design-invariants]] and [[lassecash-settled-rows-are-terminal]].
