---
name: pre-broadcast-error-classification
description: Only a transient lookup error before custom_json fails an issuance row; a permanent or unknown one stays PENDING and alerts; ruling of 2026-12-02
type: project
---

An HSBIDAO issuance can fail in a lookup before `custom_json`, so no operation is signed. The lead developer (josephsavage) ruled on 2026-12-02, during the PR #142 review, how such a row settles:

- A transient lookup error fails the row. `TokenIssuer` raises `NotBroadcastError` with the `HSBI_NEVER_BROADCAST: ` prefix, `record_broadcast_error` marks the row FAILURE, and the next cycle re-issues it. Transient errors are transport errors, retry exhaustion, and the "Not Extended" and "Expected JSON!" reply-format faults.
- A permanent lookup error passes unchanged. Examples are `MaxSupplyReached`, `TokenIssueNotPermitted` and `AccountDoesNotExistsException`. The row stays PENDING, and `warn_stuck_pending` prints `ALERT:` after 6 hours.
- An unknown error class counts as permanent.

`hivesbi.issue.is_transient_lookup_error` holds the class list.

**Why:** a permanent error does not clear on retry. As a FAILURE, it would add one silent row for every member in every cycle, up to about 766 rows per cycle in the high-VP regime. Both outcomes are safe for the ledger, because no operation was signed. The classification decides only between a silent retry and an operator alert.

**How to apply:** when a new nectarengine or hive-nectar version adds an error class, add it to the transient list only if a retry in the next cycle can clear it. Never add an error that can be raised at or after `custom_json`. See [[token-issuance-design-invariants]] and [[live-job-stuck-row-alert]].

**Superseded in part on 2026-12-21:** a row with a permanent error never broadcast, so no history search settles it. Once later rows from the same account settle, the row moves to FAILED and does not stay PENDING. The transient rule stands. The code does not meet the new ruling yet. See [[write-ahead-attempt-rows-and-settlement]].
