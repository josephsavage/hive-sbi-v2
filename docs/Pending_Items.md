---
generated_by: claude-opus-5-6
effort: unknown
date: 2026-12-22
---

# Pending items

Work that the lead developer deferred. Each entry states why it waits and what
starts it. Delete an entry when the work lands or is dropped.

| Item | Why it waits | What starts it |
|---|---|---|
| **Memo transfers: rebuild or remove** (`memo_*` functions in `hsbi_update_member_db.py`) | No `transfer_memos` type is enabled. Only the welcome memo ever worked correctly (lead developer, 2026-12-22). The other types would send a memo for every historical row in every cycle. | A decision to use member memos again, or to remove the code. Do not enable a type before the rebuild. See F3 and WP2 in [the money-safety spec](specs/money-safety-alignment.md). |
| **Hive votes: alert for a missed vote** (`hsbi_upvote_post_comment.py`) | The lead developer ruled on 2026-12-22 that no change to votes goes in this release. A post that gets no vote after 5 tries prints no `ALERT:` line. | A later release that changes the vote job. See F5 and WP5. |
| **L-cash votes: one row per attempt** (`hsbi_lassecash_vote.py`) | Approved on 2026-12-22 at low priority, but not in this release. | A later release that changes the vote job. See F7 and WP7. |
| **Vote jobs: 600 s deadline** | Same ruling. The value is set. | A later release that changes the vote jobs. See WP8. |
