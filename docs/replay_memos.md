---
generated_by: claude-opus-5-6
effort: unknown
date: 2026-12-22
---

# Replay a transfer memo by hand

This page is for the operator. It explains how to correct a transfer that
landed in `transaction_memo` and process it again with `hsbi_replay.py`. This
is the only script that anyone runs by hand (ruling of 2026-12-22).

**The script is live.** Without `--dry-run` it moves shares, issues HSBIDAO and
sends HBD refunds. It has no protection against a second replay of the same
row. The steps below replace that protection until work package 4 of the
[money-safety spec](specs/money-safety-alignment.md) adds it.

This page comes from the code. Nobody has tested its commands in production.

## Which transfers land in `transaction_memo`

`hsbi_transfer.py` writes a row when all of these are true:

- The amount is under 1 HBD or 1 HIVE.
- The memo is not empty.
- The transfer was not completed as a unit transfer. Common causes: the memo
  names no member, the name is misspelled, or the sender is not a member.

A transfer of 1 HBD or more never lands there today. This script cannot
correct it. An HBD transfer must never enroll (ruling of 2026-12-22), but the
code still enrolls some transfers of 1 HBD or more until work package 1 lands.

## What a replay does

The script passes the row through the normal transfer code with the memo as it
now stands in the table. For an HBD row to `steembasicincome`:

| Case | Result |
|---|---|
| The sender's shares cover the units | The units move to the nominee. 0.001 HBD is 1 unit. |
| The nominee is `sbi-tokens` | The units also leave as HSBIDAO, issued to the sender. |
| The sender's shares cover only some units | The covered units move. The rest goes back to the sender in HBD. |
| The sender has 0 shares | The whole amount goes back to the sender in HBD. No shares move, and the script writes a second `transaction_memo` row. |
| The memo still names no member | Nothing moves. The script writes a second `transaction_memo` row. |

Refunds leave from the `refund_issuance` account in `config.json`. That
account does not hold enough HBD for most refund sizes. A refund that fails
prints `Failed to refund` and nothing retries it. Pay it by hand.

## Before you start

1. **Find the row.**

   ```sql
   SELECT id, `index`, sender, `to`, memo, amount, amount_symbol, timestamp
   FROM transaction_memo
   WHERE sender = '<sender>' AND `to` = 'steembasicincome'
   ORDER BY id DESC LIMIT 20;
   ```

   One transfer can have several rows. Until a later transfer writes a `trx`
   row, the runner reads the transfer again each cycle and can insert another
   copy. List every copy by the `index` from the search:

   ```sql
   SELECT id, memo, amount, amount_symbol, timestamp
   FROM transaction_memo
   WHERE `index` = <index> AND sender = '<sender>' AND `to` = 'steembasicincome'
   ORDER BY id;
   ```

   The copies must have the same amount and timestamp. Stop if they differ.
   Note the oldest `id`, which is the first row. You keep that row.

2. **Check that nobody has settled the transfer.** Stop if you find any of
   these:
   - A refund to the sender after the transfer. Search the Hive history of
     the `refund_issuance` account for a memo that starts with `Refund:`. The
     job refunds a sender with 0 shares and still leaves the row here.
   - A `trx` row for the same transfer:

     ```sql
     SELECT * FROM trx WHERE source = 'steembasicincome' AND `index` = <index>;
     ```

   - A Unit Conversion for the sender near that time:

     ```sql
     SELECT id, status, units, issued_at FROM token_issuance_log
     WHERE recipient = '<sender>' AND rationale = 'Unit Conversion'
     ORDER BY id DESC LIMIT 10;
     ```

3. **Check the names.** The sender and the nominee must both be members:

   ```sql
   SELECT account, shares FROM member WHERE account IN ('<sender>', '<nominee>');
   ```

4. **Check the row type.** Replay HBD rows to `steembasicincome` only. The
   script uses a wrong rate for HIVE rows, so they move almost nothing. A row
   to another SBI account gets no unit handling.

## Replay one row

1. **Stop the runner.** The runner and the script both write the `member`
   table.

   ```bash
   systemctl stop sbirunner
   ```

2. **Back up the tables that the script writes.**

   ```bash
   mysqldump sbi member trx transaction_memo token_issuance_log audit_trail \
     > /root/replay-backup-$(date +%Y%m%d-%H%M).sql
   ```

3. **Delete the other copies.** List the copies again first, because the
   runner can add one until you stop it. Skip this step when the transfer has
   one row. The number of deleted rows must be one less than the number of
   rows in the list.

   ```sql
   DELETE FROM transaction_memo
   WHERE `index` = <index> AND sender = '<sender>' AND `to` = 'steembasicincome'
     AND id <> <oldest id>;
   ```

4. **Correct the memo.** Use the oldest `id`. Write the nominee as the only
   name.

   ```sql
   UPDATE transaction_memo SET memo = '@<nominee>' WHERE id = <oldest id>;
   ```

5. **Run the dry run.** Set `--since-days` to the smallest number that still
   covers the row. The script reads rows in `id` order, so `--limit 1` takes
   the oldest row that matches.

   ```bash
   cd /root/steembasicincome
   python3 hsbi_replay.py --sender <sender> --since-days <days> --limit 1 --dry-run
   ```

   The output must show one `[DryRun] Would reprocess` line with your `id`.
   Stop if it shows another `id`: that row belongs to an older transfer of the
   same sender. Use a smaller `--since-days` that leaves the older row out. If
   none does, settle the older transfer first.

   The dry run does not show share moves, token issues or refunds. Work those
   out from the table above.

6. **Run the replay.** Use the same command without `--dry-run`. Run it once.

   ```bash
   python3 hsbi_replay.py --sender <sender> --since-days <days> --limit 1
   ```

7. **Read the summary line.** It must show `processed=1` and `failed=0`. A
   failed row counts toward `--limit`, so the script never goes on to another
   row.

   Stop when it shows `failed=1`. The error can come after the shares moved,
   the tokens went out or the refund went out. Do the checks in the next step
   before you run anything again. If any of them shows a change, do not replay
   the row. Finish the missing part by hand, or restore the backup only when
   no token and no refund went out.

8. **Verify in the database, not from the script output.**
   - `trx` holds a row with the transfer's `index`, `share_type` `Transfer`
     and a negative `shares` value.
   - For the nominee `sbi-tokens`, `token_issuance_log` holds one new
     `SUCCESS` row. A `PENDING` row means that the result is not known. Do not
     run the replay again.
   - For a refund, the Hive history of the `refund_issuance` account shows it.
     If the refund failed, pay it by hand.

9. **Delete every row of the transfer after you verify the result.** The
   script leaves the row, and a later run that covers it moves the shares,
   issues the tokens or sends the refund again. The replay can also write a
   second row with the same `index`.

   ```sql
   DELETE FROM transaction_memo
   WHERE `index` = <index> AND sender = '<sender>' AND `to` = 'steembasicincome';
   ```

   When nothing moved because the memo still names no member, do not delete
   yet. Go back to step 3.

10. **Start the runner.**

    ```bash
    systemctl start sbirunner
    ```

## Options

| Option | Default | Effect |
|---|---|---|
| `--since-days N` | 10 | Only rows from the last N days |
| `--sender NAME` | All senders | Only rows from this sender. Always set it. |
| `--to NAME` | `steembasicincome` | Only rows to this account. Keep the default. |
| `--limit N` | No limit | Stop after N rows. A row that fails counts. Always set it to 1. |
| `--dry-run` | Off | List the rows and change nothing |
| `--trx-id ID` | None | **Does not work.** The table stores no transaction id, so the option matches no row. |

**Never run the script without `--sender` and `--limit`.** It then processes
every matching row of the last 10 days, including rows that are already settled.
