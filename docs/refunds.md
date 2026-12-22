---
generated_by: claude-opus-5-6
effort: unknown
date: 2026-12-22
---

# HBD transfers and refunds

This page is for the operator. It states what `hsbi_transfer.py` does with an
HBD transfer, and how to pay a refund that the job cannot pay.

## What the job does with HBD

HBD is a unit transfer request, never an enrollment (ruling of 2026-12-22).
0.001 HBD is 1 unit. The memo names the member who receives the units.

| Transfer | Result |
|---|---|
| The sender's shares cover the units | The units move to the nominee. |
| The nominee is `sbi-tokens` | The units move, and the job issues HSBIDAO to the sender. |
| The shares cover only some units | The covered units move. The job refunds the rest. |
| The sender has 0 shares | The job refunds the whole amount. |
| The nominee or the sender is not a member, the sender names itself, the memo is empty, or the transfer went to `sbi2` to `sbi10` | No units move and nobody enrolls. The job writes one `transaction_memo` row and prints one `ALERT:` line. |
| Under 0.005 HBD | The job writes a `transaction_memo` row without an `ALERT:` line, because spam transfers of 0.001 HBD are common. |
| The memo starts with `https://` | The job ignores the transfer, as before. |

The rule starts at `configuration.hbd_unit_only_from`, which the migration
sets. An HBD transfer before that time keeps the old result: it can enroll. A
refund for such a transfer always goes to an operator, because the old code
kept no record and may have paid it already.

## How a refund goes out

Refunds leave from the `refund_issuance` account in `config.json`. The table
`refund_log` holds one row for each attempt.

1. The job writes a `PENDING` row before any share moves.
2. The job reads the account's HBD balance. When the balance is below the
   refund, the job signs nothing and hands the refund to an operator.
3. The job sends the refund, and the row becomes `BROADCAST`.
4. A later run finds the transfer in the Hive history, and the row becomes
   `CONFIRMED`. This takes at least 30 minutes.
5. When the history proves that the transfer is absent, the row becomes
   `FAILED` and the job tries again in a new row. After 3 attempts an operator
   takes over.

One transfer never gets two refunds from the job, also when the job or
`hsbi_replay.py` reads it twice.

## Pay a refund by hand

1. List the refunds that wait for you:

   ```bash
   cd /root/steembasicincome
   python3 hsbi_refunds.py
   ```

2. Read the reason at the end of the line. When it says that the transfer
   predates `refund_log`, search the history of the refund account first.
   Stop if the refund already went out.
3. Send the exact amount to the recipient, from any account.
4. Check the payment. This command writes nothing:

   ```bash
   python3 hsbi_refunds.py --paid <id> <transaction id>
   ```

5. Settle the row:

   ```bash
   python3 hsbi_refunds.py --paid <id> <transaction id> --apply
   ```

The command refuses and exits 1 when the transaction does not pay the
recipient the exact amount, when another refund already uses the transaction,
or when the refund is already settled.

## Alerts

Search the journal with `journalctl -u sbirunner | grep ALERT`.

| Line starts with | Repeats | Action |
|---|---|---|
| `ALERT: pay this refund by hand` | Once | Follow the steps above. |
| `ALERT: FAILED refund attempt` | Once per attempt | None. The job tries again. |
| `ALERT: stuck PENDING refund`, `ALERT: stuck BROADCAST refund` | Every run after 6 hours | Check the Hive nodes and the active key of the refund account. |
| `ALERT: HBD transfer moved no units` | Once per transfer | Correct the memo in `transaction_memo` and replay the row with `hsbi_replay.py`, or refund the transfer by hand. Then delete the row. |

## Deploy

Apply `sql/20261222_refund_log.sql` right before the new code runs.
`hsbi_transfer.py` and `hsbi_replay.py` stop with an error without it. A second
run of the file changes nothing.
