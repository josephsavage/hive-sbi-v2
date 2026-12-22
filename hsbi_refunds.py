"""List the HBD refunds that an operator must pay, and record a payment made by hand.

usage:
  python3 hsbi_refunds.py                              list the refunds to pay
  python3 hsbi_refunds.py --paid ID TRX_ID             check a payment, write nothing
  python3 hsbi_refunds.py --paid ID TRX_ID --apply     check it and settle the refund

The command signs nothing. It reads the transaction from Hive and settles the
row only when the transaction pays the refund's recipient the exact amount. It
exits 1 when it refuses, also for a refund that is already settled. See
docs/refunds.md.
"""

import argparse
import sys

from nectar.amount import Amount
from nectar.blockchain import Blockchain

from hivesbi import refunds
from hivesbi.settings import get_runtime, make_hive


def transfers_of(tx, parse_amount):
    """(sender, recipient, amount, symbol) for each transfer op of a Hive transaction.

    Nodes answer ops as {"type": "transfer_operation", "value": {...}} or as
    ["transfer", {...}].
    """
    found = []
    for op in tx.get("operations") or []:
        kind, value = (op["type"], op["value"]) if isinstance(op, dict) else (op[0], op[1])
        if kind in ("transfer", "transfer_operation"):
            amount = parse_amount(value["amount"])
            found.append((value["from"], value["to"], float(amount), amount.symbol))
    return found


def list_refunds(db2):
    with db2.engine.begin() as conn:
        rows = refunds.refunds_to_pay(conn)
    for row in rows:
        print(f"id={row['id']} pay {row['amount']} {row['symbol']} to {row['recipient']} "
              f"for {row['source_account']}/{row['source_index']} "
              f"(trx {row['source_trx_id']}, {row['created_at']} UTC): {row['error_message']}")
    print(f"hsbi_refunds: {len(rows)} refunds to pay by hand")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Refunds that an operator pays by hand")
    parser.add_argument("--paid", nargs=2, metavar=("ID", "TRX_ID"),
                        help="record that transaction TRX_ID paid refund ID")
    parser.add_argument("--apply", action="store_true", help="write the result of --paid")
    args = parser.parse_args(argv)
    if args.apply and not args.paid:
        parser.error("--apply needs --paid")

    rt = get_runtime()
    if not args.paid:
        list_refunds(rt["db2"])
        return 0
    row_id, trx_id = int(args.paid[0]), args.paid[1].strip().lower()
    hv = make_hive(rt["cfg"])
    try:
        tx = Blockchain(blockchain_instance=hv).get_transaction(trx_id)
        transfers = transfers_of(tx, lambda value: Amount(value, blockchain_instance=hv))
        row = refunds.record_manual_payment(rt["db2"], row_id, trx_id, transfers, args.apply)
    except Exception as exc:  # noqa: BLE001 - refuse loudly, whatever the reason
        print(f"hsbi_refunds: refused: {type(exc).__name__}: {exc}")
        return 1
    done = "settled" if args.apply else "the payment matches; run again with --apply to settle"
    print(f"hsbi_refunds: refund {row_id} ({row['amount']} {row['symbol']} to "
          f"{row['recipient']}): {done}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
