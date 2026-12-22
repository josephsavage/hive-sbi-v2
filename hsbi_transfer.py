import json
import time
from datetime import datetime, timezone

from nectar.account import Account
from nectar.amount import Amount
from nectar.utils import formatTimeString

from hivesbi import refunds
from hivesbi.chain_history import find_in_history
from hivesbi.member import Member
from hivesbi.parse_hist_op import ParseAccountHist
from hivesbi.settings import get_runtime, make_hive
from hivesbi.storage import (
    AuditDB,
    ConfigurationDB,
    KeysDB,
    MemberDB,
    TransactionMemoDB,
    TransactionOutDB,
    TrxDB,
)
from hivesbi.transfer_ops_storage import AccountTrx
from hivesbi.utils import ensure_timezone_aware


def find_refund(hv, row):
    """Return the trx_id of a refund_log row's transfer, or None when the history proves it absent.

    See hivesbi.chain_history.find_in_history for when the history can prove that.
    """
    def account_history(name):
        return Account(name, blockchain_instance=hv).history_reverse(only_ops=["transfer"])

    return find_in_history(
        hv, row["sender_account"], row["broadcast_at"],
        lambda op: refunds.is_refund_op(
            op, row, lambda value: Amount(value, blockchain_instance=hv)),
        account_history,
    )


def settle_open_refunds(db2, cfg):
    """Settle and retry the refunds of earlier runs. A failure here never blocks new transfers."""
    hv = None

    def find(row):
        nonlocal hv
        hv = hv or make_hive(cfg)
        return find_refund(hv, row)

    try:
        refunds.settle_refunds(db2, find)
    except Exception as exc:  # noqa: BLE001 - the stuck-row alert below still reports the rows
        print(f"hsbi_transfer: refunds could not be settled: {type(exc).__name__}: {exc}")
    refunds.alert_stuck_refunds(db2)


def run():
    start_prep_time = time.time()
    rt = get_runtime()
    
    stor = rt["storages"]
    cfg = rt["cfg"]
    db = rt["db"]
    db2 = rt["db2"]
    
    confStorage = ConfigurationDB(db2)
    confStorage: ConfigurationDB = stor["conf"]
    conf_setup = confStorage.get()
    hbd_unit_only_from = refunds.unit_only_from(conf_setup)
    settle_open_refunds(db2, cfg)
    if db2 is not None:
            with db2.engine.begin() as conn:
                # get max mana_pct from accounts table
                result = conn.exec_driver_sql(
                    "SELECT MAX(mana_pct) AS max_mana_pct FROM accounts"
                ).fetchone()

                max_mana_pct = result.max_mana_pct or 0   # or result.max_mana_pct if using RowMapping
                print("hsbi_transfer fetching max VP level: ", max_mana_pct)
                
    accounts = rt["accounts"]
    
    
    mana_pct_target = conf_setup.get("mana_pct_target", 0)
    mana_threshold = conf_setup.get("mana_threshold", 0)
    max_mana_threshold = mana_threshold * mana_pct_target
    last_cycle = ensure_timezone_aware(conf_setup["last_cycle"])
    
    accountTrx = {}
    mana_pcts = []

    for account in accounts:
        if account == "steembasicincome":
            accountTrx["sbi"] = AccountTrx(db, "sbi")
        else:
            accountTrx[account] = AccountTrx(db, account)

    # Create keyStorage
    trxStorage = TrxDB(db2)
    memberStorage = MemberDB(db2)
    keyStorage = KeysDB(db2)
    transactionStorage = TransactionMemoDB(db2)
    transactionOutStorage = TransactionOutDB(db2)
    auditStorage = AuditDB(db2)

    confStorage = ConfigurationDB(db2)
    conf_setup = confStorage.get()
    share_cycle_min = conf_setup["share_cycle_min"]
    # Calculate how many rshares correspond to 1 HBD using the rule:
    #   rshares_per_hbd = minimum_vote_threshold / 0.021
    # minimum_vote_threshold = conf_setup.get("minimum_vote_threshold", 0)

    if (
        (max_mana_pct is not None and max_mana_pct > max_mana_threshold)
        or (
            last_cycle is not None
            and (datetime.now(timezone.utc) - last_cycle).total_seconds() > 60 * share_cycle_min
        )
    ):
        # your logic here
        key_list = []
        print("hsbi_transfer: Parse new transfers.")
        key = keyStorage.get("steembasicincome", "memo")
        if key is not None:
            key_list.append(key["wif"])
        hv = make_hive(cfg, keys=key_list)
        # set_shared_blockchain_instance(hv)

        # Calculate how many rshares correspond to 1 HBD using Nectar:
        rshares_per_hbd = hv.hbd_to_rshares(1.0)

        # print("load member database")
        member_accounts = memberStorage.get_all_accounts()
        member_data = {}
        for m in member_accounts:
            member_data[m] = Member(memberStorage.get(m))

        stop_index = None
        # stop_index = addTzInfo(datetime(2018, 7, 21, 23, 46, 00))
        # stop_index = formatTimeString("2018-07-21T23:46:09")

        for account_name in accounts:
            account_trx_key = "sbi" if account_name == "steembasicincome" else account_name
            account_trx = accountTrx[account_trx_key]
            parse_vesting = account_name == "steembasicincome"
            account = Account(account_name, blockchain_instance=hv)
            print(account["name"])
            pah = ParseAccountHist(
                account,
                "",
                trxStorage,
                transactionStorage,
                transactionOutStorage,
                member_data,
                memberStorage=memberStorage,
                blockchain_instance=hv,
                auditStorage=auditStorage,
                rshares_per_hbd=rshares_per_hbd,
                hbd_unit_only_from=hbd_unit_only_from,
            )

            op_index = trxStorage.get_all_op_index(account["name"])
            print(
                "op_index",
                len(op_index),
                "for account",
                account_name,
                account["name"],
            )

            if len(op_index) == 0:
                start_index = 0
                start_index_offset = 0
            else:
                op = trxStorage.get(op_index[-1], account["name"])
                start_index = op["index"] + 1
                start_index_offset = 0

            ops = account_trx.get_all(op_types=["transfer", "delegate_vesting_shares"])
            print(
                "ops",
                len(ops),
                "for account",
                account_name,
                account["name"],
                "start_index",
                start_index,
                "offset",
                start_index_offset,
                "latest",
                ops[-1]["op_acc_index"] if ops else None,
            )
            if len(ops) == 0:
                continue

            if ops[-1]["op_acc_index"] < start_index - start_index_offset:
                continue
            # Process operations in natural chronological order (op_acc_index)
            for op in ops:
                if op is ops[0]:
                    print(
                        "first op index",
                        op["op_acc_index"],
                        "threshold",
                        start_index - start_index_offset,
                    )
                if op["op_acc_index"] < start_index - start_index_offset:
                    continue
                if (
                    stop_index is not None
                    and formatTimeString(op["timestamp"]) > stop_index
                ):
                    continue
                json_op = json.loads(op["op_dict"])
                json_op["index"] = op["op_acc_index"] + start_index_offset
                # Let ParseAccountHist.parse_op handle all transfer logic, including
                # URL promotion skips, point transfers, and small-transfer logging.
                pah.parse_op(json_op, parse_vesting=parse_vesting)

        print(
            f"hsbi_transfer: transfer script run {time.time() - start_prep_time:.2f} s"
        )


if __name__ == "__main__":
    run()
