"""Read-only client for the Magi (formerly VSC) layer-2 GraphQL API.

The client reads contract state, resource credits (RC), HBD and token
balances, transaction verdicts, contract call history and contract dry runs. It never signs or broadcasts
anything: a contract call reaches Magi as a Hive custom_json, which the caller
broadcasts through nectar.

Every query goes to the first node that answers. The node list and its order
come from the LasseCash client (api/src/magi-nodes.ts), which fails over the
same way. On 2026-10-23 api.vsc.eco did not answer while both other nodes
did, so a single hard-coded node is not enough. A node that hangs costs the
full timeout, so the client moves the node that answered to the front of its
list: a dead node then costs one timeout per client, not one per query.
"""

import http.client
import json
import urllib.error
import urllib.request

DEFAULT_MAGI_NODES = (
    "https://api.okinoko.io/api/v1/graphql",
    "https://vsc.techcoderx.com/api/v1/graphql",
    "https://api.vsc.eco/api/v1/graphql",
)

# getStateByKeys refuses a request outside 1..100 keys.
MAX_STATE_KEYS = 100

# A dry run reserves nothing, so it probes at the node's maximum. A lower probe
# can report gas_limit_hit for a call the real limit would carry.
SIMULATION_RC_LIMIT = 100_000

# vsc.techcoderx.com answers 403 to urllib's default "Python-urllib/3.x"
# User-Agent (checked 2026-10-23), so every request names itself.
USER_AGENT = "hive-sbi/1.0 (+https://hivesbi.com)"


class MagiError(Exception):
    """Every node failed, or a node answered data together with GraphQL errors."""


def qualify(account):
    """Return the Magi address of a Hive account: "hive:<account>".

    Magi keys balances, shares and RC by the qualified address. getAccountRC
    answers 0/0 for a bare name instead of an error, and a contract reads a
    different state key, so an unqualified name fails silently.
    """
    return account if ":" in account else "hive:" + account


def _error_text(errors):
    """The messages of a GraphQL `errors` field, in whatever shape the node sent it."""
    if not isinstance(errors, list):
        errors = [errors]
    return "; ".join(str(e.get("message", e)) if isinstance(e, dict) else str(e) for e in errors)


def _http_post(url, body, timeout):
    request = urllib.request.Request(
        url,
        data=body.encode("utf-8"),
        headers={"Content-Type": "application/json", "User-Agent": USER_AGENT},
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


class MagiClient:
    def __init__(self, nodes=DEFAULT_MAGI_NODES, timeout=20, post=_http_post):
        if not nodes:
            raise ValueError("at least one Magi node is required")
        self.nodes = list(nodes)
        self.timeout = timeout
        self._post = post

    def query(self, query, variables=None):
        """Run one GraphQL query and return its `data` object.

        A transport failure moves on to the next node, and so does an answer
        that is not a JSON object or that holds no data. A truncated body raises
        http.client.IncompleteRead, which is not an OSError. An answer with
        GraphQL errors and no data also moves on: one node can lack a schema
        field or fail a resolver while the other nodes answer. An answer with
        data and GraphQL errors raises MagiError at once. The node that answers
        moves to the front, so later queries skip the nodes that failed.
        """
        body = json.dumps({"query": query, "variables": variables or {}})
        failures = []
        for url in list(self.nodes):
            try:
                answer = self._post(url, body, self.timeout)
            except (urllib.error.URLError, http.client.HTTPException, OSError, ValueError) as exc:
                failures.append(f"{url}: {exc}")
                continue
            if not isinstance(answer, dict):
                failures.append(f"{url}: answer is not a JSON object")
                continue
            errors = answer.get("errors")
            if answer.get("data") is None:
                detail = f"GraphQL error: {_error_text(errors)}" if errors else "no data in answer"
                failures.append(f"{url}: {detail}")
                continue
            if errors:
                raise MagiError(f"{url}: GraphQL error: {_error_text(errors)}")
            if url != self.nodes[0]:
                self.nodes.remove(url)
                self.nodes.insert(0, url)
            return answer["data"]
        raise MagiError("all Magi nodes failed: " + " | ".join(failures))

    def get_state(self, contract_id, keys, encoding=None):
        """Return {key: value} for the keys that hold a value.

        Magi reads a missing key as null or as an empty string. Both mean
        absent here, so a caller tests membership and never sees "".

        encoding="hex" returns each value as hex text. A contract that stores
        raw big-endian bytes (vsc-eco's dex pool and magi_token) needs it:
        without it the node replaces every byte that is not valid UTF-8, and
        the number is lost.
        """
        found = {}
        keys = list(dict.fromkeys(keys))
        if encoding is None:
            argument = ""
        elif encoding == "hex":
            # Written into the query as Altera and lassecash.com send it: the
            # schema type of the argument is not published.
            argument = ', encoding: "hex"'
        else:
            raise ValueError(f"unsupported state encoding: {encoding}")
        query = ("query($c: String!, $k: [String!]!) "
                 f"{{ getStateByKeys(contractId: $c, keys: $k{argument}) }}")
        for start in range(0, len(keys), MAX_STATE_KEYS):
            batch = keys[start : start + MAX_STATE_KEYS]
            data = self.query(query, {"c": contract_id, "k": batch})
            for key, value in (data.get("getStateByKeys") or {}).items():
                if value not in (None, ""):
                    found[key] = value
        return found

    def available_rc(self, account):
        """Return the account's available RC, or None when the node cannot tell.

        A max_rcs of 0 is the node's answer for an address it does not know.
        That zero is not a reading, so it maps to None, not to "no RC".
        """
        data = self.query(
            "query($a: String!) { getAccountRC(account: $a) { amount max_rcs } }",
            {"a": qualify(account)},
        )
        record = data.get("getAccountRC")
        if not record or not record.get("max_rcs"):
            return None
        return int(record["amount"])

    def simulate_call(self, caller, contract_id, action, payload):
        """Dry-run one contract call as `caller`. Nothing is broadcast or reserved.

        Returns {"success", "err_msg", "gas_used", "ret"} from simulate_calls.
        The dry run executes the contract's own checks, so a refusal names the
        exact rule that refused the call.
        """
        row = self.simulate_calls(
            caller, [{"contract_id": contract_id, "action": action, "payload": payload}]
        )[-1]
        if row["success"] and row["gas_used"] <= 0:
            # The caller sizes rc_limit from gas_used. A success without gas
            # would size it at the floor, and a registering vote needs about
            # three times that, so Magi would abort the real call.
            raise MagiError("simulateContractCalls reported success without gas_used")
        return row

    def transaction_verdict(self, trx_id):
        """Return (status, error) for a call that arrived in a Hive transaction.

        status is CONFIRMED, FAILED, or None while Magi has no verdict yet.
        error joins the refusal texts that transaction_status reads from the
        output DAG, or is None when there are none.
        """
        verdict = self.transaction_status(trx_id)
        if verdict["status"] is None:
            return None, None
        return verdict["status"], "; ".join(verdict["errors"]) or None

    def contract_vote_calls(self, contract_id, from_block, page_size=100, max_pages=200):
        """Return every `vote` call to the contract since Hive block `from_block`.

        Each item is {"trx_id", "timestamp", "status", "author", "permlink",
        "weight"}. The author keeps the "hive:" prefix that the payload carries.
        The listing comes from contract_calls; a payload with fewer than three
        fields is left out.
        """
        votes = []
        for call in self.contract_calls(contract_id, from_block, ("vote",),
                                        page_size=page_size, max_pages=max_pages):
            fields = str(call["payload"] or "").split("|")
            if len(fields) < 3:
                continue
            votes.append({
                "trx_id": call["trx_id"],
                "timestamp": call["timestamp"],
                "status": call["status"],
                "author": fields[0],
                "permlink": fields[1],
                "weight": fields[2],
            })
        return votes

    # --- general reads; the single-purpose reads above are built on these ------

    def simulate_calls(self, caller, calls):
        """Dry-run several contract calls as one transaction from `caller`.

        `calls` are dicts with contract_id, action, payload, rc_limit and
        intents, in the order the transaction would carry them. Each later call
        sees the state the earlier ones left. Returns one
        {"success", "err_msg", "gas_used", "ret"} per call the node reported.
        Nothing is broadcast or reserved.
        """
        data = self.query(
            "query($i: SimulateContractCallsInput!) { simulateContractCalls(input: $i) "
            "{ success err_msg gas_used ret } }",
            {
                "i": {
                    "tx_id": "sim",
                    "required_auths": [qualify(caller)],
                    "calls": [
                        {
                            "contract_id": c["contract_id"],
                            "action": c["action"],
                            "payload": c["payload"],
                            "rc_limit": SIMULATION_RC_LIMIT,
                            "intents": c.get("intents") or [],
                        }
                        for c in calls
                    ],
                }
            },
        )
        rows = data.get("simulateContractCalls") or []
        if not rows:
            raise MagiError("simulateContractCalls returned no result")
        return [
            {
                "success": bool(row.get("success")),
                "err_msg": row.get("err_msg") or "",
                "gas_used": int(row.get("gas_used") or 0),
                "ret": row.get("ret"),
            }
            for row in rows
        ]

    def account_hbd(self, account):
        """Return the account's liquid HBD on Magi in milli-HBD (account_balances)."""
        return self.account_balances(account)["hbd"]

    def token_balance(self, token_id, account):
        """Return the account's balance on a magi_token contract, in base units.

        A magi_token stores balances as raw bytes under keys that are not
        published, so the balance comes from a dry run of the token's own
        balanceOf. A refused dry run raises MagiError: it is not a zero.
        """
        rows = self.simulate_calls(
            account,
            [{
                "contract_id": token_id,
                "action": "balanceOf",
                "payload": json.dumps({"account": qualify(account)}),
                "intents": [],
            }],
        )
        row = rows[-1]
        if not row["success"]:
            raise MagiError(f"balanceOf refused: {row['err_msg']}")
        try:
            return int(json.loads(row["ret"] or "{}").get("balance") or 0)
        except (TypeError, ValueError, AttributeError) as exc:
            raise MagiError(f"balanceOf answer unreadable: {row['ret']!r}") from exc

    def transaction_status(self, trx_id):
        """Return {"status", "height", "errors"} for a Hive transaction on Magi.

        status is CONFIRMED, FAILED or None while Magi has no verdict. height is
        the Hive block that carried the transaction (anchr_height), or None.
        errors lists the refusal text of each failed call, read from the
        output DAG; it is empty when the DAG cannot be read.
        """
        data = self.query(
            "query($id: String!) { findTransaction(filterOptions: {byId: $id}) "
            "{ status anchr_height output { id } } }",
            {"id": trx_id},
        )
        records = data.get("findTransaction") or []
        if not records:
            return {"status": None, "height": None, "errors": []}
        record = records[0]
        height = record.get("anchr_height")
        height = int(height) if height not in (None, "") else None
        status = record.get("status")
        if status not in ("CONFIRMED", "FAILED"):
            return {"status": None, "height": height, "errors": []}
        errors = []
        if status == "FAILED":
            for output in record.get("output") or []:
                try:
                    dag = self.query(
                        "query($c: String!) { getDagByCID(cidString: $c) }",
                        {"c": output["id"]},
                    )
                    for result in json.loads(dag["getDagByCID"]).get("results") or []:
                        text = result.get("errMsg") or result.get("err")
                        if text:
                            errors.append(str(text))
                except (MagiError, KeyError, TypeError, ValueError):
                    continue
        return {"status": status, "height": height, "errors": errors}

    # The filters of findTransaction that _find_transactions pages, and the
    # GraphQL variable each one binds (callers' tests read the variables).
    _FIND_FILTERS = {"byContract": "c", "byAccount": "a"}

    def _find_transactions(self, by, value, fields, from_block, page_size, max_pages):
        """Return the findTransaction rows for one filter since Hive block `from_block`.

        by is "byContract" or "byAccount"; fields is the GraphQL selection of
        each row. findTransaction lists newest first in pages, so a row that
        arrives between two pages can repeat: the result is deduped by id.
        max_pages stops a runaway listing with a MagiError. contract_calls and
        account_transactions both read through here, so one paging rule
        serves both jobs (ruling of 2026-12-21, reuse-helpers-not-copies).
        """
        var = self._FIND_FILTERS[by]
        query = (f"query(${var}: String!, $f: Uint64!, $o: Int!, $l: Int!) "
                 "{ findTransaction(filterOptions: "
                 f"{{{by}: ${var}, fromBlock: $f, offset: $o, limit: $l}}) "
                 f"{{ {fields} }} }}")
        rows, seen = [], set()
        for page in range(max_pages):
            data = self.query(query, {var: value, "f": from_block, "o": page * page_size,
                                      "l": page_size})
            page_rows = data.get("findTransaction") or []
            for row in page_rows:
                if row.get("id") in seen:
                    continue
                seen.add(row.get("id"))
                rows.append(row)
            if len(page_rows) < page_size:
                return rows
        raise MagiError(f"findTransaction listing exceeded {max_pages} pages")

    def contract_calls(self, contract_id, from_block, actions, page_size=100, max_pages=50):
        """Return calls of `actions` to the contract since Hive block `from_block`.

        Each item is {"trx_id", "height", "timestamp", "status", "account",
        "action", "payload"}. account is the first required auth, as Magi
        records it ("hive:<name>"); timestamp is the anchor time (anchr_ts).
        The listing is paged and deduped by _find_transactions.
        """
        wanted = set(actions)
        calls = []
        rows = self._find_transactions(
            "byContract", contract_id,
            "id anchr_height anchr_ts status required_auths ops { type data }",
            from_block, page_size, max_pages)
        for record in rows:
            auths = record.get("required_auths") or []
            height = record.get("anchr_height")
            for op in record.get("ops") or []:
                call = op.get("data") or {}
                if (
                    op.get("type") != "call"
                    or call.get("contract_id") != contract_id
                    or call.get("action") not in wanted
                ):
                    continue
                calls.append({
                    "trx_id": record.get("id"),
                    "height": int(height) if height not in (None, "") else None,
                    "timestamp": record.get("anchr_ts"),
                    "status": record.get("status"),
                    "account": auths[0] if auths else None,
                    "action": call.get("action"),
                    "payload": call.get("payload"),
                })
        return calls

    def account_transactions(self, account, from_block, page_size=100, max_pages=200):
        """Return the account's Magi transactions since Hive block `from_block`.

        Each item is {"trx_id", "height", "status", "auths", "calls",
        "ledger_to"}. auths lists the transaction's required (active) auths,
        as Magi records them ("hive:<name>"). calls lists (contract_id,
        action, payload) for each call op; ledger_to lists the `to` address
        of each ledger event. The listing holds transactions that other
        accounts signed too (a vote signed with the posting key, a payout to
        the account), so a caller that acts on the account's own deposits
        checks auths. The query shape was checked against api.okinoko.io on
        2026-12-21.
        """
        records = []
        rows = self._find_transactions(
            "byAccount", qualify(account),
            "id anchr_height status required_auths ops { type data } ledger { to }",
            from_block, page_size, max_pages)
        for row in rows:
            height = row.get("anchr_height")
            calls = []
            for op in row.get("ops") or []:
                call = op.get("data") or {}
                if op.get("type") == "call":
                    calls.append((call.get("contract_id"), call.get("action"),
                                  call.get("payload")))
            records.append({
                "trx_id": row.get("id"),
                "height": int(height) if height not in (None, "") else None,
                "status": row.get("status"),
                "auths": list(row.get("required_auths") or []),
                "calls": calls,
                "ledger_to": [e.get("to") for e in row.get("ledger") or [] if e.get("to")],
            })
        return records

    # --- safety-check reads (hivesbi/magi_safety.py) -----------------------------
    # Query shapes from go-vsc-node modules/gql/schema.graphql at commit 8fdaff4
    # (2026-12-12). They were not checked against a live node when written.

    def query_node(self, url, query, variables=None):
        """Run one query on one named node, with no failover.

        The safety check compares what two nodes say, so each read must come
        from the node it names.
        """
        return MagiClient([url], self.timeout, self._post).query(query, variables)

    def node_info(self, url):
        """Return one node's localNodeInfo: release, consensus line and proposals."""
        data = self.query_node(
            url,
            "{ localNodeInfo { version_id running_version git_commit last_processed_block "
            "epoch consensus_version_display processing_suspended active_consensus_line "
            "active_consensus_executor consensus_activation_mode consensus_activation_epoch "
            "consensus_activation_version consensus_version_proposals "
            "{ target activation_epoch forced proposer txid } } }",
        )
        info = data.get("localNodeInfo")
        if not isinstance(info, dict):
            raise MagiError(f"{url}: no localNodeInfo")
        return info

    def find_contract(self, contract_id):
        """Return the version of a contract active at the chain head, or None.

        findContract leaves out queued (timelocked) updates; pending_contract_updates
        lists those.
        """
        data = self.query(
            "query($f: FindContractFilter) { findContract(filterOptions: $f) "
            "{ id code name description owner creator proposer activation_height } }",
            {"f": {"byId": contract_id}},
        )
        rows = data.get("findContract") or []
        return rows[0] if rows else None

    def pending_contract_updates(self, contract_id):
        """Return the queued updates of a contract that are still inside the timelock."""
        data = self.query(
            "query($f: FindContractFilter) { findPendingContractUpdates(filterOptions: $f) "
            "{ id code description owner proposer activation_height activation_ts } }",
            {"f": {"byId": contract_id}},
        )
        return list(data.get("findPendingContractUpdates") or [])

    def account_balances(self, account):
        """Return the account's liquid HBD and HIVE on Magi, both in milli.

        An address without a ledger record answers null, which is a balance of 0.
        """
        data = self.query(
            "query($a: String!) { getAccountBalance(account: $a) { hbd hive } }",
            {"a": qualify(account)},
        )
        record = data.get("getAccountBalance") or {}
        return {"hbd": int(record.get("hbd") or 0), "hive": int(record.get("hive") or 0)}
