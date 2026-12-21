"""Hive Engine token issuance helpers for HSBIDAO."""

import time
from typing import Optional

# Only the exception class: no HTTP client lives here (see THE REMIT in
# hsbi_token_snapshot and test_no_chain_history_client_is_reachable).
from httpx import HTTPError as HttpxHTTPError
from nectar.account import Account
from nectar.exceptions import AccountDoesNotExistsException
from nectarapi import exceptions as hive_rpc_errors
from nectarengine import exceptions as engine_errors
from nectarengine import rpc as engine_rpc
from nectarengine.wallet import Wallet as EngineWallet

from hivesbi.issuance_log import BLOCK_LIMIT_MARKER, NEVER_BROADCAST_PREFIX
from hivesbi.settings import Config, get_config, make_hive
from hivesbi.storage import KeysDB

DEFAULT_ISSUER_ACCOUNT = "hivesbi"
DEFAULT_TOKEN_SYMBOL = "HSBIDAO"
DEFAULT_KEY_TYPE = "active"

# Hive rejects the 6th custom_json an account broadcasts inside one 3-second
# block ("Account hivesbi already submitted 5 custom json operation(s) this
# block"). Every Hive Engine issue/transfer is one custom_json from the same
# issuer account, so the budget is per account per block — it cannot be
# respected by any single loop. hsbi_token_snapshot alone drives three
# independent broadcast loops (pik, Pending Balance Conversion, Management) and
# hivesbi/parse_hist_op adds Unit Conversion, so the pacing lives here, at the
# one place every broadcast passes through.
#
# One second between broadcast starts puts at most 3 ops in a block, leaving
# headroom for whatever another process broadcasts from the same account.
#
# This is deliberately slower than the limit strictly requires, and the cost is
# real: the scheme it replaced slept 3s every 5 issuances (0.6 s/issuance), so at
# the measured peak (~766 issuances per 144-minute cycle) hsbi_token_snapshot now
# spends ~12.8 min per cycle pacing instead of ~7.7 min, and sbirunner.sh is
# sequential — every downstream job, hsbi_upvote_post_comment included, starts
# that much later. 0.75 would still keep 4 ops/block. The extra margin is kept
# because the ceiling is shared with processes this one cannot see, and losing a
# broadcast to the block limit costs a stuck PENDING row and a skipped member.
#
# The interval is measured at the custom_json call itself, not at the start of
# TokenIssuer.issue. nectarengine's Wallet.issue and Wallet.transfer first query
# the Hive Engine API and the recipient's Hive account. Before 2026-12, the
# throttle ran ahead of those lookups, so a slow lookup followed by fast lookups
# put several broadcasts inside one block, although the average stayed at one
# per second.
BROADCAST_MIN_INTERVAL = 1.0

# The 5-op limit counts this account's ops in the node's pending pool that no
# block has included yet. A rejection therefore means 5 ops are still waiting,
# and every broadcast fails the same way until a block includes them. One second
# later is usually the same block. A missed block (6 s) also produces this
# state at one op per second. So after a rejection the account waits two block
# intervals before the next broadcast, and the members after it are paid this
# cycle instead of failing one by one.
BLOCK_LIMIT_HOLD_OFF = 6.0

# Keyed by account name, measured from the START of the previous broadcast so
# the network round trip counts toward the interval instead of being added on
# top of it.
_last_broadcast_started: dict[str, float] = {}

# Keyed by account name: the monotonic time before which no broadcast starts,
# set by hold_off_after_block_limit.
_hold_off_until: dict[str, float] = {}


def throttle_broadcast(account_name: str) -> None:
    """Block until `account_name` may safely broadcast another custom_json."""
    previous = _last_broadcast_started.get(account_name)
    ready_times = [
        t
        for t in (
            None if previous is None else previous + BROADCAST_MIN_INTERVAL,
            _hold_off_until.get(account_name),
        )
        if t is not None
    ]
    if ready_times:
        wait = max(ready_times) - time.monotonic()
        if wait > 0:
            time.sleep(wait)
    _last_broadcast_started[account_name] = time.monotonic()


def hold_off_after_block_limit(account_name: str) -> None:
    """Delay the next broadcast of `account_name` by BLOCK_LIMIT_HOLD_OFF."""
    _hold_off_until[account_name] = time.monotonic() + BLOCK_LIMIT_HOLD_OFF


# Lookup errors that a retry in the next cycle can clear. The classes come from
# the pinned hive-nectar 0.2.12 and nectarengine 0.2.2. Only these errors get
# NEVER_BROADCAST_PREFIX, so their rows fail and re-issue next cycle. Every
# other error raised before custom_json passes unchanged: its row stays PENDING,
# and warn_stuck_pending alerts after STUCK_PENDING_AGE. The lead developer
# ruled this on 2026-12-02
# (docs/agent/memory/pre-broadcast-error-classification.md).
#
# Both outcomes are safe for the ledger, because no operation was signed. The
# classification decides only between a silent retry and an operator alert, so
# an unknown error class falls on the alert side.
TRANSIENT_LOOKUP_ERRORS = (
    HttpxHTTPError,
    TimeoutError,
    ConnectionError,
    engine_rpc.RPCErrorDoRetry,
    hive_rpc_errors.RPCConnection,
    hive_rpc_errors.RPCErrorDoRetry,
    hive_rpc_errors.NumRetriesReached,
    hive_rpc_errors.CallRetriesReached,
    hive_rpc_errors.WorkingNodeMissing,
    hive_rpc_errors.TimeoutException,
)

# RPCError in both libraries also carries a node's own error text. Only these
# reply-format faults (an HTTP 510 reply, a reply that is not JSON) are transient.
RPC_ERROR_CLASSES = (engine_rpc.RPCError, hive_rpc_errors.RPCError)
TRANSIENT_RPC_ERROR_MESSAGES = (
    "Not Extended",
    "Client returned invalid format. Expected JSON!",
)

# nectarengine's endpoint pool raises a plain RuntimeError with this text after
# every Hive Engine endpoint failed its retries.
ENGINE_POOL_EXHAUSTED_MESSAGE = (
    "All configured Hive Engine nodes are temporarily unavailable"
)

# States on Hive or Hive Engine that a retry does not change. Such an error is
# never transient, also when it was raised from a transient cause.
PERMANENT_LOOKUP_ERRORS = (
    engine_errors.TokenDoesNotExists,
    engine_errors.TokenIssueNotPermitted,
    engine_errors.MaxSupplyReached,
    engine_errors.InvalidTokenAmount,
    engine_errors.TokenNotInWallet,
    engine_errors.InsufficientTokenAmount,
    AccountDoesNotExistsException,
)


def is_transient_lookup_error(exc: BaseException) -> bool:
    """True when a retry in the next cycle can clear this lookup error.

    The check follows the explicit `raise ... from` chain (`__cause__`), because
    nectarengine's endpoint pool raises its RuntimeError from the last transport
    error. It does not follow `__context__`, so an unrelated error raised while
    another error was handled keeps its own classification.
    """
    if isinstance(exc, PERMANENT_LOOKUP_ERRORS):
        return False
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, TRANSIENT_LOOKUP_ERRORS):
            return True
        text = str(current)
        if isinstance(current, RPC_ERROR_CLASSES) and text.startswith(
            TRANSIENT_RPC_ERROR_MESSAGES
        ):
            return True
        if type(current) is RuntimeError and text.startswith(
            ENGINE_POOL_EXHAUSTED_MESSAGE
        ):
            return True
        current = current.__cause__
    return False


# The attribute that marks a custom_json function as the TokenIssuer gate.
_BROADCAST_GATE_MARK = "hsbi_broadcast_gate"


class NotBroadcastError(RuntimeError):
    """An issue or engine transfer failed transiently before custom_json.

    The message starts with NEVER_BROADCAST_PREFIX, so record_broadcast_error
    and the next-cycle sweep settle a pik, Pending Balance Conversion or
    Management row as FAILURE, and the next cycle re-issues it. Without the
    prefix, a Hive Engine API timeout during the token lookup held the row
    PENDING, and the row blocked that member's dividends until an operator
    cleared it. TokenIssuer raises this error only for a transient lookup error
    (is_transient_lookup_error). A Unit Conversion row stays PENDING on every
    error, because nothing re-issues it
    (hivesbi.parse_hist_op.issue_unit_conversion).
    """

    def __init__(self, cause: BaseException) -> None:
        super().__init__(
            f"{NEVER_BROADCAST_PREFIX}{type(cause).__name__}: {cause}"
        )


class TokenIssuer:
    """Issue Hive Engine tokens using credentials from configuration and database."""

    def __init__(
        self,
        cfg: Optional[Config] = None,
        account_name: str | None = None,
        key_type: str = "active",
        token_symbol: str | None = None,
    ) -> None:
        self.cfg = cfg or get_config()
        self.account_name = account_name or DEFAULT_ISSUER_ACCOUNT
        self.token_symbol = token_symbol or DEFAULT_TOKEN_SYMBOL
        if not self.account_name:
            raise ValueError("Hive Engine issuer account not configured")
        if not self.token_symbol:
            raise ValueError("Hive Engine token symbol not configured")

        _db1, db2, _db3 = connect_dbs_cached(self.cfg)
        if db2 is None:
            raise ValueError("Database connection for keys (db2) is required")

        keys_storage = KeysDB(db2)
        key_row = keys_storage.get(self.account_name, key_type)
        if key_row is None:
            raise ValueError(
                f"No {key_type} key found for issuer account '{self.account_name}'"
            )
        self.active_key = key_row["wif"].strip()

        self.hive = make_hive(self.cfg, keys=[self.active_key])
        self._install_broadcast_gate()
        self.engine_wallet = EngineWallet(
            self.account_name, blockchain_instance=self.hive
        )
        self.hive_account = Account(self.account_name, blockchain_instance=self.hive)

    def _install_broadcast_gate(self) -> None:
        """Pace every custom_json this issuer's Hive instance broadcasts.

        EngineWallet calls `blockchain_instance.custom_json` after its lookups,
        so a gate on this instance runs at the real broadcast point of both
        `issue` and an engine `transfer`. make_hive returns a new instance per
        TokenIssuer, so the gate affects no other Hive client in the process.
        """
        raw_custom_json = self.hive.custom_json

        def gated_custom_json(*args, **kwargs):
            self._custom_json_called = True
            throttle_broadcast(self.account_name)
            try:
                return raw_custom_json(*args, **kwargs)
            except Exception as e:
                if BLOCK_LIMIT_MARKER in str(e):
                    hold_off_after_block_limit(self.account_name)
                raise

        setattr(gated_custom_json, _BROADCAST_GATE_MARK, True)
        self.hive.custom_json = gated_custom_json

    def _broadcast_gate_installed(self) -> bool:
        """True when the engine wallet's custom_json is this issuer's gate.

        The gate sets `_custom_json_called`. Without the gate the flag stays
        False through a real broadcast, so _engine_call must not trust it.

        A wallet with no `blockchain` attribute returns False. Falling back to
        self.hive would read the gate mark off an instance the wallet may not
        broadcast through, and a timeout after a real broadcast would then be
        marked as never broadcast (PR #142 review F1, 2026-12-02 and
        2026-12-18).
        """
        blockchain = getattr(self.engine_wallet, "blockchain", None)
        custom_json = getattr(blockchain, "custom_json", None)
        return getattr(custom_json, _BROADCAST_GATE_MARK, False) is True

    def _engine_call(self, method, *args, **kwargs) -> dict:
        """Run an EngineWallet method and mark transient pre-broadcast errors.

        An error raised before the gate's custom_json call comes from a lookup,
        so no operation was signed. For a transient lookup error,
        NotBroadcastError states that in its message. A permanent lookup error
        passes unchanged, so its row stays PENDING and warn_stuck_pending
        alerts. An error raised at or after the custom_json call passes
        unchanged, because that broadcast can still be on chain.

        The check fails closed. When the gate is not installed, every error
        passes unchanged, because the flag cannot prove that no broadcast ran.
        """
        self._custom_json_called = False
        try:
            return method(*args, **kwargs)
        except Exception as e:
            if self._custom_json_called or not self._broadcast_gate_installed():
                raise
            if not is_transient_lookup_error(e):
                raise
            raise NotBroadcastError(e) from e

    def issue(self, recipient: str, amount: float) -> dict:
        """Issue tokens to the recipient, returning the transaction dict.

        Note: nectarengine Wallet.issue(recipient, amount, symbol) does not support a memo.
        """
        if amount <= 0:
            raise ValueError("Amount must be positive")
        return self._engine_call(
            self.engine_wallet.issue, recipient, amount, self.token_symbol
        )

    def transfer(
        self,
        recipient: str,
        amount: float,
        asset_symbol: str | None = None,
        memo: str | None = None,
        force_engine: bool | None = None,
    ) -> dict:
        """Transfer tokens via Hive Engine or base Hive depending on the symbol.

        If `asset_symbol` (defaulting to the issuer's token symbol) is `"HIVE"` or
        `"HBD"`, the transfer is executed on the base chain using the Nectar account
        API. All other symbols are treated as Hive Engine assets and routed through
        the Hive Engine wallet. Set `force_engine` to override the automatic routing
        decision when needed.
        """

        if amount <= 0:
            raise ValueError("Amount must be positive")
        if not recipient:
            raise ValueError("Recipient account name is required")

        symbol = asset_symbol or self.token_symbol
        if not symbol:
            raise ValueError("Token symbol must be provided for transfers")

        symbol_upper = symbol.upper()
        use_engine = (
            force_engine
            if force_engine is not None
            else symbol_upper not in {"HIVE", "HBD"}
        )

        if use_engine:
            # Base-chain HIVE/HBD transfers are not custom_json and carry no
            # per-block limit. The gate on custom_json paces only this path.
            return self._engine_call(
                self.engine_wallet.transfer, recipient, amount, symbol, memo=memo
            )

        memo_text = memo or ""
        return self.hive_account.transfer(
            recipient, amount, symbol_upper, memo=memo_text
        )


_default_issuer: Optional["TokenIssuer"] = None


def get_default_token_issuer() -> "TokenIssuer":
    """Return a cached `TokenIssuer` configured for default HSBIDAO issuance.

    Cached because hivesbi/parse_hist_op calls this once per Unit Conversion,
    and rebuilding the issuer each time re-reads the active key, reconnects Hive
    and refetches the account. Note this is not what makes broadcast pacing work:
    `_last_broadcast_started` is module state keyed by account name, so throttling
    survives a rebuilt issuer either way.
    """

    global _default_issuer
    if _default_issuer is None:
        _default_issuer = TokenIssuer()
    return _default_issuer


def issue_default_tokens(recipient: str, amount: float) -> dict:
    """Issue default HSBIDAO tokens using the cached issuer."""

    issuer = get_default_token_issuer()
    return issuer.issue(recipient, amount)


_config_cache: Optional[Config] = None
_db_cache: tuple = (None, None, None)


def connect_dbs_cached(cfg: Config):
    global _config_cache, _db_cache
    if _config_cache is cfg and all(v is not None for v in _db_cache):
        return _db_cache
    from hivesbi.settings import connect_dbs

    _config_cache = cfg
    _db_cache = connect_dbs(cfg)
    return _db_cache

from nectarengine.api import Api

def get_tokenholders(symbol: str | None = None, limit: int = 1000, offset: int = 0) -> list[dict]:
    """
    Return a list of account/balance dicts for the given Hive Engine token symbol.
    Defaults to the configured DEFAULT_TOKEN_SYMBOL if none is provided.

    Each dict has at least:
      - account: Hive account name
      - balance: string balance amount
    """
    token_symbol = (symbol or DEFAULT_TOKEN_SYMBOL).upper()
    api = Api()

    holders: list[dict] = []
    while True:
        # Try the most explicit, keyword-argument call first (current code).
        # If the installed nectarengine.Api.find has a different signature we'll fall
        # back to positional forms.
        page = None
        try:
            page = api.find(
                contract="tokens",
                table="balances",
                query={"symbol": token_symbol},
                limit=limit,
                offset=offset,
            )
        except TypeError:
            # Fallback: try common positional-signature variants.
            # Variant 1: api.find(contract, table, query, limit, offset)
            try:
                page = api.find("tokens", "balances", {"symbol": token_symbol}, limit, offset)
            except TypeError:
                # Variant 2: api.find(table, query, limit, offset) (no contract param)
                try:
                    page = api.find("balances", {"symbol": token_symbol}, limit, offset)
                except Exception as e:
                    # If all attempts fail, re-raise the original TypeError to show the root cause.
                    raise

        if not page:
            break
        # Only keep account and balance fields
        for row in page:
            holders.append({
                "account": row["account"],
                "balance": row["balance"],
            })
        offset += limit

    return holders
