# Changes from bb3ac15046e999e1ad076d84241186135e084757 to HEAD

## Magi full exit: HBD leaves last, and wallet contracts are watched (rulings of 2026-12-24)

These changes answer the fourth review of PR #146. No schema changes.

- **`ALERT: Magi exit RC short` prints every cycle** while a pool removal is
  short of RC. The line names the HBD to add on Magi. Before, the job derived
  "already alerted" from the exit log. It could repeat for 6 hours in one case
  and stay silent for a second shortage.
- **HBD leaves Magi last on a full exit.** HBD provides the RC of the other
  steps. It now waits until no pool holds LP, HIVE is gone, and no bridged
  balance over `min_fee_exit_value_hbd` waits for a manual withdrawal. Before,
  a skipped removal let HBD go, and the removal then had less RC.
- **A full exit has a time window.** The hold stores its end in `exit_by`: 48
  hours for a wallet-contract update, 1 hour for any other `full_exit`
  finding, counted from the last completed check. In the last cycle before the
  end, the job sends the removals, HIVE and HBD, whatever still fails. A hold
  saved at `full_exit` before this change has no window, so its HBD does not
  wait.
- **The check watches the wallet contracts** (`magi_safety.wallet_contracts`):
  the BTC mapping contract, the EVM bridge, and the Ethereum proof verifier. A
  queued update goes to the risk check with the diff of its source. It sets
  `full_exit` unless the verdict is `unchanged` or `decreased` with at least
  medium confidence. **With `magi_risk_assessment.enabled` off, every new code
  version sets `full_exit`.** An owner change does too.
- **A node release on a `full_exit` risk-list file sets `full_exit` when nobody
  can assess it.** Those files secure HIVE and HBD on Magi. Before, such a
  release set `exit_all_pools`, and HBD stayed there. A release that cannot be
  read counts too. **With `magi_risk_assessment.enabled` off, every release on
  such a file sets `full_exit`.** BTC, ETH and USDC still leave only at the high
  confidence bar.
- A change to a pool or the router still never sets `full_exit`.
- **`--accept-baseline` keeps its effect** when a running cycle reads Magi. The
  check reads the baseline after the Magi reads.
- `magi_exit_log` holds back a repeated `SHADOW` or `SKIPPED` row per status, so
  a step that changes from waiting to going out is logged at once.
- `docs/magi_ops.md` corrects five statements about settings, and has a new
  section 4.6 on wallet contracts.

## Broadcast pacing covers every transaction (ruling of 2026-12-22)

Every transaction of every job now goes out at most once per second per
account. Before this change, the limit covered only `custom_json` from
`TokenIssuer`. An exit of seven Magi pools could therefore send seven
`custom_json` in one block, and Hive rejects the 6th and 7th.

- `make_hive` installs the gate on each client's `finalizeOp`, the one nectar
  method that every transfer, vote, reply, reward claim and `custom_json`
  passes through. `throttle_broadcast`, `hold_off_after_block_limit` and their
  constants moved from `hivesbi/issue.py` to `hivesbi/pacing.py`. The interval
  stays 1 second, and the hold-off after a block-limit rejection stays 6
  seconds, now for every job.
- `TokenIssuer`'s own gate on `custom_json` no longer paces. It only marks
  whether an error came before the broadcast. An issuance waits once, as
  before.
- A base-chain HIVE or HBD transfer, such as a refund, is now paced too.
- The vote, claim, reply and memo-transfer jobs already sleep 3 to 6 seconds
  after each broadcast, so their run time does not change.

## Memo replay: a failed row counts toward `--limit`

`hsbi_replay.py --limit 1` went on to the next row when the first row raised an
error. The operator had not checked that row. A failed row now counts, so the
run stops. [docs/replay_memos.md](docs/replay_memos.md) also covers several
`transaction_memo` rows for one transfer.

## LASSECASH cross-pool arbitrage (`hsbi_lassecash_arb.py`)

LASSECASH/HBD trades in two pools on Magi: the LasseCash core contract's own
pool (`vsc1Be4TTjUiHgzhHAfqFn6s3PDAExH2X59fXV`, keys `amm_lc`/`amm_hbd`, no
fee) and the vsc-eco Altera pool (`vsc1BrBFAwZ3Mr8L4ijRqT9RPEPvhK9FWDaYSr`,
swapped through the router `vsc1Brvi4YZHLkocYNAFd7Gf1JpsPjzNnv4i45`). Their
prices drift apart. The new job runs last in `sbirunner.sh` and closes the gap a
little each cycle.

### What a run does

1. Settles the previous trip: once Magi has a verdict (or 30 minutes passed),
   the account's HBD and LASSECASH show which legs landed, the swaps others made
   on either pool show whether someone traded first, and the row gets the
   actual amounts, `failed_legs` and an `outcome_flag` (`matched`, `front_run`,
   `sandwich`, `moved_in_favour`, `refused_min_out`, `unexplained`). A PENDING
   trip is looked up in the account's Hive history after it expires, as the
   companion vote does. A PENDING or BROADCAST trip still unsettled after 6
   hours prints `ALERT: stuck ... LASSECASH arbitrage trip`. The alert reads
   the database alone, so a Magi outage that keeps a BROADCAST trip from
   settling cannot hide it.
2. Reads both pools and plans one round trip: buy LASSECASH where it is cheaper,
   sell it where it is dearer. Each leg is capped at 1% average slippage, the
   size is the smaller cap or the most profitable size if that is smaller, and
   the account keeps at least 100 HBD on Magi.
3. Dry-runs the buy, then the whole trip, then the trip as it will be sent. The
   trip goes out only when the exact dry-run profit is at least 0.001 HBD. The
   sale's minimum out is the HBD in plus that floor, so a trip that lands always
   clears the floor or fails.
4. Broadcasts buy, allowance and sale as one Hive transaction signed with the
   `sbi-tokens` active key, write-ahead PENDING first. It never waits for the
   verdict, and it makes no trip while an earlier one is unsettled.
5. After two `front_run` or `sandwich` flags in a row, a run makes no trip and
   writes a `PAUSED` row instead. That row ends the streak, so the pause lasts
   one run. `PAUSED` is a new value of `lassecash_arb_log.status`;
   `sql/20261216_lassecash_arb.sql` adds it to a table that already exists.

When Magi reports a trip `FAILED`, the row is `FAILED` with `failed_legs =
'both'`, even when the account's balances rose. A rise in that case comes from
another source, such as a curation claim or an exit's pool proceeds, and the
row notes it.

When Magi gives no verdict 30 minutes after the broadcast (always for a row
with no `trx_id`), the balances settle the trip (ruling of 2026-12-21). A
balance change that shows both legs landed confirms the trip only when the HBD
out and the LASSECASH mid match the intent within the outcome tolerance (1
milli-HBD, 1 LASSECASH base unit). Any other such change makes the row `FAILED`
with `failed_legs = 'both'`, zero actual amounts and the `unexplained` flag,
never a front-run flag. `balances_after` keeps the balances read.

The job runs only from `sbirunner.sh`, one instance at a time (ruling of
2026-12-18). Its write-aheads take no lock, so a second instance run by hand
could send two trips on one quote.

### Switches and schema

`config.json` block `lassecash_arb`: `enabled` and `broadcast`, both off in
`config.example.json`. With broadcast off, a run records the trip it would make
as a SHADOW row. The new table `lassecash_arb_log` is in `sql/sbi.sql`, the
docker init schema, and `sql/20261216_lassecash_arb.sql` for production.

`hivesbi/magi.py` gains the reads the job needs: `get_state(..., encoding="hex")`
for the Altera pool's raw reserves, `simulate_calls` (several calls in one dry
run), `account_hbd`, `token_balance`, `transaction_status` and `contract_calls`.

### Shared helpers (PR #143 review F4, approved 2026-12-21)

The vote job and the arbitrage job share one implementation of each helper:

- `hivesbi/lassecash.py` holds `HistoryNotCovered`, `chain_time`,
  `last_irreversible_time`, `expiration_margin`, `tx_expired` and
  `find_in_history`. Both jobs' `find_broadcast` call `find_in_history`, so
  both decide on the same grounds whether the Hive history proves a broadcast
  absent. `chain_time` no longer calls nectar's `parse_time`; it reads the
  same Hive time strings with `datetime.fromisoformat`.
- The arbitrage takes `TX_EXPIRATION_S`, `CONFIRM_TIMEOUT` and
  `BROADCAST_SEARCH_MARGIN` from `hivesbi/lassecash.py`. It keeps its own
  `STUCK_TRIP_AGE`.
- In `MagiClient`, `simulate_call` calls `simulate_calls`,
  `transaction_verdict` calls `transaction_status`, `contract_vote_calls`
  calls `contract_calls`, and `account_hbd` calls `account_balances`. Two
  results change for the vote job: `transaction_verdict` joins the refusal text
  of every failed call with `; ` (it read only the first), and
  `contract_vote_calls` drops a vote that a page shift lists twice.

### Not yet known

- No live Magi numbers could be read while this was built, so the Altera fee is
  estimated from the node's fee module and only the dry run is trusted. Since
  block 112,096,000 the fee is the larger of the protocol tier (8 bps times a
  1x to 2x stabiliser) and the trade's price impact, with no cap; the estimate
  takes the 2x stabiliser and rounds the impact up (`altera_fee_bps`). The
  earlier estimate capped the fee at 1%, which the node no longer does.
- Whether Magi applies the three calls of one transaction all-or-nothing is not
  verified. `failed_legs` will show it.

## Magi safety check (`hivesbi/magi_safety.py`)

The arbitrage keeps HBD, LASSECASH and Altera pool liquidity on Magi, where a
merged rule change can take effect about an hour later. Every run of
`hsbi_lassecash_arb.py` now starts with a safety check that decides the cycle's
level: none (trade), pause, stop (held until an operator clears it), or an exit.

### What it watches

- The code, owner and queued (timelocked) updates of the LasseCash core and
  token contracts (a change stops trading), each held pool (a change pulls that
  pool's liquidity) and the dex router (a change pulls every pool).
- The node release and the consensus line, executor and proposals that at least
  two Magi nodes report. A consensus change, a proposal, or suspended
  processing is a full exit; nodes that disagree stop trading; too few answers
  pause.
- The BTC/ETH/USDC withdrawal addresses in config (a change stops trading and
  the address is never used until accepted), and optionally the node
  deployment's image tags.

The first run records everything as the accepted baseline and pauses.

### Releases and the Claude risk check

A new node release is read file by file from GitHub's compare API. Tests and
docs are logged only. Hard rules read `MainnetConfig()` and `params.go`: a
bridge, vault, signer or consensus setting is a full exit; a fee, activation
height, RC or transaction limit stops trading; a held pool or the router named
on a changed line pulls liquidity. Files on the risk lists go to Claude
(`claude-opus-5-5`, effort high, structured output, server-side refusal
fallback on). The verdict can only add safety: only a high-confidence
"increased" on a bridge, vault or consensus file allows a paid exit; an
unclear or failed check leaves Magi without paid exits on those files, pulls
pool liquidity on execution files and stops trading elsewhere. An "unchanged" or "decreased" verdict, at any confidence,
stops trading on a release that touches a risk-list file, until an operator
clears it; on any other file it pauses one cycle. Reviews are kept in
`magi_risk_review`; a failed one is retried after 10 minutes.

### When trading resumes (ruling of 2026-12-18)

- A contract upgrade (a watched contract's code, or its queued update,
  changes) stops trading or pulls liquidity as before, and the hold now ends by
  itself 24 hours after the upgrade lands. Magi holds a queued update for a
  48-hour cooldown, so a queued update means 72 hours without trading. A later
  upgrade only moves the end later. The upgrade becomes the accepted baseline
  at once. The job prints the resume time each run, in its `ALERT:` line.
- The operator can resume early (`--clear-stop`) or disable trading until
  `--clear-stop` (`--disable-trading`, which also works when nothing is held).
- An operator command that runs while a cycle reads Magi keeps its effect. The
  check reads the baseline after those reads, and the hold only in its last transaction, under a row lock. Before
  this fix, the cycle wrote back its copy from the start: a manual hold became
  a contract-upgrade hold again and ended by itself.
- Every other hold stays until an operator clears it: a consensus change and
  its withdrawal, an owner change, a risk-list release, nodes that disagree,
  and a failed check. A hold that mixes a contract upgrade with any of these
  stays too.

### Exits

Pool liquidity comes out first (`remove_liquidity` for the account's whole LP,
dry-run first, skipped for a cycle if the pool's price moved more than 5% since
the last cycle, because the call takes no minimum out). On a full exit, once no
pool removal goes out in the cycle, HIVE goes back to Hive with
`vsc.withdraw`. HBD (keeping 1 HBD for RC) follows when every other step is
done, or in the last cycle before the time window ends (ruling of 2026-12-24).
A bridged asset whose balance cannot be read prints `ALERT: Magi exit: ...
balance unreadable` and is left out of the cycle; the other steps go out.

Each removal reserves the RC that its dry run needs: 3 times the gas, at least
4,000 (the measured minimum of a swap) and at most 30,000. The fixed 10,000
applies only when the dry run reports no gas. An exit of the seven pools of
2026-12-22 reserves 28,000 RC instead of 70,000. The job reads the available RC
before it sends. A removal that does not fit is `SKIPPED` with the reason `RC
short`, and `ALERT: Magi exit RC short` prints every cycle while a pool is
short.

Exit rows settle like trips. A BROADCAST row settles from Magi's verdict. With
no verdict 30 minutes after the send, and once the transaction has expired, it
becomes `FAILED` (`no Magi verdict`), and the next cycle plans the step again
from fresh positions and balances. A PENDING row, or a BROADCAST row with no
`trx_id`, is looked up in the account's Hive history. A row still unsettled
after 6 hours prints `ALERT: stuck ... Magi exit`. A live exit row that ends
`FAILED` prints `ALERT: FAILED Magi exit`, whether Magi refused it, it ended
with no verdict, or its broadcast never reached the chain. A SHADOW row from a run with
`act` off no longer holds back the live step once `act` is on. BTC, ETH and USDC leave only when worth over 100 HBD (from
their HBD pools) and under a 5% fee, and only after a full-exit finding that
allows a paid exit; their bridge-out call was not verified, so that step only
prints an ALERT. LASSECASH stays on Magi.

### Alerts while a level holds (ruling of 2026-12-21)

At stop or above the job prints one `ALERT: Magi safety level <level> (...)`
line every cycle, with the latest reason. The parenthesis says how the level
ends: `held until an operator runs --clear-stop`, or for a contract-upgrade
hold the resume time and the `--disable-trading` and `--clear-stop` commands.
A pause prints no `ALERT:` line. `journalctl ... | grep ALERT` shows every held
stop and exit level.

### Tracked pools and the exit hierarchy (ruling of 2026-12-21)

On 2026-12-21 a queued router upgrade set the old `exit_altera` level. That
level emptied only the pools in `magi_safety.pools`, which listed the Altera
pool alone. The account held LP in seven pools, because the operator adds
liquidity through the router. The check did not watch the other six pools,
and the router exit would have left them in place.

- **The pools come from the chain.** Each cycle the check reads the account's
  new Magi transactions (`findTransaction` by account, from a cursor in the
  `magi_watch` row `state:pool_scan`). A router `deposit` names the pool
  through the ledger. A direct `add_liquidity` names it as the called
  contract. Every pool found, the trade pool and any `magi_safety.pools` entry
  become rows in `magi_positions`, which is now the registry of tracked pools
  (new columns `source`, `first_tx`, `discovered_at`). When the transaction
  read fails, the check prints `ALERT: Magi pool discovery failed` once and
  goes on with the stored pools. The check saves that alert state before
  its later reads, so a cycle that fails later does not repeat the alert.
  When only the daily full read fails, the check reads from the cursor in the
  same cycle, still finds new deposits, and prints `ALERT: Magi full pool scan
  failed` once. The full read stays due until it works.
- **Only the account's own deposits count.** `findTransaction` by account
  also lists transactions that other keys or accounts signed (on 2026-12-21,
  229 of 621). A deposit counts only when `hive:<account>` is among its
  required (active) auths. All seven pools found that day pass the filter.
- **One read never loses a pool.** A contract that took a deposit but reads
  with no assets stays a candidate and is read again each cycle, for up to 3
  reads. The check reads the whole transaction history again every 24 hours,
  and then gives each dropped contract 3 more reads (ruling of 2026-12-22).
  A candidate leaves the scan state only in the transaction that saves its
  position, so a read that fails later in the cycle never loses it.
  A router deposit that names no pool prints `ALERT: Magi deposit <trx> names
  no pool in its ledger` once.
- **An unreadable pool is skipped, not the whole check** (ruling of
  2026-12-21, PR #146 review). When one pool's state read fails, or a known
  pool reads with no assets, the check prints `ALERT: Magi pool <id> could
  not be read` once, pauses trading, keeps watching that pool's contract with
  its stored exposure, and plans no removal from it until it reads again. The
  other pools' exits go on. Before, one failed pool read paused the check and
  planned no exit at all.
- **A failed contract read pauses, and never counts as a change** (ruling of
  2026-12-22, second PR #146 review). Magi answers `findContract` for an
  unknown id with no row and no error. The check took that answer as empty
  code and owner, so an empty answer for the router set `exit_all_pools`. Now
  the check pauses, keeps the baseline and reads again next cycle. It prints
  `ALERT: Magi contract <id> (<role>) could not be read` once. For a pool, the
  exits go on. For the LasseCash core, its token or the router, the check
  ends and plans no exit that cycle.
- **The exits are a hierarchy.** A change to one pool's contract empties that
  pool (`exit_pool`). A change that reaches every pool (the router, contract
  execution in a node release, an unreadable release) empties every tracked
  pool with LP. That level is renamed `exit_all_pools`. Its stored number is
  unchanged, so a hold saved before the rename stays at the same level. Its
  exits now cover every tracked pool with LP, not only the pools in
  `magi_safety.pools`: with `magi_safety.act` on, the router hold of
  2026-12-21 removes LP from all seven pools from the second cycle after the
  deploy. The `risk_paths` key `exit_altera` still reads as `exit_all_pools`.
- **The LasseCash core pool is never exited.** Its liquidity rewards are
  time-weighted. A change to the core contract stops trading only. An id of
  the core, its token or the router in `magi_safety.pools` is ignored.
- **An update queued before LP appears is a finding.** The check raises
  `exit_pool` in the cycle where it first sees LP in a pool that has an update
  queued, also when that update is already the baseline. Before, the check
  raised nothing until the new code was live.
- **LP that vanishes in the cycle of a contract change is a finding.** A pool
  counts as exposed when the account held LP in the last reading, not only
  when it holds LP now.
- **A change to a pool without LP is not a finding.** The check still watches
  the pool and takes the new value as baseline. The trade pool is the
  exception: a change to it stops trading even without LP.
- **A pool read for the first time waits one cycle before its removal,** so
  the price guard has an earlier reading to compare with.
- `magi_safety.pools` is now `[]` in `config.example.json`. It only adds
  pools.

### Switches, schema and operation

- The job runs when `lassecash_arb.enabled` or `magi_safety.enabled` is on;
  `lassecash_arb.enabled` gates only the trade phase.
- `magi_safety.enabled` runs the check; `magi_safety.act` lets exits sign;
  `magi_risk_assessment.enabled` turns on the Claude check. All off in
  `config.example.json`. `lassecash_arb.broadcast` is now refused unless
  `magi_safety.enabled` is on.
- The Anthropic key comes from `ANTHROPIC_API_KEY` in the runner's environment
  (`EnvironmentFile=-/etc/hive-sbi/anthropic.env` in
  `systemd/sbirunner.service`), never `config.json`. `anthropic` is added to
  `setup.py` and `requirements-dev.txt`, pinned at 2.22.0 in
  `constraints-prod.txt`, and imported only when the check runs.
- New tables `magi_watch`, `magi_risk_review`, `magi_positions` and
  `magi_exit_log` (`sql/20261216_magi_safety.sql`, `sql/sbi.sql`, the docker
  init schema). `sql/20261221_magi_pool_registry.sql` adds the registry
  columns to `magi_positions`.
- `python3 hsbi_lassecash_arb.py --accept-baseline` accepts every value last
  seen; `--clear-stop` lifts a held stop or exit; `--disable-trading` holds a
  stop that only `--clear-stop` lifts.
- `hivesbi/magi.py` gains `node_info`, `find_contract`,
  `pending_contract_updates`, `account_balances` and `account_transactions`.

### Not yet known

- The node GraphQL fields and the `remove_liquidity` and `vsc.withdraw`
  payloads come from go-vsc-node 8fdaff4 and dex-contracts source; no live node
  could be queried while this was built. On 2026-12-21 a read-only check
  against `api.okinoko.io` confirmed the `findTransaction` by-account shape,
  and Magi's dry run accepted `remove_liquidity` for the account's whole LP
  in each of the seven pools. The `vsc.withdraw` payload is still unverified.
- If the runner stops completely, nothing alerts: the check only runs inside it.
- A Claude API outage during a release on a risk file stops trading until an
  operator clears it.

## Token issuance: pacing at the broadcast, and pre-broadcast errors fail

Production still logged `HIVE_CUSTOM_OP_BLOCK_LIMIT` rejections on
`hsbi_token_snapshot.py` at one issuance per second.

### The throttle runs at the custom_json call

`TokenIssuer` now installs a gate on its own `Hive` instance's `custom_json`.
nectarengine's `Wallet.issue` and `Wallet.transfer` query the Hive Engine API and
the recipient's Hive account before they call `custom_json`. Before this change,
`throttle_broadcast` ran ahead of those lookups. A slow lookup followed by fast
lookups therefore put several broadcasts in one block, although the average
stayed at one per second. The gate measures the 1-second interval at the
broadcast itself. `BROADCAST_MIN_INTERVAL` stays at 1.0.

### A block-limit rejection holds the account off for 6 seconds

The 5-op limit counts the account's ops in the node's pending pool that no block
includes yet. After one rejection, each broadcast 1 second later fails the same
way until a block includes those ops, and each failure skips a member for the
cycle. A missed block (6 seconds) causes this state at one op per second. The gate
now calls `hold_off_after_block_limit` on a rejection, and the next broadcast
waits `BLOCK_LIMIT_HOLD_OFF` (6 seconds, two blocks). The rejected row still
settles as FAILURE and re-issues next cycle.

### A transient error before the broadcast settles the row as FAILURE

An error from a lookup (for example a Hive Engine API timeout) happens before any
operation is signed. Before this change, its text carried no proof of
non-inclusion. A pik or Pending Balance Conversion row therefore stayed PENDING
and blocked that member's dividends until an operator cleared it. `TokenIssuer`
now raises `NotBroadcastError` for a transient lookup error. Its message starts
with `NEVER_BROADCAST_PREFIX` (`HSBI_NEVER_BROADCAST: `), and
`never_reached_chain` accepts that prefix at the start of a message only.
`record_broadcast_error` fails the row at once, and the next-cycle sweep fails
any row that still carries the prefix. The next cycle re-issues a failed pik,
Pending Balance Conversion or Management row.

`hivesbi.issue.is_transient_lookup_error` decides which lookup errors are
transient. It follows the `raise ... from` chain and accepts these errors:

- transport errors: `httpx.HTTPError`, `TimeoutError`, `ConnectionError`;
- retry exhaustion: nectarengine `RPCErrorDoRetry`, the endpoint pool's
  `RuntimeError("All configured Hive Engine nodes are temporarily unavailable...")`,
  and hive-nectar `RPCConnection`, `RPCErrorDoRetry`, `NumRetriesReached`,
  `CallRetriesReached`, `WorkingNodeMissing` and `TimeoutException`;
- an `RPCError` from either library whose text starts with `Not Extended` or
  `Client returned invalid format. Expected JSON!`.

A permanent lookup error passes unchanged. Examples are `MaxSupplyReached`,
`TokenIssueNotPermitted`, `TokenDoesNotExists`, `InvalidTokenAmount` and
`AccountDoesNotExistsException`. Any unknown error class also passes unchanged.
Such a row stays PENDING, and `ALERT: stuck PENDING issuance` reports it after
6 hours. Without this rule, a permanent error would add one silent FAILURE row
for every member in every cycle. The lead developer ruled this on 2026-12-02.

An error at or after the `custom_json` call passes unchanged. A timeout there can
still be on chain, so its row stays PENDING and `ALERT: stuck PENDING issuance`
reports it after 6 hours, as before.

The check fails closed. `TokenIssuer._engine_call` labels an error only when the
engine wallet's `custom_json` is the gate. Without the gate, the flag cannot
prove that no broadcast ran, so every error passes unchanged. A test now builds
`TokenIssuer` through `__init__` and checks that `__init__` installs the gate.

### A Unit Conversion row stays PENDING on every error

Nothing re-issues a Unit Conversion, because the source transfer op is never
reprocessed, and the sender's units are already debited. A FAILURE row would
leave the member unpaid, and `warn_stuck_pending` reads only PENDING rows, so no
alert would print. `hivesbi.parse_hist_op.issue_unit_conversion` now records
every error with `record_pending_error`, including a block-limit rejection and a
never-broadcast error. Before this change, a block-limit rejection settled the
row as FAILURE. `fail_pending_with_proven_non_inclusion` skips Unit Conversion
rows. The stuck-row alert reports such a row after 6 hours, and an operator
settles it.

The operator never marks a Unit Conversion row FAILURE. If the recipient holds no
matching issuance, the operator issues the row's units by hand and marks the row
SUCCESS with that transaction's `trx_id`. `warn_stuck_pending` appends this
instruction (`UNIT_CONVERSION_ALERT_ACTION`) to every Unit Conversion alert line.

## LasseCash companion vote (`hsbi_lassecash_vote.py`)

LasseCash pays post rewards from a contract on Magi (formerly VSC). A Hive vote
never reaches that contract; only a `vsc.call` custom_json with action `vote`
counts. The new job casts that call from `sbi-tokens` on root posts that carry
the `lassecash` tag, by members whose L-Shares meet the contract's viral
threshold. The call is its own Hive transaction; the SBI Hive vote and
`hsbi_upvote_post_comment.py` are unchanged.

### Candidates and the 24-hour cap

- A post with the SBI Hive vote qualifies at once and bypasses the cap. It goes
  ahead of every post without the Hive vote, so it gets the L-cash vote in the
  same pipeline run unless an earlier vote is unsettled or RC is short.
- A post without the SBI Hive vote qualifies when the upvote job's 24-hour
  window closes. It gets the L-cash vote only when the author's last L-cash vote
  attempt (`broadcast_at`) is at least 24 hours old. A broadcast that provably
  never reached the chain does not start the cap.
- The job reads the post's own Hive votes, because `posts_comments.voted` can stay
  0 after a pooled SBI vote late in the window.
- A post without the Hive vote gets no L-cash vote when the stream's blacklist
  skipped it, or when the member is excluded from SBI votes (`blacklisted`, or
  `hivewatchers`/`buildawhale` with `blacklisted` NULL), as in the upvote job.
- Every candidate leaves the queue 3 days after posting.

### Staker list on the token cycle

`hsbi_token_snapshot.py` calls `refresh_lassecash_stakers` last inside its cycle
gate. The refresh reads `shr_hive:<member>` for every member from Magi and writes
`lassecash_stakers`. It skips itself when the list is younger than
`share_cycle_min`, because the high-VP regime opens the gate about every 15
minutes. It never raises, so a Magi outage cannot affect issuance. The vote job
reads only this table and adds no member scan to the vote loop.

### Every vote is dry-run first

The contract checks no tag, no post existence and no age: a dry run registered a
permlink that does not exist on Hive. The SBI-side tag check is therefore the
only guard against paying non-LasseCash posts. Before each broadcast the job runs
`simulateContractCalls`, so the contract's own code decides threshold, window
and vote power. "author needs" and "voting has closed" refusals skip the post;
other refusals defer it for up to 3 days. A dry run that reports success without
`gas_used` is a Magi error, and the post stays QUALIFIED: the `rc_limit` would
fall to the 1,500 floor, and a registering vote needs about 4,300.

### Weight and RC

Weight = (30-day regeneration of the post's meter) / (votes charged to that
meter in the last 30 days, this one included), clamped to 1..100. A charged vote
is a broadcast attempt that Magi did not fail, or a BASELINE row from the
backfill. Viral budget 4,285 weight-percent, deep 1,000. Magi reserves the whole
`rc_limit` for 5 days, so the limit is 3x the simulated cost (floor 1,500,
ceiling 30,000), as lassecash.com sizes it.

A dry run reads committed Magi state, so it misses every vote Magi has not
applied yet. The job therefore casts at most one vote per run, and none while an
earlier vote is PENDING or BROADCAST. It tries Hive-voted posts first, then the
oldest post first.

### Rows and settlement

`lassecash_votes` records each post as QUALIFIED or IGNORED (untagged), then
PENDING (write-ahead, with `broadcast_at`) and BROADCAST. The vote record `pv_`
or the Magi verdict settles a row as SUCCESS or FAILED. A BROADCAST row without
a verdict after 30 minutes is FAILED. A PENDING row is not retried on a timeout
alone: after 30 minutes, when its transaction (300-second expiration) has
expired, the job searches the `sbi-tokens` account history for the call. A
found call makes the row BROADCAST with its trx id. A missing call returns the
post to QUALIFIED only when the history covers the transaction's whole life:
the node's last irreversible block is past the expiration plus a 10-minute
margin, and the walk reaches an operation older than the search start. A node
can answer a lagging or an empty history, and nectar walks an empty answer as an
account without operations. Such a history, or a lookup error, leaves the row
PENDING. `broadcast_at` is the time of the write-ahead, not the start of the
run, so the dry runs before the vote do not shift the expiration that the search
assumes. A PENDING row older than 6 hours prints
`ALERT: stuck PENDING L-cash vote` on every run, as `hsbi_token_snapshot.py` does
for a stuck issuance: no vote goes out while the row is PENDING. A post where
`sbi-tokens` already voted is SKIPPED, because a second call replaces the weight
and spends vote power again.

`authorperm` and `permlink` compare case-sensitively (`utf8_bin`), as Hive
permlinks do, so two posts whose permlinks differ only in case are two rows. An
error on one row or one post never stops the others, and a failed phase never
skips the next one.

### Backfill: every Magi read before the first insert

`backfill_baseline` runs `get_state` and `contract_vote_calls`, and builds the
whole report, before it inserts the first row. A Magi failure then leaves the
table untouched, so a rerun replays every post and prints the report again.
Inserting first committed the rows and made every later run skip those posts as
known, which printed an empty report for good, and deploy step 5 reads that
report.

### Magi node failover

The Magi client moves the node that answered to the front of its list. A node
that hangs therefore costs one 20-second timeout per client, not one per query.
On 2026-10-23 `api.vsc.eco` failed by connect timeout, not by refusal. A
truncated answer (`http.client.IncompleteRead`, not an `OSError`) or an answer
that is not a JSON object also moves the query to the next node. So does an
answer with GraphQL errors and no data: one node can lack a schema field or
fail a resolver while the other nodes answer. An answer with data and GraphQL
errors still raises `MagiError` without trying another node.

### Deploy

Run every step on the production host, in `/root/steembasicincome`. The job is
off until step 3, and it signs nothing until step 6.

**Preconditions**

- `sbi-tokens` holds at least 1,000 L-Shares. The contract's viral threshold
  applies to the voter, not only to the author.
- `sbi-tokens` has a posting key in the `steem_keys` table of the `sbi`
  database, with `key_type = 'posting'`. Without that row the job prints
  `no posting key stored for sbi-tokens; not voting` and casts nothing.
- `sbi-tokens` has available RC on Magi. A registering vote reserves about
  4,300 RC for 5 days, and the job defers when available RC is below the
  `rc_limit` it sized. The operator raises RC by adding HBD on Magi.
- The host reaches all three Magi nodes in `config.json` `lassecash.magi_nodes`.

**Step 1 - deploy the code**

```sh
cd /root/steembasicincome && git pull
```

`sbirunner.sh` gains `hsbi_lassecash_vote.py` as step 10, after
`hsbi_upvote_post_comment.py`. The systemd unit is `Type=simple` with
`Restart=always`, so the runner re-reads `sbirunner.sh` on its next restart.
Run `systemctl restart sbirunner` to pick the new step up at once.

**Step 2 - create the two tables**

Apply only the `lassecash_stakers` and `lassecash_votes` blocks of
`sql/sbi.sql` to the `sbi` database. Do not apply the whole file: it holds a
`CREATE TABLE` for every table in the schema.

```sh
mariadb sbi -e "SHOW TABLES LIKE 'lassecash%';"
```

Both tables must appear. `DEFAULT CHARSET=utf8` resolves to `utf8mb3` on
MariaDB 10.11, which matches the rest of the schema.

**Step 3 - add the config block, with signing off**

Copy the `lassecash` block from `config.example.json` into `config.json`, and
set `enabled: true` and `broadcast: false`. `enabled` turns on both the vote
job and the staker refresh in `hsbi_token_snapshot.py`. `broadcast` is the
separate switch that lets the job sign. With `broadcast: false` the job
qualifies posts, dry-runs them on Magi and reports the vote it would cast.

**Step 4 - seed the weight baseline**

```sh
python3 -u hsbi_lassecash_vote.py --backfill 2>&1 | tee /root/lcash-backfill.log
```

Requirements and behaviour of `--backfill`:

- It needs step 2 and step 3. It reads `enabled`, and it returns at once when
  `enabled` is false.
- It never signs, whatever `broadcast` says, so it is safe to run while
  `sbirunner` loops. Do not run the job *without* `--backfill` by hand at any
  step: the write-ahead assumes one instance at a time.
- It refreshes `lassecash_stakers` itself. Waiting for `hsbi_token_snapshot.py`
  is unnecessary.
- It replays member root posts from 30 days ago up to the 3-day candidate
  window through the candidate rules and the cap. Counted posts become
  `BASELINE` rows, capped posts `SKIPPED` rows. Posts inside the candidate
  window stay for the live job.
- It reads live Magi and live Hive. A Magi failure leaves no row behind, so a
  rerun replays every post and prints the whole report again.
- **Capture the output.** A rerun after a *successful* run skips every post as
  known and prints an empty report. The report cannot be rebuilt afterwards.
- Rerun it when the log holds `not loaded, rerun the backfill later` lines.
  Those posts have no row yet, so the rerun picks them up.

**Step 5 - check the report before enabling signing**

Read three lists in `/root/lcash-backfill.log`:

1. `registered but untagged: check the tag rule` - this list must be empty.
   The contract reads no Hive post: it checks no tag, no post existence and no
   age. The SBI-side tag check is the only guard against paying a
   non-LasseCash post out of the pool. An entry here means a post that the
   contract already pays and that the tag check rejects, so the tag rule and
   that post need review before any vote goes out.
2. `tagged, not registered (no LasseCash vote yet)` - informational. These are
   the posts the live job would have voted.
3. `tagged and registered on the contract` - informational.

```sh
mariadb sbi -e "SELECT status, COUNT(*) FROM lassecash_votes GROUP BY status;"
```

Expect `BASELINE` and `SKIPPED` rows only. Any other status means the live job
ran before step 6.

**Step 6 - turn signing on**

Set `broadcast: true` in `config.json`. The next pipeline cycle casts at most
one vote.

**Step 7 - watch the first cycles**

```sh
journalctl -u sbirunner -t sbirunner --since '-1h' | grep -E 'hsbi_lassecash_vote|ALERT'
```

- `voted <authorperm> at <weight>% (rc_limit N, trx ...)` is one cast vote.
- `ALERT: stuck PENDING L-cash vote` means a write-ahead row has stayed
  `PENDING` for more than 6 hours. No vote goes out while any row is `PENDING`
  or `BROADCAST`, so that line stops every later L-cash vote until an operator
  settles the row.
- `RC short (N < M); deferring` means `sbi-tokens` needs more RC on Magi.

**Rollback**

- `broadcast: false` stops signing and keeps qualification and settlement.
- `enabled: false` stops the vote job and the staker refresh. The two tables
  and their rows stay, so re-enabling resumes from the same baseline.
- Neither switch touches the SBI Hive vote or `hsbi_upvote_post_comment.py`.

## Token issuance: settled-row shape and sweep guard (PR #140 review)

Three review findings on the block-limit work above. All three are in the paths
that move a row off PENDING; none change what is allowed to move it.

### A settled FAILURE row no longer keeps the `PENDING` trx_id

`insert_pending_issuance` stamps `trx_id = 'PENDING'` because the transaction id
is not known yet, and neither `mark_issuance_failure` nor the sweep used to
replace it. Before this PR nothing ever moved an intent row to FAILURE, so every
one of prod's 84 FAILURE rows carries `'N/A'` — which is how "no transaction
exists" is spelled in this table, and what the PR's own measurement relies on.
Both paths now write `UNCAPTURED_TRX_PLACEHOLDER`, so that invariant still holds
after deploy and a settled row cannot be misread as in-flight.

### The sweep only ever moves PENDING -> FAILURE

`fail_pending_with_proven_non_inclusion` SELECTs matching rows and then UPDATEs
them by id. The SELECT reads a snapshot; the UPDATE reads current committed data.
A row another connection settled as SUCCESS in between would have been flipped to
FAILURE — and its balance is already debited, so the member would lose the tokens
while the log denied they were ever issued. `AND status = 'PENDING'` on the UPDATE
closes it. The count now comes straight from `rowcount` rather than falling back
to `len(doomed)`, so a row that settled underneath is reported as not-failed
instead of counted as failed.

### Docstrings match the code

`issue_balance_tokens`, `has_issuance_for_source`, the marker comment in
`issuance_log`, and the tests module header all still described reconciliation
completing rows from chain history — machinery this PR deletes.

### Tests

50 -> 57. The three new `SettledRowShapeTests` are mutation-verified: each fails
against the pre-fix code, and the race test simulates the window by settling the
row between the sweep's SELECT and its UPDATE.

`DefaultIssuerCacheTests` covers `get_default_token_issuer`'s caching, which was
added by this PR untested: built once and reused, shared by
`issue_default_tokens` (the Unit Conversion entry point), and — importantly — a
failed construction is NOT cached, so one bad moment at startup cannot make every
issuance for the rest of the run fail. The last test records what the cache does
not do: it has no invalidation, so a permanently broken issuer stays in place.
That is the accepted trade, since nectar owns reconnection and node failover
beneath `TokenIssuer`, and it is now written down where it can be revisited.

## Token issuance: chain lookups removed, no DDL (PR #140)

The previous commit reduced reconciliation from a bulk chain scan to a per-row
Hive Engine lookup. Production data says that lookup has never had a row to act
on, so it is removed too, and with it the only reason this PR needed a schema
change.

**The measurement** (prod, 2026-08-21) — `token_issuance_log` holds 322,562 rows:
322,430 SUCCESS, 84 FAILURE, 48 PENDING.

- All 48 PENDING carry a `HIVE_CUSTOM_OP_BLOCK_LIMIT` error. Zero carry any other
  error, and zero carry none at all.
- `fail_pending_with_proven_non_inclusion` therefore fails all 48 from what is
  already stored on the row, before any lookup runs. It costs one read and 48
  keyed updates and no network.
- So `resolve_pending_issuances` selected from an empty set. Every row it exists
  to settle had already been settled by the check in front of it.
- The 84 `trx_id = 'N/A'` rows are exactly the 84 FAILUREs (31 abc + 53 pik): a
  failed broadcast has no transaction, so the placeholder was written on failure.
  There are no SUCCESS rows with an uncaptured trx_id, which means the
  uncaptured-sibling guard could never match either.

### Removed

- `resolve_pending_issuances` and `_complete_balance_issuance_effect`, with
  `CHAIN_MATCH_WINDOW`, `MATCH_CLOCK_SKEW`, `MAX_RESOLUTION_LOOKUPS`,
  `RESOLUTION_TIME_BUDGET` and `RESOLVABLE_RATIONALES`.
- The Hive Engine history client in `hivesbi/issue.py` — `get_history_url`,
  `_get_history_page`, `fetch_issues_to_recipient`, the `HISTORY_*` constants and
  the `_history_url_cache`. This existed only to serve resolution.
- The `httpx` dependency, from both `setup.py` and `requirements-dev.txt`. It was
  added by this PR and nothing else uses it, so both files are now byte-identical
  to `main`.
- `record_resolution_attempt`, and the queue rotation it stamped.

`hsbi_token_snapshot.py` 612 -> 373 lines (782 on `main`), `hivesbi/issue.py`
379 -> 236 (181 on `main`), tests 1352 -> 859 (1203 on `main`). 20 tests removed,
one added.

### Schema

**None.** This PR now ships no DDL at all.

`last_resolution_attempt` and `idx_status_attempt` are dropped from
`docker/mariadb/init/01-sbi-schema.sql`, which is again identical to `main`, and
step 5 is gone from `sql/PROD_RUNBOOK_virtual_tokens.sql`. Step 4 (#139's
`source_trx_id`) was confirmed applied in prod on 2026-08-21, so every step in
that runbook is now live and it stands as a record rather than a deploy step. The
runbook keeps one new query: a pre/post-deploy count of PENDING rows by proven
cause, so the operator can confirm the first cycle cleared what it should.

### What this gives up

A PENDING row whose recorded error does *not* prove non-inclusion — a timeout, a
transport failure, a process killed between broadcast and the outcome write — is
now held PENDING until an operator settles it. It blocks that member's dividends
for that rationale while it sits there, and `warn_stuck_pending` prints it every
cycle once it is 6h old.

That is the deliberate trade. Settling such a row automatically means asking a
node chosen at runtime whether an issuance exists and then minting or debiting on
its answer; a wrong answer is unrecoverable in both directions, and the guard
against a lying node was itself untestable against real data. An unpaid member is
recoverable, a double mint is not. `warn_stuck_pending`'s docstring now says what
evidence to gather and what to write. No row of this kind has occurred in prod.

`PureLogicTests.test_no_chain_history_client_is_reachable` fails if a lookup
helper comes back, so the decision has to be re-argued rather than drifted into.

## Token issuance: reduced to the remit (PR #140)

The two commits above fixed the stall, then grew a chain-reconciliation engine
around it. This one removes everything in that engine that does not change a
token outcome. Net: `hsbi_token_snapshot.py` 1096 -> 612 lines, the test file
2032 -> 1352, and the cost of a reconciliation pass drops from an unconditional
walk of up to 10,000 issuer ops every cycle to zero requests when nothing is
stuck.

**The remit, written down so the next change can be checked against it.** Four
paths issue HSBIDAO, and each already retries safely on its own. What none of
them survives is an issuance that reached the chain while the record that would
stop it being repeated did not get written:

| Path | Ledger of record | Only economically meaningful failure |
| --- | --- | --- |
| pik | `tokenholders.pik` | issued, not debited -> reissued next cycle -> **double mint** |
| Pending Balance Conversion | `tokenholders.abc_pik` | same -> **double mint** |
| Management | `SUM(units)` in this log | issued, not logged -> cap undercounts -> **management overpaid** |
| Unit Conversion | `source_trx_id` guard | same source op processed twice (already guarded) |

For pik and Pending Balance Conversion the log row is *not* the ledger — the
balance column is. The balance is debited only in the same transaction that
records SUCCESS, so a broadcast that fails leaves it intact and next cycle simply
reissues. The log row exists purely to carry enough information to perform that
debit later if the process died between broadcast and debit.

So the only question this code needs to answer, one row at a time, is **"did
recipient R receive exactly U HSBIDAO from us in [T - skew, T + window]?"**
`fetch_issues_to_recipient` answers it in one small request.

### Removed

- **The bulk chain scan and everything it needed.** `fetch_recent_chain_issuance_scan`,
  `fetch_recent_chain_issuances`, `_parse_engine_issue`, `_unwrap_history_op`,
  `reconcile_issuances`, `_match_pending_rows_to_chain`, `_find_logged_success_for_chain_issue`,
  `_chain_issue_matches_pending`, `_chain_issue_matches_logged_success`,
  `_chain_sort_key`, `_rank_by_proximity`, `_proximity_is_tied`, and the constants
  `CHAIN_SCAN_LOOKBACK`, `HISTORY_SCAN_LIMIT`, `SCAN_TRUNCATION_MARGIN`.

  It walked the issuer's whole `custom_json` stream and matched it against the log
  in bulk. That is the operation that caused #138 (every Unit Conversion
  duplicated under a bogus `reconciled` rationale), and every subsequent release
  has spent its review budget on the machinery built to make bulk matching safe:
  coverage windows, issue-first matching, proximity ranking, tie-breaks,
  contested rows. None of it changes a token outcome. Chain transactions carry no
  rationale, so which trx_id lands on which log row is audit metadata; every
  candidate carries the same units by construction, so a swapped attribution
  costs audit precision and never tokens.

  Worse, the bulk matcher *manufactured* the ambiguity it then managed: matching
  issue-first across all rows can hand a chain issue to the wrong PENDING row,
  and because SUCCESS triggers `_complete_balance_issuance_effect`, that debits
  the wrong member's balance. The per-row question cannot produce that error at
  all — it is scoped to one row by construction.

- **`N/A` placeholder completion.** `complete_uncaptured_success` and the Pass-1
  loop that fed it. nectar's `TransactionBuilder.broadcast` sets
  `ret["trx_id"] = sign_ret.id` whenever the RPC reply lacks one, and
  `Wallet.issue` returns that dict unchanged, so `UNCAPTURED_TRX_PLACEHOLDER` is
  unreachable on new rows. The one guard kept for it (a legacy `N/A` sibling with
  a claim on the same issue) is kept because it prevents a double debit on rows
  written before that was true, and is now labelled as legacy-only.

- **The unexplained-issuance report.** An on-chain issuance with no log row is
  self-correcting for Management: `sync_tokenholders` refreshes `outstanding`
  from chain, so unlogged supply raises the 10% base and management receives its
  share automatically. Reporting it changed nothing.

- **The truncation alert** and the `complete` / `covered_since` / `covered_until`
  coverage protocol. With no bulk walk there is nothing to truncate.

### Kept, and why

- `throttle_broadcast` — removes the *cause* of the stall (the 5-custom_json
  per-block limit). Worth more than every resolver downstream.
- `never_reached_chain` / `record_broadcast_error` / `fail_pending_with_proven_non_inclusion`
  — classify the common failure at broadcast time and retroactively, at zero
  network cost. These alone fix the reported production bug.
- `resolve_pending_issuances` (was `resolve_pending_beyond_scan`) — the per-row
  lookup, with its row cap, time budget and `last_resolution_attempt` rotation.
  **Superseded:** removed entirely by the entry above.
- The write-ahead insert, debit-in-the-same-transaction-as-SUCCESS,
  `has_issuance_for_source`, and the Management cap counting SUCCESS + PENDING.

### Changed

- **Unit Conversion is excluded from resolution** (`RESOLVABLE_RATIONALES`). It
  has no balance to debit and nothing ever retries it — the source transfer op is
  not reprocessed — so every possible verdict is an economic no-op, while a wrong
  SUCCESS would permanently deny a member the units they converted. Previously
  those rows consumed the 200-lookup budget and competed with pik/abc rows that
  do matter. A stuck Unit Conversion row is an operator matter; `warn_stuck_pending`
  announces it.
- **`fetch_issues_to_recipient` re-checks `symbol` locally.** It was passed as a
  query param and trusted, while the time window next to it was deliberately
  re-checked against exactly the same risk — the history endpoint comes from a
  beacon at runtime. A node that ignored `symbol` would return the recipient's
  other Hive Engine tokens; one carrying the same numeric quantity would mark the
  row SUCCESS and debit a balance for HSBIDAO never received.
- **Multiple candidates pick by `(nearest, trx_id)`**, a total order, replacing
  proximity ranking plus a separate tie-break. The old tie-break re-sorted *every*
  candidate by trx_id rather than just the tied ones, so with three candidates and
  a tie between the closest two it could select the furthest.
- `MAX_BEYOND_SCAN_LOOKUPS` -> `MAX_RESOLUTION_LOOKUPS`,
  `BEYOND_SCAN_TIME_BUDGET` -> `RESOLUTION_TIME_BUDGET`.

### Schema

Unchanged from the previous commit — `last_resolution_attempt` and
`idx_status_attempt` are still required, and step 5 of
`sql/PROD_RUNBOOK_virtual_tokens.sql` is still the prod DDL. It must still be
applied **before** the code deploy.

**Superseded:** the entry above removes both objects and step 5. This PR ships no
DDL.

## Token issuance: block-limit stall

Symptom: an account with regular Pending Balance Conversions stopped being paid.
Its last attempt held `error_message = "Assert Exception:insert_info.first->second
<= HIVE_CUSTOM_OP_BLOCK_LIMIT: Account hivesbi already submitted 5 custom json
operation(s) this block."`, stayed PENDING for a week, and blocked every later
conversion for that member (`issue_balance_tokens` skips a member holding a live
PENDING row for the same rationale).

- **A provably-rejected broadcast now fails its row immediately.** Hive asserts
  away the 6th `custom_json` an account submits in one block, so that operation can
  never appear on chain and there is nothing for reconciliation to discover.
  `record_broadcast_error` fails the row on such errors and the next cycle simply
  re-issues; balances are untouched, so the retry pays the full amount. Ambiguous
  errors (timeouts, transport failures, anything unrecognized) still stay PENDING —
  failing a row that did reach the chain would mint the tokens twice. The marker
  list is `hivesbi.issuance_log.NEVER_REACHED_CHAIN_MARKERS`; the bar for adding to
  it is that the node rejected the operation deterministically before inclusion.
- **One unreachable PENDING row no longer blocks every other row.** A scan that ran
  out of op budget before reaching its cutoff used to report
  `covered_since=None`/`complete=False`, and `reconcile_issuances` gated *all*
  failure-resolution on that scan-wide flag. Because the lookback is extended to
  cover the oldest PENDING row, one row older than the scan could reach made every
  later pass truncate — so nothing could ever resolve, for anyone, and the condition
  reinforced itself as the row aged. A truncated scan now reports the span it
  actually walked (`covered_since = oldest op inspected + one block`), coverage is
  judged per row, and the `scan_complete` parameter is gone.
- **A stuck row is failed from its own recorded error, for free.**
  `record_pending_error` stores the raised broadcast error on the row, so a row
  stranded before `record_broadcast_error` existed already carries the proof of its
  own rejection. `fail_pending_with_proven_non_inclusion` applies the same marker
  list to `error_message` in one UPDATE with no network at all, and runs first in
  every reconciliation pass. It is the same decision `record_broadcast_error` makes
  at broadcast time, made late — so adding a marker also retroactively clears
  historical rows carrying that error.
- **The scan window no longer grows.** It used to be widened to cover the oldest
  PENDING row, which scaled the op budget with it and pinned it at its ceiling on
  every cycle for as long as one unresolvable row existed — tens of thousands of
  ops (`history_reverse` batches 1000 per call) re-walked each pass to rediscover
  a single row's fate. The lookback is now fixed at `CHAIN_SCAN_LOOKBACK`, so an
  ordinary cycle exits at `reached_cutoff` after a few hundred ops.
  `HISTORY_SCAN_HARD_LIMIT` and the extension are gone.
- **Rows older than the scan's reach are resolved individually against Hive
  Engine.** `resolve_pending_beyond_scan` asks the Hive Engine history API whether
  one specific issuance exists, scoped to the recipient, the symbol and that row's
  own 35-minute match window (`fetch_issues_to_recipient`). Cost is one small
  request per stuck row regardless of its age, where the bulk scan's reach is
  bounded by issuer op volume. Reaching this path means the row carries no proof of
  its own fate — the sweep above has already failed everything that does — so what
  is left is a timeout, a transport failure, or a process that died between the
  write-ahead insert and either outcome write.
  - The row's window is re-checked **locally** rather than trusted to the remote
    `timestampStart`/`timestampEnd`: the history endpoint is chosen from a beacon at
    runtime, and a node that silently ignored those params would return the
    recipient's most recent issues instead. Matching one of those would mark the row
    SUCCESS and debit a balance against an issuance never made for it.
  - Lookups run **outside** the reconciliation transaction (each can block for the
    httpx timeout) and are capped at `MAX_BEYOND_SCAN_LOOKUPS` rows **and**
    `BEYOND_SCAN_TIME_BUDGET` of wall clock per pass, least-recently-attempted
    first, so a backlog drains over consecutive cycles.
  - `covered_since=None` — the scan's own history fetch failed — now means "no row
    is covered" rather than "resolve nothing": this path does not depend on that
    scan, and skipping it would let one failing API disable resolution for everyone.
  - Uncertainty leaves the row PENDING: untrusted response, unelapsed match
    window, an issue outside the row's window, or an uncaptured sibling with a claim
    on it. Multiple candidates are resolved by proximity, not deferred — see below.
- **Broadcast pacing moved to the issuer.** The 5-per-block budget belongs to the
  issuer account across the whole process, not to any one loop, so the previous
  "sleep 3s every 5 issuances" inside `issue_balance_tokens` could not enforce it —
  the pik loop, the Pending Balance Conversion loop, Management and Unit Conversion
  all broadcast from `hivesbi`. `hivesbi.issue.throttle_broadcast` now spaces every
  Hive Engine broadcast by `BROADCAST_MIN_INTERVAL` (1s, so at most 3 ops per
  block), measured from the start of the previous broadcast so a slow round trip
  pays no extra tax. `get_default_token_issuer` is now genuinely cached, as its
  docstring always claimed.

## Token issuance: code-review fixes on the above (PR #140)

Four of these were paths to **double-minting HSBIDAO**: a PENDING row wrongly
marked FAILURE is re-issued next cycle while the member's balance was never
debited, and an on-chain mint cannot be undone.

- **The PENDING sweep no longer matches by SQL `LIKE`.**
  `fail_pending_with_proven_non_inclusion` interpolated each marker into
  `error_message LIKE '%…%'`, where `_` is a single-character wildcard — so
  `HIVE_CUSTOM_OP_BLOCK_LIMIT` also matched messages `never_reached_chain()`
  rejects, and the two paths were not the "single bar" the docstring claimed. The
  sweep now selects PENDING rows and applies `never_reached_chain` in Python, so
  the predicate is literally shared, then updates by primary key. That also drops
  an unindexed full-table UPDATE that took next-key locks across
  `token_issuance_log` while the unified webserver read it.
- **An exhausted history walk no longer claims coverage of all time.** When the
  generator ended before reaching the cutoff, the scan reported
  `covered_since = datetime.min` on the theory that a history which ended was
  walked in full. But an exhausted iterator and one that stopped early are
  indistinguishable from there, and `HISTORY_SCAN_LIMIT` is exactly 10× nectar's
  1000-op `history_reverse` batch, so a batch-boundary stop landed in that branch
  by construction — failing every settled PENDING row in a single pass. Coverage
  now always ends at the oldest op actually inspected; older rows fall through to
  the per-row lookup, which is what it exists for.
- **The Hive Engine history lookup pages past the endpoint's silent clamp.**
  `accountHistory` clamps `limit` to 500 — asking for 1000 returns exactly 500 rows
  with no error and no truncation indicator (verified against both beacon
  endpoints), so a cut-off response read as "nothing was issued". It now requests
  the clamp and pages on `offset` until a short page proves the result set is
  exhausted; a result needing more than `MAX_HISTORY_PAGES` reads as **unknown**
  and leaves the row PENDING.
- **Two rows sharing a window no longer deadlock as PENDING.** With more than one
  candidate, `resolve_pending_beyond_scan` deferred. Deferring is correct in the
  bulk matcher — a contested row resolves once its sibling records a trx_id — but
  nothing else ever moves a beyond-scan row, so two rows for the same recipient and
  amount with overlapping windows each saw both issues, each deferred, and stayed
  PENDING forever: the "member silently stops being paid" symptom this path exists
  to cure. It now takes the candidate nearest its own intent timestamp (the bulk
  matcher's discriminator, shared via `_rank_by_proximity`), breaking exact ties by
  trx_id. Every candidate carries the same units by construction, so a swapped
  attribution costs trx_id accuracy in the audit trail, never tokens.

And on availability and correctness of attribution:

- **The uncaptured-sibling guard covers the sibling's own reach.** A sibling claims
  any issue in `[its issued_at - MATCH_CLOCK_SKEW, its issued_at + CHAIN_MATCH_WINDOW]`,
  so its claim overlaps ours whenever its `issued_at` is within
  `CHAIN_MATCH_WINDOW + MATCH_CLOCK_SKEW`. Scoping to `CHAIN_MATCH_WINDOW` alone
  left a 5-minute blind spot at each end in which a shared issue was handed to the
  PENDING row, stamping it with the sibling's trx_id and debiting a balance for
  tokens never issued against it.
- **One pass is bounded in time, not just in rows.** `MAX_BEYOND_SCAN_LOOKUPS`
  bounds requests; a history node that hangs rather than errors turned that into
  cap × timeout (200 × 30s ≈ 100 minutes). `sbirunner.sh` is sequential, so that
  came straight out of the voting window of every job downstream. There is now a
  `BEYOND_SCAN_TIME_BUDGET` (5 min) checked between rows, and the per-request
  timeout dropped from 30s to `HISTORY_REQUEST_TIMEOUT` (10s).
- **Unresolvable rows rotate instead of starving the queue.** Selection was
  oldest-first and capped, so 200 rows that could never be settled consumed every
  lookup every cycle and row 201 never got one — the head-of-line blocking this
  work removed elsewhere, at a threshold of 200 instead of 1. New column
  `token_issuance_log.last_resolution_attempt` is stamped on **every** attempt,
  including those that leave the row PENDING, and selection orders by it
  (never-attempted first).
- **A transient non-200 no longer costs a whole cycle.** The lookup re-implemented
  `nectarengine.Api.get_history`'s plumbing but dropped its retry loop, so one 429
  or 503 meant no progress for that row until the next cycle. It now retries
  `HISTORY_RETRY_ATTEMPTS` times with backoff.
- **`history_url` is resolved once per process.** `Api()` builds an RPC pool and
  consults the beacon (~1.4s cold in the pinned container) and was constructed once
  per stuck row for a value that never changes within a run.
- **The token symbol travels with the issuer.** `reconcile_recent_issuances`
  forwarded `issuer.account_name` but let the symbol default, so a non-HSBIDAO
  issuer would have had its rows checked against HSBIDAO history, found nothing,
  and failed every one of them.
- Housekeeping: `warn_stuck_pending`'s docstring no longer blames an incomplete
  chain scan (truncation stopped being a cause when coverage became per-row), and
  the `BATCH_SLEEP_TIME` sleeps in `main()` are gone — they were the loop-granular
  half of the pacing scheme `throttle_broadcast` replaced, adding 6s a cycle for
  nothing. `BROADCAST_MIN_INTERVAL` stays at 1.0s, but now documents its latency
  cost (~12.8 min/cycle at peak vs ~7.7 min under the old 0.6 s/issuance) rather
  than only its block-budget headroom.

**Schema change** — `token_issuance_log.last_resolution_attempt` plus
`idx_status_attempt (status, last_resolution_attempt, issued_at)`. The index also
gives the PENDING sweep and `warn_stuck_pending` something better than a full scan
of a 159k-row table that grows every cycle. Prod DDL is **step 5 of
`sql/PROD_RUNBOOK_virtual_tokens.sql`**, with its own pre-/post-checks; run it
after step 4 so the new column lands at the end of the row and applies instantly.
**It must be applied before deploying this code** — `resolve_pending_beyond_scan`
orders by the new column, so every `status = 'PENDING'` query errors on the unknown
column without it. Dev picks both up from `docker/mariadb/init/01-sbi-schema.sql`
on a fresh volume (`docker compose down -v`).

## Delegation rewards → HSBIDAO virtual_tokens (PR #138)

- Delegations no longer grant voting-weight bonus *shares*. On every delegation
  change or new delegation, `hsbi_check_delegation.py` now zeroes the delegation
  `trx` accrual — **both** `shares` and `vests` (`clear_delegation_trx`), since
  `hsbi_update_member_db` recomputes the bonus from `vests` when `shares` is 0 — and
  upserts `tokenholders.virtual_tokens = 2 × delegated_HP` (`calculate_virtual_tokens`,
  Decimal, floored to 0.001). Both writes for a delegator happen in one batched
  transaction so accrual and virtual_tokens never diverge. Removed/leased delegators
  have their `virtual_tokens` zeroed in the same batch.
- New `tokenholders.virtual_tokens decimal(15,3)` column; the generated `tokens`
  column is now `liquid_tokens + LP_tokens + virtual_tokens`, so virtual tokens earn
  PIK dividends like real holdings while staying out of "real circulating supply"
  (`tokens − virtual_tokens`). Schema in `sql/20260602_virtual_tokens.sql` (dev) and
  `sql/PROD_RUNBOOK_virtual_tokens.sql` (hand-applied prod runbook).
- `virtual_tokens` is set at the delegation event and intentionally not refreshed as
  the vests→HP ratio drifts (snapshot-at-delegation; benefits "forgotten" delegations).
- `TrxDB.update_delegation_shares` and `hsbi_check_delegation.calculate_shares` are
  **deprecated** (no longer on any production path) but retained, with docstrings, for
  ad-hoc reporting / historical recomputation.

## Token issuance: reconciliation hardening (PR #139 review fixes)

- **Contested rows are never failed.** A PENDING row with any in-window chain
  candidate (tie-skipped, or attributed to a sibling row by timestamp proximity) is
  left PENDING even when the scan covers its window — that issue may be its own
  broadcast, so failing it could re-issue tokens already minted. Liveness is
  preserved: once the sibling SUCCESS row records the chain `trx_id`, the next pass
  excludes that issue and the contested row resolves normally.
- **Scan coverage extends to scan time.** `history_reverse` starts at the account
  head, so a successful fetch proves no ops newer than the newest scanned op exist;
  `covered_until` is now the scan start minus the clock-skew margin instead of the
  newest op timestamp. A quiet issuer (no recent on-chain activity) can therefore
  still resolve stale PENDING rows, and an empty history counts as complete
  coverage. The scan op budget scales with the lookback (capped at
  `HISTORY_SCAN_HARD_LIMIT`) so an old stuck PENDING row cannot outgrow the scan.
- **Unit Conversion is idempotent per source transaction.** Before inserting the
  intent, the sbi-tokens path checks `source_trx_id` + rationale for an existing
  PENDING/SUCCESS row (`has_issuance_for_source`; FAILURE still allows retry), so a
  reprocessed transfer op can no longer double-mint.
- **Write-ahead helpers moved to `hivesbi/issuance_log.py`**, shared by
  `hivesbi/parse_hist_op.py` and `hsbi_token_snapshot.py` (which re-exports them);
  the dead `now` parameter was removed from `reconcile_issuances`.
- **Management virtual refresh preserves the management account's own delegation
  grant**: `refresh_management_virtual_tokens` adds the derived 10% on top of any
  delegation-derived virtual tokens josephsavage earned as an ordinary delegator,
  instead of overwriting them.
- Runbook: added a DB time-zone pre-check (`issued_at` is a TIMESTAMP matched
  against UTC chain timestamps within ±minutes, so the session time zone must be
  UTC) and a review/cleanup section for legacy `rationale='reconciled'` rows left
  by PR #138.
- Tests: fixed the stale-coverage test (coverage must span
  `issued_at - MATCH_CLOCK_SKEW`) and the equal-distance ambiguity test
  (second-precision `issued_at` requires whole-second timestamps); added coverage
  for contested-row protection + next-pass resolution, quiet-issuer/empty-history
  scan coverage, the source-transaction dedup guard, and Management own-delegation
  preservation.

## Token issuance: write-ahead intents + chain reconciliation (PR #138 follow-up)

- All HSBIDAO issuance paths now use a committed write-ahead intent row before
  broadcast: pik, Pending Balance Conversion, Management, and Unit Conversion insert
  `token_issuance_log.trx_id = 'PENDING'` with durable recipient, units, rationale,
  optional `source_trx_id`, and an app-written UTC `issued_at` intent timestamp. On a
  successful broadcast the same row moves to `SUCCESS` with the actual Hive Engine
  `tokens.issue` transaction id. On broadcast exception the row stays `PENDING` with
  `error_message`, and member balances are preserved for reconciliation or retry.
- `token_issuance_log.trx_id` now means the actual Hive Engine `tokens.issue`
  transaction id. `token_issuance_log.source_trx_id` means the origin transaction id,
  such as the HBD transfer that triggered Unit Conversion. Unit Conversion stores the
  source transfer hash in `source_trx_id` and the returned Hive Engine issue hash in
  `trx_id`; it no longer uses the source transfer hash as the issuance id.
- Reconciliation (`reconcile_issuances`) only completes, fails, or reports existing
  rows. It never inserts a new issuance row and never invents `rationale='reconciled'`.
  Exact `trx_id` matches are already handled; unresolved `PENDING` rows match chain
  issues by recipient, normalized units, and authoritative blockchain transaction
  timestamp relative to the stored intent timestamp. Ambiguous equal-distance matches
  remain unresolved.
- Reconciliation split timing into chain matching and scan coverage. A PENDING row is
  marked `FAILURE` only when the chain scan proves it covered the entire possible match
  range; orphan chain issuances are printed for operator review only.
- `hsbi_check_delegation.py` now refreshes the derived Management virtual token
  allocation every pass: `josephsavage.virtual_tokens = ROUND(SUM(non-josephsavage
  virtual_tokens) * 0.10, 3)`. The Management row is upserted and excluded from the
  source sum to avoid compounding.
- Tests: `tests/test_virtual_tokens.py` covers delegation virtual_tokens + atomicity,
  Management virtual token refresh/upsert, write-ahead issuance success/failure and
  duplicate-pending guards, Unit Conversion source-vs-issue transaction ids,
  timestamp-based reconciliation, stale scan coverage, orphan reporting without insert,
  and the `6fda...` source / `af4...` issue regression.

## Memo parsing (PR #138)

- A frontend-host URL whose path is **not** an `/@account` profile (e.g. a post link)
  now surfaces as `account_error` (transfer recorded `AccountDoesNotExist`, visible in
  member-facing reporting) instead of being silently dropped; a bare `http(s)://…`
  single-word memo no longer falls through to the whole-URL account guess. Cases added to
  `tests/test_memo.py` (now patched against a `FakeAccount` so the suite runs offline).

## Token issuance and ledger updates

- The default Hive Engine issuer switched to the `hivesbi` account and now points at the `HSBIDAO` token symbol (`hivesbi/issue.py:11-33`). A reusable `get_tokenholders` helper was added to page through Hive Engine balances with multiple `Api.find` call signatures so downstream scripts can snapshot token supply (`hivesbi/issue.py:132-181`).
- `_handle_point_transfer` now pulls the runtime DB handle and, whenever HSBI units are issued/refunded, logs each attempt to a `token_issuance_log` table so on-chain transfers can be reconciled in SQL (`hivesbi/parse_hist_op.py:541-772`). This is also where unit conversion refunds are now performed.
- A new `hsbi_token_snapshot.py` job fetches the live tokenholder list from Hive Engine and upserts it into the local `tokenholders` table while also processing any pending “PIK” issuances stored in that table (`hsbi_token_snapshot.py:19-91`). Successful and failed issuances are logged via the same `token_issuance_log` sink to keep off-chain and on-chain state aligned.

## Mana tracking and accrual control

- `ConfigurationDB` gained `update_max_mana`, which aggregates the `max_mana` column from the `accounts` table into configuration so global mana caps can be tracked (`hivesbi/storage.py:302-309`).
- `hsbi_manage_accrual.py` now records live manabar stats for every managed account each cycle, storing `current_mana`, `max_mana`, `mana_pct`, and a `last_checked` timestamp in the `accounts` table (`hsbi_manage_accrual.py:24-70`). The script compares the fleet-wide mana percentage to the configurable `mana_pct_target` and scales `rshares_per_cycle`/`del_rshares_per_cycle` up or down accordingly before persisting the new thresholds and optionally running reporting stored procedures (`hsbi_manage_accrual.py:31-131`).

## Voting queue, eligibility, and throttling

- Unvoted posts pulled from the DB are now restricted to main posts that are less than 24 hours old, reducing the backlog the voting runner needs to scan (`hivesbi/transfer_ops_storage.py:372-382`).
- `hsbi_upvote_post_comment.py` enforces a minimum voter mana percentage (`mana_pct_target`) and a minimum rshare capacity before accounts are allowed to cast votes, prints an eligibility roster for operators, and removes a voter from the pool once it has consumed roughly 100% of its available voting power (`hsbi_upvote_post_comment.py:34-110` and `hsbi_upvote_post_comment.py:327-360`).
- The post queue is now ordered by the member’s `balance_rshares` (with creation time tie-breaking) so lower-balance members can surface sooner, while rshare sizing, pool assembly, and fallback logic all honor the mana filters (`hsbi_upvote_post_comment.py:117-360`).

## Operational workflow additions

- New automation `hsbi_claim_rewards.py` iterates the configured operator accounts, claims any pending HIVE/HBD/VESTS rewards, mirrors the claimed amounts back into the `accounts` table, and triggers `usp_curation_dividends()` when at least one claim succeeds (`hsbi_claim_rewards.py:12-111`).
- `sbirunner.sh` now schedules the token snapshot and reward-claim jobs ahead of the accrual/voting pipeline so the downstream scripts consume fresh token ledgers and dividend inputs every cycle (`sbirunner.sh:4-12`).

## Fixes applied in this stack

- `hsbi_claim_rewards.py` now imports `KeysDB`, consumes the `AccountsDB` voting list, and falls back to runtime accounts so it always claims for the configured operators (`hsbi_claim_rewards.py:24-40`).
- `_handle_point_transfer` wraps the token-issuance failure log in `except Exception as e`, preventing the previous `NameError` when logging failures (`hivesbi/parse_hist_op.py:717-742`).
- The voting queue sort order now favors higher `balance_rshares` instead of the oldest posts, keeping the workflow testable and aligned with the stated intent (`hsbi_upvote_post_comment.py:117-145`).
- `hsbi_upvote_post_comment.py` removed the unreachable comment-specific branch and now runs only the main-post voting path that matches the `PostsTrx.get_unvoted_post` filter, eliminating dead comment cruft (`hsbi_upvote_post_comment.py:219-359`).

## Issues and regressions to be aware of

- **Management reconciliation depends on a bounded chain scan.** `fetch_recent_chain_issuance_scan`
  reads at most `HISTORY_SCAN_LIMIT` (1000) issuer ops over a 5 h window. At the current
  ~250 issuance events/cycle (~2 cycles, ~500 ops per window) this comfortably reaches the
  cutoff, so a failed Management issuance is marked FAILURE and re-attempted. If per-cycle
  issuance volume grows past that headroom the scan may report `complete=False`, in which
  case a failed Management PENDING simply stays PENDING (cap stays conservative — it never
  double-mints) until a later, smaller window covers it. Revisit the limit/window if
  issuance volume rises materially.
