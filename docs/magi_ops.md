---
generated_by: claude-opus-5-5
effort: unknown
date: 2026-12-21
---

# Magi operations: settings, trip conditions and outcomes

This page is for the operator of the production `sbirunner` service. It covers
the `config.json` blocks that control the work SBI does on Magi (the VSC Hive
layer-2 chain):

- `magi_safety`, with its companion block `magi_risk_assessment`
- `lassecash_arb`
- `lassecash`

For each setting, the page states what the setting controls, which conditions
make a job pause, stop or skip work, and what the job then does on chain.

The code is the source of truth. If this page and the code disagree, the code
wins: `hivesbi/magi_safety.py`, `hivesbi/lassecash_arb.py`,
`hivesbi/lassecash.py`, `hsbi_lassecash_arb.py` and `hsbi_lassecash_vote.py`.
The rulings behind the thresholds are in [agent/memory/](agent/memory/).

## Terms

| Term | Meaning on this page |
|---|---|
| Cycle | One pass of `sbirunner.sh`. Each job runs once per cycle. |
| Trip condition | A condition that makes a job pause, stop, skip or defer work. |
| Round trip | One arbitrage trade: buy LASSECASH in one pool, sell it in the other. The code and the `lassecash_arb_log` table call a round trip a "trip". |
| Shadow run | A run that plans and dry-runs an operation, records it with status `SHADOW` or a "shadow run" note, and signs nothing. |
| Level | The safety check's decision for one cycle: `none`, `pause`, `stop`, `exit_pool`, `exit_all_pools` or `full_exit`. Before 2026-12-21, `exit_all_pools` was named `exit_altera`. |
| Tracked pool | A pool that the check reads every cycle and keeps in `magi_positions`. See [3.1](#31-tracked-pools). |
| Exposed pool | A tracked pool where the account holds LP now or held LP in the last reading, or the trade pool (`lassecash_arb.altera_pool_id`). Only a change to an exposed pool raises the level. |
| Hold | A level of `stop` or above that the job saves in `magi_watch` (row `state:hold`). A hold survives restarts. |
| HBD | Hive Backed Dollars. |
| RC | Magi resource credits. Each Magi call reserves its `rc_limit` for 5 days. |
| LP | Liquidity-pool share units that the account holds in a pool. |

## 1. Jobs, blocks and keys

| Block | Job and position in `sbirunner.sh` | Key | What the job can sign |
|---|---|---|---|
| `lassecash` | `hsbi_lassecash_vote.py`, after `hsbi_upvote_post_comment.py`. The staker refresh runs inside `hsbi_token_snapshot.py`. | Posting key of `lassecash.voter` | One `vsc.call` vote per cycle |
| `lassecash_arb` | `hsbi_lassecash_arb.py`, the last job | Active key of `lassecash_arb.account` | One round trip per cycle: three calls in one Hive transaction |
| `magi_safety`, `magi_risk_assessment` | `hsbi_lassecash_arb.py`, at the start of each run | Active key of `lassecash_arb.account` | `remove_liquidity` calls, and `vsc.withdraw` for HBD and HIVE |

- The jobs read keys from the `keys` table, never from `config.json`.
- The Claude risk check reads `ANTHROPIC_API_KEY` from the environment.
  `systemd/sbirunner.service` loads it from `/etc/hive-sbi/anthropic.env`.
- Every switch is off in `config.example.json`. A missing block means off.
- Both jobs run one instance at a time, from `sbirunner.sh` only. Do not run
  either job by hand while the runner loops. The operator commands in
  [section 6](#6-operator-commands) and `hsbi_lassecash_vote.py --backfill`
  sign nothing, so they are safe to run by hand.
- Apply `sql/20261216_magi_safety.sql`, `sql/20261221_magi_pool_registry.sql`
  and `sql/20261216_lassecash_arb.sql` before you turn on `magi_safety` or
  `lassecash_arb`.

## 2. Switches in `hsbi_lassecash_arb.py`

The arbitrage job reads four switches. Each switch has one effect:

| Switch | Effect when on | Effect when off |
|---|---|---|
| `magi_safety.enabled` | The job runs the safety check and the exits phase every run. | No safety check, no exits. `lassecash_arb.broadcast` is refused. |
| `magi_safety.act` | Exit steps are signed and broadcast. | Exit steps are written to `magi_exit_log` as `SHADOW` rows. |
| `lassecash_arb.enabled` | The job runs the trade phase. | No trade phase. |
| `lassecash_arb.broadcast` | The trade phase signs a round trip. Requires `magi_safety.enabled`. | The trade phase writes a `SHADOW` row to `lassecash_arb_log`. |

Rules that combine the switches:

- The job runs when `lassecash_arb.enabled` or `magi_safety.enabled` is on.
  With both off, the job prints `disabled` and exits.
- With `lassecash_arb.broadcast` on and `magi_safety.enabled` off, the job
  prints `broadcast refused: magi_safety.enabled is off` and keeps round trips
  `SHADOW`.
- With `magi_safety.enabled` on, the trade phase runs only at level `none`.
- With `lassecash_arb.broadcast` or `magi_safety.act` on, the job loads the
  active key of `lassecash_arb.account`. With no key stored, the job prints
  `no active key stored for <account>; not running` and stops. The safety
  check does not run either.

### Turn-on stages

| Stage | Settings | Outcome |
|---|---|---|
| 0. Off | All four switches off | The job exits at once. |
| 1. Watch | `magi_safety.enabled` on | The first run records the baseline and pauses. Later runs set a level, log exits as `SHADOW`, and print `ALERT:` lines. |
| 2. Shadow trading | Stage 1, plus `lassecash_arb.enabled` on | At level `none`, the job writes one `SHADOW` round trip per run. |
| 3. Live trading | Stage 2, plus `lassecash_arb.broadcast` on | At level `none`, the job signs one round trip per run. Exits stay `SHADOW`. |
| 4. Live exits | Stage 3, plus `magi_safety.act` on | The job signs exit steps. A first live exit needs the lead developer's approval (ruling of 2026-12-16). |

## 3. Safety levels

The safety check sets one level per cycle. The cycle takes the most serious
level from all findings and from the saved hold. Nothing in a cycle lowers a
held level.

| Level | Trade phase | Exits phase | How the level ends |
|---|---|---|---|
| `none` | Runs | Nothing | Not applicable |
| `pause` | Skipped this cycle | Nothing | The next cycle checks again. A pause is not saved. |
| `stop` | Skipped | Nothing | Saved as a hold (see below) |
| `exit_pool` | Skipped | Removes the account's LP from each pool whose own contract changed | Saved as a hold |
| `exit_all_pools` | Skipped | Removes the account's LP from every tracked pool | Saved as a hold |
| `full_exit` | Skipped | Removes LP from every tracked pool, then sends HBD and HIVE back to Hive. BTC, ETH and USDC only print `ALERT:`. | Saved as a hold |

A hold is one of two kinds:

- **Manual hold.** Only `--clear-stop` lifts it. A hold becomes manual when any
  finding at `stop` or above has no resume time. A manual hold stays manual.
- **Contract-upgrade hold.** The hold carries a resume time. At the first
  cycle after that time, the job deletes the hold and trading resumes. A later upgrade moves the resume
  time later, never earlier. `--disable-trading` turns it into a manual hold.

While a hold is at `stop` or above, the job prints this line every cycle:

```
ALERT: Magi safety level <level> (<how it ends>): <latest reason>
```

An exit level repeats every cycle while the hold stands. Each cycle plans the
exits again from fresh positions, so an emptied pool produces no new step. A
pool that cannot be read in a cycle gets no step in that cycle (see
[3.1](#31-tracked-pools)).

**A hold saved before 2026-12-21 at level 4** (`exit_altera` then) named only
the pools in `magi_safety.pools`. After the deploy of the pool registry, the
same level 4 is `exit_all_pools`, and its exits cover every tracked pool with
LP. The first cycle reads the newly found pools for the first time, so their
removals are `SKIPPED`. From the second cycle, turning `magi_safety.act` on
while such a hold stands removes the account's LP from every tracked pool. On
2026-12-21 that was seven pools.
**The job never adds liquidity back.** After an exit, the operator re-adds
liquidity by hand.

### 3.1 Tracked pools

The job does not take the pool list from config. Each cycle it builds the
list from four sources:

| Source | `magi_positions.source` |
|---|---|
| The trade pool, `lassecash_arb.altera_pool_id`. Always tracked. | `trade_pool` |
| Each id in `magi_safety.pools` | `config` |
| Each pool that a deposit of `lassecash_arb.account` reached, found in the account's Magi transactions | `deposit` |
| Each pool already in `magi_positions` | Kept from its first row |

The job finds deposits this way:

- It reads the account's Magi transactions with `findTransaction`, from the
  block in the `magi_watch` row `state:pool_scan`. Once every 24 hours it
  reads the whole history again (621 transactions, 7 pages, on 2026-12-21),
  so a deposit that a scan from the cursor passed over is still found. The
  first scan reads the whole history.
- Only transactions that the account signed with its active key count. The
  listing also holds transactions that other keys or accounts signed, such
  as votes with the posting key and payouts to the account.
- A router `execute` call with payload type `deposit` names an asset pair,
  not a pool. The pool is the contract that the transaction's ledger pays,
  other than the router.
- A direct `add_liquidity` call names the pool as the called contract.
- Only `CONFIRMED` transactions count. The cursor stays at the oldest
  transaction that is not final yet, so a deposit that confirms later is
  still found.
- A router deposit whose ledger pays no contract but the router names no
  pool. The job prints `ALERT: Magi deposit <trx> names no pool in its
  ledger` once for that transaction.
- A contract that takes a deposit but does not name two assets is a
  candidate, not a tracked pool. The job reads it again each cycle and
  tracks it as soon as it names two assets. After 3 reads with no assets, the
  job stops reading it until the next full scan. Each full scan, every 24
  hours, gives the contract 3 more reads (ruling of 2026-12-22). Empty
  answers from a node never drop a pool for good.

The job never tracks the LasseCash core contract, its token or the router as
pools. The core contract holds the LasseCash core pool, and the account holds
LP there, but that pool pays time-weighted liquidity rewards. A fast exit
would lose more than the risk it avoids (ruling of 2026-12-21). A change to
the core contract stops trading only. An id in `magi_safety.pools` that names
one of these contracts is ignored.

When the transaction read fails, the job prints `ALERT: Magi pool discovery
failed` once, and then a routine line each cycle until the read recovers. The
cycle goes on with the pools already in `magi_positions`, and the cursor
stays. The job saves this alert state before it reads anything else, so a
cycle that fails later does not repeat the alert.

When only the full read fails, the job reads from the cursor in the same
cycle, so it still finds new deposits. It prints `ALERT: Magi full pool scan
failed` once, and then a routine line each cycle. The full scan stays due:
each cycle tries it again, and the job prints `full pool scan recovered` when
it works. Until then the job does not find a deposit that an earlier scan
passed over, and it does not read a dropped contract again.

When the state read of one tracked pool fails, or a pool already in
`magi_positions` reads with no assets, the job skips that pool for the cycle
(ruling of 2026-12-21):

- It prints `ALERT: Magi pool <id> could not be read` once, a routine line
  each cycle while the read keeps failing, and `pool <id> reads again` when
  it recovers.
- Trading pauses for the cycle.
- The pool keeps its `magi_positions` row and its exposure from that row.
  The job still watches the pool's contract, so a change to it still raises
  the level.
- The job plans no removal from that pool until it reads again, because a
  removal from a stale LP figure is a blind exit. The other pools' exits go
  on.

When the job cannot read the contract record or the queued updates of one
tracked pool, trading pauses for the cycle. The job prints `ALERT: Magi
contract <id> (pool) could not be read` once, and `contract <id> reads again`
when the read recovers. The baseline stays. The exits from every pool go on,
and they include that pool when its state reads. The next cycle reads the
contract again. The pool keeps its exposure until that read succeeds.

The job reads every tracked pool each cycle and watches its code, owner and
queued updates. A pool is exposed when the account holds LP in it now, when
the account held LP in it in the last reading, or when it is the trade pool.
LP that reads 0 in the cycle where the contract changes therefore still
raises the level.

A change to a pool that is not exposed becomes the baseline without a
finding, so the baseline is current when the account deposits there again.
One exception applies: an update that is still queued when the job first sees
LP in the pool raises `exit_pool` in that cycle. Without this rule, the
account would lose the 48-hour warning. The finding does not repeat while the
LP stays, so `--clear-stop` holds. A deposit into a pool whose upgrade is
queued therefore trips an exit.

### 3.2 Which pools an exit empties

The exit levels form a hierarchy:

| Level | Trigger | Pools emptied |
|---|---|---|
| `exit_pool` | A change to one exposed pool's own contract (code, queued update, owner), an update already queued when LP first appears in the pool, or a node release that names that pool | That pool only |
| `exit_all_pools` | A change that reaches every pool: the router contract, a node release on contract execution, a release or config file that cannot be read, an unclear risk check on a `full_exit` file | Every tracked pool where the account holds LP |
| `full_exit` | A consensus change, a halt, a bridge or vault rule (see [4](#4-safety-trip-conditions)) | Every tracked pool, then HBD and HIVE go home |

The LasseCash core pool is never emptied, at any level.

A pool that the job reads for the first time has no earlier price for the
guard in [5.1](#51-step-order). Its removal is `SKIPPED` for one cycle with
the reason `no earlier reading of this pool's price`, and goes out in the
next cycle.

## 4. Safety trip conditions

### 4.1 Reads and failures

| Condition | Level | Hold |
|---|---|---|
| First run: `magi_watch` holds no baseline | `pause` | None. The job records every watched value as the accepted baseline. |
| Fewer than `magi_safety.min_nodes` Magi nodes answer | `pause` | None |
| A Magi read fails during the check | `pause` | None |
| The state read of one tracked pool fails | `pause` | None. The job skips that pool and checks the others; see [3.1](#31-tracked-pools). |
| The contract read of one tracked pool fails | `pause` | None. The baseline stays, and the exits go on; see [3.1](#31-tracked-pools). |
| The contract read of the LasseCash core, its token or the router fails | `pause` | None. The baseline stays. The job ends the check, plans no exit this cycle, and prints one `ALERT:` line. |
| Magi returns no record for a watched contract | `pause` | None. The job treats the answer as a failed contract read and reads again next cycle (ruling of 2026-12-22). |
| Any other error in the check | `stop` | Manual |
| The database fails while the job reads or saves the hold | `stop` | Not saved. The next cycle decides again. |
| A watch item appears that the baseline lacks, such as a new address or a new contract id | `none` | None. The job accepts the new item as baseline without a finding. |

### 4.2 Magi nodes and consensus

| Condition | Level | Hold |
|---|---|---|
| The answering nodes report different consensus values | `stop` | Manual |
| The consensus line, executor, activation version or proposal list differs from the baseline | `full_exit` | Manual |
| Any node reports `processing_suspended` (recovery or halt) | `full_exit` | Manual |
| A node reports a git commit that differs from the baseline | See [4.4](#44-node-releases) | |
| The image tags in `deployment_compose_url` differ from the baseline (only when the URL is set) | `stop` | Manual |

### 4.3 Watched contracts

The check watches the code, the owner and the queued (timelocked) updates of
these contracts. The contract ids come from the `lassecash_arb` block.

| Contract | Role | Code changes, or a queued update appears or leaves | Owner changes |
|---|---|---|---|
| `lassecash_arb.core_contract_id` | LasseCash core | `stop`, contract-upgrade hold | `stop`, manual |
| `lassecash_arb.token_id` | LASSECASH token | `stop`, contract-upgrade hold | `stop`, manual |
| Each exposed tracked pool | Pool | `exit_pool` for that pool, contract-upgrade hold | `exit_pool`, manual |
| A tracked pool that is not exposed | Pool | No finding. The new value becomes the baseline. An update still queued when LP appears sets `exit_pool` then. | No finding |
| `lassecash_arb.router_id` | DEX router | `exit_all_pools`, contract-upgrade hold | `exit_all_pools`, manual |

Resume time of a contract-upgrade hold:

- A queued update appears: now plus 72 hours. Magi holds a queued update for a
  48-hour cooldown, and trading resumes 24 hours after the upgrade lands.
- The code changes, or the queue empties: now plus 24 hours.

The job accepts the new code or queue as baseline at once. An exit that the
upgrade caused stays done when the hold ends.

### 4.4 Node releases

When a node reports a new git commit, the job reads the GitHub compare from
the accepted commit to the new commit in `magi_safety.node_repo`. The job
reviews each release once and stores the result in `magi_risk_review`.

The job sorts each changed file into a category. A release takes the most
serious category of its files.

| Category | Default path fragments (`magi_risk_assessment.risk_paths` can replace them) |
|---|---|
| `log_only` | `_test.go`, a `test/` or `tests/` folder, a `doc/` or `docs/` folder, `.md`, `README`, `LICENSE`, `.txt` |
| `full_exit` | `consensusversion`, `system-config`, `params`, `gateway`, `tss`, `vaultrotation`, `lib/btcvault`, `ledger-system`, `governance`, `election-proposer`, `block-producer` |
| `exit_all_pools` | `wasm`, `contract`, `state-processing` |
| `stop_trading` | `incentive-pendulum`, `rc-system` |
| `pause` | Any other file |

**Hard rules.** These rules apply whatever the risk check decides:

| Condition | Level |
|---|---|
| The compare cannot be read, or lists 300 files (the GitHub limit) | `exit_all_pools` |
| A changed line names an exposed tracked pool | `exit_pool` for that pool |
| A changed line names the router | `exit_all_pools` |
| A changed line names the LasseCash core or token contract | `stop` |
| A changed key in `MainnetConfig()` (`system-config.go`) or in `params.go` matches gateway, bridge, tss, vault, timelock, consensus, signer, election, emergency, recovery, threshold, multisig, evm, btc, ethereum, usdc, mapping or Eth | `full_exit` |
| A changed key matches fee, slip or pendulum | `stop` |
| A changed key ends in `height` | `stop` |
| A changed key matches rc, limit or tx | `stop` |
| Any other changed key | `pause` |
| `system-config.go` or `params.go` cannot be read | `exit_all_pools` |

A key that appears with the value 0 counts as no change.

**Risk check.** A release with any file outside `log_only` goes to the Claude
risk check. The verdict sets a level by this table:

| Release category | `increased`, confidence at or above `auto_withdraw_min_confidence` | `increased` below that confidence, `unclear`, or no verdict | `unchanged` or `decreased`, any confidence |
|---|---|---|---|
| `full_exit` | `full_exit` | `exit_all_pools` | `stop` |
| `exit_all_pools` | `exit_all_pools` | `exit_all_pools` | `stop` |
| `stop_trading` | `stop` | `stop` | `stop` |
| `pause` | `stop` | `stop` | `pause` |
| `log_only` | `none` | `none` | `none` |

- A verdict with `fees_changed: true` sets at least `stop`.
- "No verdict" covers these cases: the risk check is off, the `anthropic`
  package or the API key is missing, the API call fails, Claude declines or
  is cut off, the answer breaks the schema, GitHub leaves out a risk file's
  diff, or the diff exceeds `max_diff_chars`.
- A failed review is tried again after `retry_minutes`. Until then, its
  findings stand. A later verdict cannot lower a held level.
- Every release finding at `stop` or above makes a manual hold.
- The job accepts a new commit as baseline only when the release level is
  `pause` or lower. Otherwise the commit stays unaccepted until an operator
  runs `--accept-baseline`.

**With `magi_risk_assessment.enabled` off**, every release that changes a file
outside `log_only` has no verdict. Such a release sets at least `stop` with a
manual hold. A release that touches a `full_exit` or `exit_all_pools` file
also pulls the liquidity from every tracked pool.

### 4.5 Withdrawal addresses

| Condition | Level | Hold |
|---|---|---|
| An `address` in `magi_safety.bridged_assets` differs from the baseline | `stop` | Manual. Treat the change as possible fraud until an operator accepts it. |

## 5. Exits

The exits phase runs every cycle while `magi_safety.enabled` is on. It first
settles earlier exit rows. Then, at `exit_pool` or above, it plans and sends
the steps below. Each step writes a row to `magi_exit_log`: `SHADOW` with
`act` off, `PENDING` and then `BROADCAST` with `act` on.

The job sends at most one transaction per second, as every job does. Hive
rejects the 6th `custom_json` of one account in a 3-second block, and an exit
sends one per pool. After such a rejection, the job waits 6 seconds before the
next step.

### 5.1 Step order

1. **Pool removals.** For each target pool where the account holds LP, the job
   plans `remove_liquidity` for the whole LP. The call goes to the pool
   contract directly, not through the router.
   - The job has no earlier reading of the pool: the step is `SKIPPED` and
     retried next cycle.
   - The pool's reserve ratio moved more than `price_move_guard_pct` since the
     last cycle: the step is `SKIPPED` and retried next cycle.
     `remove_liquidity` takes no minimum out, so a skewed pool would pay out
     at a bad ratio.
   - Magi's dry run refuses or fails: the step is `SKIPPED` and retried next
     cycle.
   - The available RC does not cover the step: the step is `SKIPPED` with the
     reason `RC short` and retried next cycle. The job prints `ALERT: Magi
     exit RC short` when a pool becomes short, not each cycle. The removals
     that fit still go out. RC that the job cannot read never holds an exit
     back. The check also runs with `act` off.
   - Otherwise the step goes out.
2. **HBD and HIVE home** (`full_exit` only). The job sends these withdrawals
   only in a cycle where no pool removal goes out, so removal proceeds follow
   in the next cycle. The job withdraws all HBD except `keep_on_magi_hbd`, and
   all HIVE, to the same Hive account with `vsc.withdraw`.
3. **BTC, ETH and USDC** (`full_exit` only). The job reads each asset that has
   a `token_id` in `bridged_assets`. The step is `SKIPPED` with a reason when
   any check below fails, in this order:

   | Check | Reason in the row |
   |---|---|
   | The finding allows a paid exit (every current `full_exit` finding does) | `paid exit not allowed by this finding` |
   | The asset has a price from its pool in `price_pools` | `no price` |
   | The value is over `min_fee_exit_value_hbd` | `worth ... HBD, not over ... HBD` |
   | `address` is set | `no withdrawal address in config` |
   | `fee_estimate_hbd` is at most `max_bridge_fee_pct` of the value. An empty estimate skips this check. | `fee ... HBD is over ...%` |

   When every check passes, the step is still `SKIPPED`, and the job prints
   `ALERT: Magi exit withdraw <asset>: ... needs manual withdrawal`. Nobody
   has verified the bridge-out call format, so the job never signs it.
   Withdraw by hand.

LASSECASH never leaves Magi.

**RC per removal.** Magi reserves the whole `rc_limit` of a call for 5 days.
The job sets each removal's `rc_limit` to 3 times the gas of its dry run,
between 4,000 and 30,000, or to 10,000 when the dry run reports no gas. On
2026-12-22 the account held LP in seven pools, each at the 4,000 minimum, so an
exit of every pool reserves 28,000 RC. The account had 277,635 RC available.
Nobody has measured the real cost of a removal yet.

**RC on a full exit.** A removal that is short of RC does not hold the HBD and
HIVE withdrawals back. HBD on Magi provides the RC, so the HBD withdrawal
lowers the RC further. After an `RC short` alert, add HBD on Magi so that the
other removals can go out.

### 5.2 Repeats and settlement

- A live row (`PENDING` or `BROADCAST`) for the same step and target blocks a
  new row, so the job never sends one step twice.
- `SHADOW` rows and skipped withdrawals are logged at most once per 6 hours
  for each step and target. The "needs manual withdrawal" alert therefore
  repeats every 6 hours.
- A `BROADCAST` row settles from Magi's verdict: `CONFIRMED` or `FAILED`.
- With no verdict 30 minutes after the send, and after the transaction
  expires, the row becomes `FAILED` (`no Magi verdict`). The next cycle plans
  the step again from fresh balances.
- A broadcast error that proves the transaction never reached the chain makes
  the row `FAILED` at once.
- Any other broadcast error leaves the row `PENDING`. After 30 minutes the job
  searches the account's Hive history. A found transaction makes the row
  `BROADCAST`. A proven absence makes it `FAILED`.
- Every live row that ends `FAILED` prints `ALERT: FAILED Magi exit`.
- A row still unsettled 6 hours after the send prints `ALERT: stuck ... Magi
  exit` every cycle.

## 6. Operator commands

Run these on the production host. They sign nothing, so they are safe while
the runner loops. A cycle that is already running keeps the effect of
`--disable-trading` and `--clear-stop` on the hold. A change that this cycle
found itself can still set a new hold after `--clear-stop`. They run even when every switch is off.

```sh
python3 /root/steembasicincome/hsbi_lassecash_arb.py --accept-baseline
python3 /root/steembasicincome/hsbi_lassecash_arb.py --clear-stop
python3 /root/steembasicincome/hsbi_lassecash_arb.py --disable-trading
```

| Command | Effect |
|---|---|
| `--accept-baseline` | Makes every value last seen the accepted baseline. It does not touch the hold. |
| `--clear-stop` | Deletes the hold. The next cycle checks again. |
| `--disable-trading` | Saves a manual `stop`, or makes the current hold manual. A contract-upgrade hold then no longer ends by itself. |

`--clear-stop` and `--disable-trading` exclude each other. `--accept-baseline`
combines with either.

**Resume after a manual hold:**

1. Read the alerts: `journalctl -u sbirunner | grep ALERT`.
2. Read the hold's reasons: `SELECT accepted_value FROM magi_watch WHERE item
   = 'state:hold';`. For a node release, read `magi_risk_review`.
3. Decide that the change is safe.
4. Run `--accept-baseline --clear-stop` in one command. `--clear-stop` alone
   is not enough for a changed value: the next cycle finds the same change and
   stops again. A contract-upgrade hold is the exception, because the job
   accepted the upgrade already.
5. Re-add any liquidity that an exit removed. The job does not re-add it.

## 7. `magi_safety` settings

| Key | Example value | Default when missing | What it controls | Operational effect |
|---|---|---|---|---|
| `enabled` | `false` | `false` | Runs the safety check and the exits phase in every arbitrage run. | Off: no watching, no exits, and round trips stay `SHADOW`. |
| `act` | `false` | `false` | Lets exit steps sign. | Off: exits are `SHADOW` rows. On: the job needs the active key of `lassecash_arb.account`. |
| `pools` | `[]` | `[]` | Extra pools to track, in addition to the trade pool and the pools that the account's deposits reached. See [3.1](#31-tracked-pools). | A listed pool is tracked before any deposit shows up. Ids of the LasseCash core, its token or the router are ignored. An id that Magi has no record of pauses trading every cycle. |
| `min_nodes` | `2` | `2` | Number of Magi nodes that must answer each check. | Fewer answers: `pause`. A value above the number of configured nodes pauses every cycle. |
| `node_repo` | `vsc-eco/go-vsc-node` | `vsc-eco/go-vsc-node` | GitHub repository for release diffs and config files. | A wrong repository makes every release unreadable: `exit_all_pools`. |
| `deployment_compose_url` | `""` | `""` | URL of a Docker Compose file whose `image:` tags are watched. | Empty: not watched. Unreadable: logged, no finding. A tag change: `stop`. |
| `max_bridge_fee_pct` | `5` | `5` | Highest bridge fee, as a percent of value, for a BTC, ETH or USDC exit. | Fee above it: the asset stays on Magi. |
| `min_fee_exit_value_hbd` | `"100"` | `"100"` | Value a bridged balance must exceed before it may leave Magi. | At or below it: the asset stays on Magi. |
| `keep_on_magi_hbd` | `"1"` | `"1"` | HBD left on Magi in a full exit, to pay for RC. | The withdrawal sends the HBD balance less this amount. |
| `price_move_guard_pct` | `5` | `5` | Largest pool price move since the last cycle at which a pool removal still goes out. | A larger move: the removal waits one cycle. |
| `price_pools` | `btc`, `eth`, `usdc` pool ids | The same three ids | The asset-to-HBD pool that prices each bridged asset. | A missing or unreadable pool: no price, and the asset stays on Magi. |
| `bridged_assets.<asset>.token_id` | `""` | None | Magi token id of the bridged asset. | Empty: the job never reads the balance, and the asset never appears in an exit. |
| `bridged_assets.<asset>.address` | `""` | None | External withdrawal address. The check watches it. | Empty: the step is skipped. A change from the baseline: `stop`, manual hold. |
| `bridged_assets.<asset>.fee_estimate_hbd` | `""` | None | Estimated bridge fee in HBD. | Empty: the fee check is skipped. |
| `magi_nodes` | Not in the example | `lassecash_arb.magi_nodes`, then the three built-in nodes | Magi GraphQL nodes that the check reads. | Sets how many nodes can answer for `min_nodes`. |

The check also watches the contract ids in the `lassecash_arb` block
(`core_contract_id`, `token_id`, `router_id`) and acts for
`lassecash_arb.account`. A changed id becomes a new watch item, and the job
accepts a new item without a finding.

## 8. `magi_risk_assessment` settings

| Key | Example value | Default when missing | What it controls | Operational effect |
|---|---|---|---|---|
| `enabled` | `false` | `false` | Sends each node release outside `log_only` to Claude. | Off: every such release has no verdict, so it sets at least `stop`. See [4.4](#44-node-releases). |
| `model` | `claude-opus-5-5` | `claude-opus-5-5` | Model for the risk check. | None beyond the verdict quality. |
| `effort` | `high` | `high` | Effort level for the risk check. | None beyond the verdict quality. |
| `auto_withdraw_min_confidence` | `high` | `high` | Lowest confidence at which an `increased` verdict on a `full_exit` file sets `full_exit`. An invalid value reads as `high`. | Below it, the same verdict sets `exit_all_pools`: pools are emptied, and HBD, HIVE and bridged assets stay on Magi. |
| `max_diff_chars` | `400000` | `400000` | Largest diff, in characters, that the check sends. | A larger diff: no verdict, and the job does not call Claude. |
| `retry_minutes` | `10` | `10` | Wait before a failed review runs again. | The failed review's findings stand until the retry. |
| `risk_paths` | Not in the example | The fragments in [4.4](#44-node-releases) | Replaces the fragment list of `full_exit`, `exit_all_pools` or `stop_trading`. The old key `exit_altera` still reads as `exit_all_pools`. | Moves files between categories, and so changes the level a release sets. |

The API key comes only from the `ANTHROPIC_API_KEY` environment variable. A
missing key means no verdict.

## 9. `lassecash_arb` settings

| Key | Example value | Default when missing | What it controls | Operational effect |
|---|---|---|---|---|
| `enabled` | `false` | `false` | Runs the trade phase. | Off: no round trips. The job still runs when `magi_safety.enabled` is on. |
| `broadcast` | `false` | `false` | Lets the trade phase sign. | Off: one `SHADOW` row per run. On: refused unless `magi_safety.enabled` is on. |
| `account` | `sbi-tokens` | `sbi-tokens` | The account that trades, and the account that the safety check watches and exits. | Its active key must be in the `keys` table when `broadcast` or `magi_safety.act` is on. |
| `core_contract_id` | `vsc1Be4T...` | Same id | LasseCash core contract, which holds the core pool. | Also a watched contract with the LasseCash role. The safety check never exits the core pool. |
| `altera_pool_id` | `vsc1BrBF...` | Same id | The Altera LASSECASH/HBD pool. | Also the trade pool: always tracked, and a change to it stops trading even when the account holds no LP there. |
| `router_id` | `vsc1Brvi...` | Same id | The DEX router that every Altera swap goes through. | Also a watched contract with the router role. |
| `token_id` | `vsc1BUDs...` | Same id | The LASSECASH token contract. | Also a watched contract with the LasseCash role. |
| `profit_floor_hbd` | `"0.001"` | `"0.001"` | Lowest dry-run profit, after fees, for a round trip. | Lower profit: no round trip. The sell leg's minimum out is HBD in plus this floor, so Magi refuses a sale that would earn less. |
| `reserve_hbd` | `"100"` | `"100"` | HBD that the account keeps on Magi. | The job shrinks a round trip to stay above it, and skips the run when nothing is left above it. |
| `magi_nodes` | Not in the example | The three built-in nodes | Magi GraphQL nodes that the job reads. | Also the fallback for `magi_safety.magi_nodes`. |

Values fixed in code (change them only on the lead developer's word):

- Each leg is capped at 1% average slippage against its pool's spot price
  (`MAX_AVG_SLIPPAGE_BPS`). The round trip trades the smaller of the two caps,
  or the most profitable size when that is smaller.
- The buy leg's minimum out is the dry-run output less 0.1%. The sell leg sells
  that minimum, and the difference stays as LASSECASH dust.
- One round trip per run.

### 9.1 Trip conditions per run

The trade phase checks these conditions in order. The first one that holds
ends the phase for this run.

| Condition | Outcome |
|---|---|
| The safety level is not `none` | `no trade: safety level <level>` |
| An earlier round trip is `PENDING` or `BROADCAST` | No round trip this run |
| The last two settled outcomes are both `front_run` or `sandwich` | The job writes a `PAUSED` row and makes no round trip. The `PAUSED` row ends the streak, so the next run trades again. |
| The two pools have equal spot prices | No round trip |
| A pool is too small for a 1% trade | No round trip |
| The account's HBD on Magi is at or below `reserve_hbd` | No round trip |
| The estimated profit is under `profit_floor_hbd` | No round trip |
| Magi's dry run refuses the buy, the whole round trip, or the final sized round trip | No round trip. The log names the refused call. |
| The buy pays no LASSECASH after the 0.1% cut | No round trip |
| The dry-run profit is under `profit_floor_hbd` | No round trip |
| Available RC is under the round trip's need | `RC short`, no round trip |
| `broadcast` is off or refused | `SHADOW` row |
| `broadcast` is on | `PENDING` row, broadcast, then `BROADCAST` |
| The broadcast error proves the transaction never reached the chain | `FAILED`, `failed_legs = both` |
| Any other broadcast error | The row stays `PENDING`. Settlement searches the Hive history. |

### 9.2 Settlement and alerts

- The next run settles each `BROADCAST` round trip from Magi's verdict and the
  account's balances. Both legs landed: `CONFIRMED`. Otherwise: `FAILED`, with
  `failed_legs` set to `buy`, `sell` or `both`.
- With no Magi verdict 30 minutes after the broadcast, the balances decide. The
  round trip is `CONFIRMED` only when the balance change matches the intent
  within 1 milli-HBD and 1 LASSECASH base unit. Any other change makes it
  `FAILED` with the flag `unexplained`.
- Each settled round trip gets an `outcome_flag`: `matched`, `front_run`,
  `sandwich`, `moved_in_favour`, `refused_min_out` or `unexplained`.
- A failed leg does not pause trading.
- A `PENDING` round trip older than 30 minutes is searched for in the Hive
  history. Found: `BROADCAST`. Proven absent: `FAILED`.
- A `PENDING` or `BROADCAST` round trip older than 6 hours prints `ALERT:
  stuck ... LASSECASH arbitrage trip` every run. Such a row blocks every later
  round trip.

## 10. `lassecash` settings (companion vote)

| Key | Example value | Default when missing | What it controls | Operational effect |
|---|---|---|---|---|
| `enabled` | `false` | `false` | Runs `hsbi_lassecash_vote.py`, and the staker refresh in `hsbi_token_snapshot.py`. | Off: the vote job prints `disabled`, and the staker list is not refreshed. |
| `broadcast` | `false` | `false` | Lets the vote job sign. | Off: the job dry-runs each candidate, notes `shadow run: broadcast disabled` on its row, and prints the vote it would cast. |
| `voter` | `sbi-tokens` | `sbi-tokens` | The account that casts the vote. | Its posting key must be in the `keys` table when `broadcast` is on. With no key, the job prints `no posting key stored` and does nothing. |
| `contract_id` | `vsc1Be4T...` | Same id | The LasseCash core contract. | Keep it equal to `lassecash_arb.core_contract_id`. No code enforces this. |
| `magi_nodes` | Three nodes | The three built-in nodes | Magi GraphQL nodes that the job reads. | None beyond availability. |
| `threshold_viral` | `100000000000` | `100000000000` | L-Shares, in 1e-8 units, that a member needs to be an eligible staker. The example is 1,000 L-Shares. | Members below it get no L-cash vote. Keep it equal to the contract's `post.threshold_viral`. |

The staker refresh runs inside `hsbi_token_snapshot.py`, at most once per
`share_cycle_min` (144 minutes). A refresh error never fails the token job.

Values fixed in code:

- A post with the SBI Hive vote qualifies in the same cycle. A post without it
  qualifies after 24 hours, when the upvote job's window closes.
- A post without the SBI Hive vote waits until the author's last L-cash vote
  attempt is 24 hours old. A Hive-voted post skips this cap.
- A post stays a candidate for 3 days after its creation.
- One vote per run. Hive-voted posts go first, then the oldest post.
- The weight is the meter's 30-day budget divided by the votes in the last 30
  days, capped at 100. The viral budget is 4,285 and the deep budget is 1,000.
- The `rc_limit` is 3 times the simulated need, between 1,500 and 30,000. Magi
  reserves it for 5 days.

### 10.1 Trip conditions per run

| Condition | Outcome |
|---|---|
| The author is not an eligible staker | The post is not considered. |
| The post is not a root post, or has no `lassecash` tag | `IGNORED`. The job never checks the post again. |
| The post has no SBI Hive vote and the member is excluded from SBI votes | `IGNORED` |
| The post has no SBI Hive vote and is younger than 24 hours | The post waits. |
| An earlier vote is `PENDING` or `BROADCAST` | No vote this run |
| The voter already holds a vote on the post | `SKIPPED` |
| The post has no SBI Hive vote and the author's last attempt is under 24 hours old | The post waits for the cap. |
| The dry run refuses with `author needs` or `voting has closed` | `SKIPPED` |
| The dry run refuses for any other reason | The post stays `QUALIFIED` and is tried next run. |
| A Magi error on the post | The post stays `QUALIFIED`. |
| Available RC is under the post's `rc_limit` | `RC short`. No more votes this run. |
| The post is older than 3 days | `SKIPPED` (`candidate window ended`) |
| `broadcast` is off | Shadow run note. The post stays `QUALIFIED` until its window ends. |
| `broadcast` is on | `PENDING` row, broadcast, then `BROADCAST` |
| The broadcast error proves the transaction never reached the chain | Back to `QUALIFIED`. The author's cap does not start. |
| Any other broadcast error | The row stays `PENDING`. After 30 minutes the job searches the Hive history. Found: `BROADCAST`. Proven absent: back to `QUALIFIED`. |

### 10.2 Settlement and alerts

- A vote record on Magi for the post and voter makes the row `SUCCESS`.
- A Magi verdict of `CONFIRMED` makes the row `SUCCESS`. A verdict of `FAILED`
  makes it `FAILED`. The job never retries a `FAILED` vote.
- With no verdict 30 minutes after the broadcast, the row becomes `FAILED`.
- A `PENDING` row older than 6 hours prints `ALERT: stuck PENDING L-cash vote`
  every run. Such a row blocks every later vote.

## 11. Alert reference

Search the journal with `journalctl -u sbirunner | grep ALERT`.

| Line starts with | Job | Meaning | Action |
|---|---|---|---|
| `ALERT: Magi safety level` | Arbitrage | A hold at `stop` or above. Repeats every cycle. | [Section 6](#6-operator-commands) |
| `ALERT: Magi exit withdraw <asset>: ... needs manual withdrawal` | Arbitrage | A bridged asset passed every exit check. Repeats every 6 hours. | Withdraw the asset by hand. |
| `ALERT: Magi exit: <asset> balance unreadable` | Arbitrage | The job could not read a bridged balance. The other steps went out. | Check the token id and the Magi nodes. |
| `ALERT: Magi pool discovery failed` | Arbitrage | The job could not read the account's Magi transactions. It tracks only the pools already known. Prints once, when the failure starts. | Check the Magi nodes. A deposit made during the failure is found when the read recovers. |
| `ALERT: Magi full pool scan failed` | Arbitrage | The daily read of the account's whole Magi history failed. The read from the cursor works, so new deposits are found. Prints once, when the failure starts. | Check the Magi nodes. The job prints `full pool scan recovered` when it works again. |
| `ALERT: Magi pool <id> could not be read` | Arbitrage | The state read of one tracked pool failed, or a known pool read with no assets. Trading pauses, and that pool's removal waits. The other pools' exits go on. Prints once, when the failure starts. | Check the Magi nodes and the pool contract. The job prints `pool <id> reads again` when it recovers. |
| `ALERT: Magi contract <id> (<role>) could not be read` | Arbitrage | The read of a watched contract failed, or Magi returned no record of it. Trading pauses. For a pool, the exits go on. For the LasseCash core, its token or the router, no exit is planned until it reads again. Prints once, when the failure starts. | Check the Magi nodes and the contract id. The job prints `contract <id> reads again` when it recovers. |
| `ALERT: Magi deposit <trx> names no pool in its ledger` | Arbitrage | A confirmed router deposit by the account names no pool contract, so the job cannot track the LP it made. Prints once per transaction. | Find the pool by hand and add its id to `magi_safety.pools`. |
| `ALERT: Magi exit RC short` | Arbitrage | The available RC does not cover one or more pool removals. The other steps go out. Prints when a pool becomes short, also with `act` off. | Add HBD on Magi. The job retries each cycle. |
| `ALERT: FAILED Magi exit` | Arbitrage | A live exit step ended `FAILED`. The next cycle plans it again. | Read `magi_exit_log.error_message`. |
| `ALERT: stuck ... Magi exit` | Arbitrage | A live exit row is unsettled 6 hours after the send. | Find the transaction on chain. |
| `ALERT: stuck ... LASSECASH arbitrage trip` | Arbitrage | A round trip is unsettled after 6 hours. Trading is blocked. | Find the transaction on chain. |
| `ALERT: stuck PENDING L-cash vote` | Vote | A vote is unsettled after 6 hours. Voting is blocked. | Find the transaction on chain. |

## 12. Tables

| Table | Written by | Contents |
|---|---|---|
| `magi_watch` | Safety check | Each watched value as accepted and as last seen. The row `state:hold` holds the hold. The row `state:pool_scan` holds the pool discovery cursor and the alert state of the reads. `--accept-baseline` changes neither row. |
| `magi_risk_review` | Safety check | One row per node release reviewed: category, verdict, findings, error. |
| `magi_positions` | Safety check | The registry of tracked pools: one row per pool, with the account's LP and the reserves as last read, and why the pool is tracked (`source`, `first_tx`, `discovered_at`). The price guard compares against it. |
| `magi_exit_log` | Exits phase | One row per exit step: `SHADOW`, `SKIPPED`, `PENDING`, `BROADCAST`, `CONFIRMED` or `FAILED`. |
| `lassecash_arb_log` | Trade phase | One row per round trip, intent against outcome. `PAUSED` rows mark a front-run pause. |
| `lassecash_votes` | Vote job | One row per candidate post and its vote. |
| `lassecash_stakers` | Staker refresh | Members and their L-Shares, with the `eligible` flag. |
