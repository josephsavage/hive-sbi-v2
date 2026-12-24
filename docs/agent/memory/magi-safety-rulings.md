---
name: magi-safety-rulings
description: when the Magi safety check stops trading, pulls pool liquidity or leaves Magi, and what the Claude risk check may decide; rulings of 2026-12-16, 2026-12-18, 2026-12-21, 2026-12-22 and 2026-12-24
type: project
---

The lead developer (josephsavage) set these rules for the Magi safety check (`hivesbi/magi_safety.py`) on 2026-12-16, and approved the build the same day:

- The check runs at the **start of every arbitrage cycle**, not as a separate job: a cycle always falls inside the hour a merged Magi rule change takes to apply, "unless nodes go out".
- Alerts alone are not enough: Magi code can change consensus rules about an hour after it merges, and nodes that do not follow drop out instead of blocking the change. So a failed or unclear check is treated as a risk sign, not only an alert.
- The Claude risk check may **only add safety** (pause, stop, withdraw). It never restarts trading or lifts a stop; code enforces that (`level_for_verdict`, `most_serious`). Only an operator's `--accept-baseline` and `--clear-stop` do, or the end of a contract-upgrade hold (below).
- Do not withdraw on every Magi merge. Keep a risk list of files and rules, and withdraw only when those change.
- **Leaving a pool costs no fee**, so a contract or router change pulls the liquidity on any risk sign ("high sensitivity").
- **Leaving Magi with a bridge fee** (BTC, ETH, USDC) needs a high bar, and then only when that balance is worth **over 100 HBD**, priced from its HBD pool on Magi (a shared Three Legacy oracle may replace this later). HBD and HIVE go back to Hive on any full exit. Custom tokens such as LASSECASH never bridge out.

On 2026-12-18, during the PR #143 review (question Q1), the lead developer ruled on when trading resumes after a change:

- **Contract upgrade** (a watched contract's code, or its queued update, changes; Magi holds a queued update for a 48-hour cooldown): trading resumes by itself 24 hours after the upgrade lands, so 72 hours without trading from a queued update. That gives the operator time to look for a vulnerability and either resume early (`--clear-stop`) or disable trading (`--disable-trading`). A later upgrade only moves the resume time later. The hold ends by itself only when every finding in it at stop or above is a contract upgrade. An owner change is not an upgrade.
- **Consensus upgrade** (Magi applies it about an hour after it merges, and it triggers the withdrawal): trading stays disabled until an operator reactivates it.
- A Claude verdict of `unchanged` or `decreased`, at any confidence, never lets a node release on a risk-list file resume trading. Such a release stops trading until an operator clears it. A release that touches no risk-list file (and no test or doc only) still pauses one cycle.

On 2026-12-21, during the second PR #143 review (question Q2), the lead developer ruled that the job prints an `ALERT:` line every cycle while the level is stop or above (a held stop, a contract-upgrade hold, or an exit level; `level_alert`), and one for each live exit row that ends FAILED. The operator reads the journal, and `journalctl ... | grep ALERT` must show these states.

On 2026-12-21, after a router upgrade tripped the old `exit_altera` level, the lead developer ruled on which pools an exit empties:

- **The pool exits are a hierarchy.** A contract upgrade on one pool is the lowest withdrawal trigger: it empties that pool only (`exit_pool`). A change that affects every pool, such as the router contract or contract execution in a node release, empties every pool the account holds LP in. The level is renamed `exit_all_pools` (it was `exit_altera`; the stored number, 4, is unchanged).
- **The pools come from the chain, not a config list.** The check reads the account's own Magi deposits (router `deposit` calls and direct `add_liquidity` calls) and keeps every pool in `magi_positions` as a registry it can fall back on. On that day the account held LP in seven pools while config listed one.
- **Never exit the LasseCash core pool.** Its liquidity rewards are time-weighted, and a fast exit would hurt them severely. The LasseCash Altera pool is exited when it is affected.
- **An unreadable pool is skipped, not the whole check** (PR #146 review, question Q1, same day). When one tracked pool's state cannot be read, the check skips that pool for the cycle and prints an `ALERT:` line, and the other pools' exits go on. The check plans no removal from the skipped pool from a stale LP figure, keeps watching its contract with its stored exposure, and pauses trading for the cycle. The `ALERT:` line prints when the pool becomes unreadable, not every cycle (money-safety.md section 4).

On 2026-12-22, during the second PR #146 review, the lead developer ruled on empty answers from a Magi node:

- **A dropped deposit contract is read again at each full scan** (question Q1, option b). Three empty reads drop a contract only until the next 24-hour scan of the account's history.
- **A missing contract record is a failed read, not a risk sign** (question Q2: "failed read, pause and retry"). When Magi returns no record for a watched contract, the check pauses, keeps the baseline and reads again next cycle. It never sets an exit level. This is narrower than the 2026-12-16 rule on failed or unclear checks: that rule still covers a failed risk check and an unreadable release.

On 2026-12-24, on the findings of the fourth PR #146 review, the lead developer ruled:

- **The RC-short alert repeats every cycle** (F1), "so it's quickly visible on opening journalctl without having to dig through logs to determine RC status".
- **On a full exit, HBD leaves last** (F3). The check confirms first that every pool removal succeeded, and every other withdrawal over the threshold (`min_fee_exit_value_hbd`). When a step keeps failing, the full withdrawal completes just before the time window ends: 48 hours for a contract change, 1 hour for a critical consensus update.
- **A pool or router change never escalates to `full_exit`**, "because full_exit does nothing to enhance funds security". The 48-hour window therefore applies to wallet contracts only.
- **Wallet contracts are reviewed.** Any change on the 48-hour timer to a contract through which the nodes secure HIVE, HBD, BTC and the like is reviewed for safety. It triggers `full_exit` when the security of the funds can be expected to degrade, or when the impact cannot be assessed.
- **A node release on the code that secures HIVE and HBD sets `full_exit` when nobody can assess it.** HIVE and HBD have no wallet contract, because node code controls the account `vsc.gateway`. Before, such a release set `exit_all_pools`, and HBD stayed on Magi.

How the build reads these rulings (not separate rulings): the code that secures HIVE and HBD is the `full_exit` list of `risk_paths`. A release whose diff cannot be read counts as a release on that list, and so does an `increased` verdict below the confidence bar. None of these allows a paid exit of BTC, ETH or USDC, which keeps the high bar of 2026-12-16. A verdict with low confidence, an owner change, and a risk check that is off all count as "cannot be assessed". A safe verdict sets the ordinary contract-upgrade stop of 2026-12-18.

**Why:** "flee to safety when risk profile is higher, but without paying too high a fee cost or crashing the pools/markets", and "we do want to be cost aware and have a high risk threshold before auto withdrawal".

**How to apply:** keep every switch (`magi_safety.enabled`, `magi_safety.act`, `magi_risk_assessment.enabled`) off in `config.example.json`. A first live exit needs the lead developer's yes. Never add a code path in which a verdict lowers the level; the only automatic way down is `hold_expired`, for a hold made only of contract upgrades; `tests/test_magi_safety.py` checks every verdict against every level. The BTC, ETH and USDC bridge-out calls were not verified from source, so those steps only alert ("needs manual withdrawal") until someone verifies the format. See [[lassecash-arb-sizing-rulings]].
