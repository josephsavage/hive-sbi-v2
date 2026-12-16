---
name: magi-safety-rulings
description: when the Magi safety check stops trading, pulls pool liquidity or leaves Magi, and what the Claude risk check may decide; rulings of 2026-12-16
type: project
generated_by: claude-opus-5-5
effort: unknown
date: 2026-12-16
---

The lead developer (josephsavage) set these rules for the Magi safety check (`hivesbi/magi_safety.py`) on 2026-12-16, and approved the build the same day:

- The check runs at the **start of every arbitrage cycle**, not as a separate job: a cycle always falls inside the hour a merged Magi rule change takes to apply, "unless nodes go out".
- Alerts alone are not enough: Magi code can change consensus rules about an hour after it merges, and nodes that do not follow drop out instead of blocking the change. So a failed or unclear check is treated as a risk sign, not only an alert.
- The Claude risk check may **only add safety** (pause, stop, withdraw). It never restarts trading or lifts a stop; code enforces that (`level_for_verdict`, `most_serious`). Only an operator's `--accept-baseline` and `--clear-stop` do.
- Do not withdraw on every Magi merge. Keep a risk list of files and rules, and withdraw only when those change.
- **Leaving a pool costs no fee**, so a contract or router change pulls the liquidity on any risk sign ("high sensitivity").
- **Leaving Magi with a bridge fee** (BTC, ETH, USDC) needs a high bar, and then only when that balance is worth **over 100 HBD**, priced from its HBD pool on Magi (a shared Three Legacy oracle may replace this later). HBD and HIVE go back to Hive on any full exit. Custom tokens such as LASSECASH never bridge out.

**Why:** "flee to safety when risk profile is higher, but without paying too high a fee cost or crashing the pools/markets", and "we do want to be cost aware and have a high risk threshold before auto withdrawal".

**How to apply:** keep every switch (`magi_safety.enabled`, `magi_safety.act`, `magi_risk_assessment.enabled`) off in `config.example.json`. A first live exit needs the lead developer's yes. Never add a code path in which a verdict lowers the level; `tests/test_magi_safety.py` checks every verdict against every level. The BTC, ETH and USDC bridge-out calls were not verified from source, so those steps only alert ("needs manual withdrawal") until someone verifies the format. See [[lassecash-arb-sizing-rulings]].
