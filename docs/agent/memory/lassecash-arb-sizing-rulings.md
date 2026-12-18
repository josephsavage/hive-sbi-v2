---
name: lassecash-arb-sizing-rulings
description: how hsbi_lassecash_arb.py sizes a round trip and when it trades; rulings of 2026-12-16
type: project
---

The lead developer (josephsavage) set these rules for the LASSECASH cross-pool arbitrage on 2026-12-16, while approving the plan:

- Each leg is capped at **1% average slippage** against its pool's spot price. That cap is the only size cap: "These pools are small."
- A trip trades the smaller of the two legs' caps, and the smaller of that and the most profitable size (the overshoot guard; profit is concave in size).
- The profit floor is **0.001 HBD** per round trip, after fees, from the dry run.
- **One round trip per cycle**, so a large mispricing never delays the rest of `sbirunner.sh`. A gap closes over many cycles.
- The account (`sbi-tokens`) never trades its HBD on Magi below **100 HBD**. The trip shrinks to fit, and the cycle skips when that leaves the profit under the floor.
- The `sbi-tokens` active key is in the production keys table.

**Why:** the pools are small, and the runner's other jobs come first. The reserve guards against the pools growing faster than the account's capital.

**How to apply:** change these numbers only on the lead developer's word. They live in `hivesbi/lassecash_arb.py` (`MAX_AVG_SLIPPAGE_BPS`) and the `lassecash_arb` block of `config.json` (`profit_floor_hbd`, `reserve_hbd`). See [[lassecash-arb-outcome-log]].
