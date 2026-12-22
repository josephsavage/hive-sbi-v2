# Test index

pytest discovers `tests/` with default settings. The repository has no `pytest.ini` or `pyproject.toml`.

Run the tests in the app container, so the versions match production:

```powershell
docker compose up -d mariadb
docker compose run --rm app pytest -q

# One file
docker compose run --rm app pytest tests/test_lassecash.py -q
```

The DB-backed tests connect to the local MariaDB (`sbi` through `config.json` `databaseConnector2`). Each one runs inside a transaction that it rolls back. A DB-backed test skips when MariaDB or `config.json` is unavailable. Check `docker compose ps` before a run, and start MariaDB when it is down.

| File | Covers | Needs MariaDB |
|---|---|---|
| `tests/test_memo.py` | `MemoParser` in `hivesbi/memo_parser.py`: sponsor and sponsee extraction from free-text transfer memos, with a mocked `Account` and blockchain. Add a case here for every memo-parsing change. | No |
| `tests/test_virtual_tokens.py` | Delegation `virtual_tokens` (`hsbi_check_delegation.py`); write-ahead token issuance intents; the Management 10% issuance; settlement of unconfirmed issuances (`hsbi_token_snapshot.py`, `hivesbi/issuance_log.py`); broadcast pacing at the `custom_json` gate, run through the real nectarengine `Wallet` code, the gate install in `TokenIssuer.__init__` and the fail-closed check without the gate, the block-limit hold-off, the transient/permanent classification of lookup errors, and the never-broadcast prefix (`hivesbi/issue.py`); Unit Conversion rows that stay PENDING on every error, and the operator instruction on their alert line (`hivesbi/parse_hist_op.py`, `hsbi_token_snapshot.py`). | Partly: the pure-logic tests run anywhere. |
| `tests/test_lassecash.py` | The LasseCash companion vote: the Magi client (`hivesbi/magi.py`), candidate, cap, weight and settlement rules (`hivesbi/lassecash.py`), the job and its backfill (`hsbi_lassecash_vote.py`), and the staker refresh hook in `hsbi_token_snapshot.main()`. | Partly: the DB tests also skip when `lassecash_votes` lacks the current columns. The `member_root_posts` test reads `posts_comments` in `sbi_steem_ops` (`databaseConnector`). |
| `tests/test_lassecash_arb.py` | The LASSECASH cross-pool arbitrage: pool reads, quotes, the 1% caps, the overshoot and reserve guards, the profit floor, call payloads and return parsing, leg classification and outcome flags (`hivesbi/lassecash_arb.py`); the Magi arbitrage reads, and the account transaction listing and contract call listing through one paged `findTransaction` read (`hivesbi/magi.py`); the job's trade, the one-run front-run pause, settle (a Magi `FAILED` verdict wins over a balance inflow), the trip and exit history lookups and entry point (`hsbi_lassecash_arb.py`), with a fake Magi that prices dry runs and a fake `hivesbi.settings`; the `sbirunner.sh` hook. Needs no nectar. | Partly: only `DBHelperTests` (the `lassecash_arb_log` helpers and the `PAUSED` row) need it, and skip when the table is missing. |
| `tests/test_magi_safety.py` | The Magi safety check (`hivesbi/magi_safety.py`): that the level only rises (every risk verdict against every level and hard rule; no verdict resumes trading on a risk-list file), file categories, Go config parsing and the hard rules, the Claude request and its strict verdict parsing, release review, baseline and held stops, the contract-upgrade hold that ends 24 hours after the upgrade lands and `--disable-trading`, pool discovery from the account's deposits and the exit hierarchy (one pool's upgrade empties that pool, a router upgrade empties every pool with LP, the LasseCash core pool is never a target, a change to a pool without LP is baseline, a failed scan alerts once and keeps the known pools, also when the check then fails; only deposits the account signed count; a deposit contract read empty stays a candidate for 3 reads, gets 3 more after each full scan, and is kept when a later read fails; a router deposit that names no pool alerts once; the 24-hour full rescan; an unreadable or empty-read pool is skipped with one `ALERT:`, pauses trading, keeps its row and exposure, and does not stop the other pools' exits; an update queued before LP appears, and LP that vanishes as the code changes, set `exit_pool`, also across a failed contract read; a failed contract read or a missing contract record pauses with one `ALERT:` and keeps the baseline), the exit planner (pool removals, the first-reading and price-move guards, a skipped removal that does not hold back HBD/HIVE home, the 100 HBD and 5% bars for BTC/ETH/USDC), exit logging, deduplication and settling (no verdict, history lookup, stuck-row `ALERT:`), and the wiring and operator commands in `hsbi_lassecash_arb.py`. Fakes for Magi, GitHub, the Claude client and the tables. Needs no nectar. | Partly: only `DBTests` (the exit-log, hold, pool-registry and scan-cursor SQL) need it, and skip when `magi_exit_log` is missing. |

When you add a test file, add a row to this table.
