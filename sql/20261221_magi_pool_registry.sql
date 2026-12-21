-- Makes magi_positions the registry of every Magi pool that the safety check
-- tracks for the arbitrage account (hivesbi/magi_safety.py). Safe to run
-- more than once. Apply after sql/20261216_magi_safety.sql and before the
-- code that writes these columns runs:
--   mysql < sql/20261221_magi_pool_registry.sql
-- source: why the check tracks the pool: trade_pool (lassecash_arb.altera_pool_id),
--   config (magi_safety.pools) or deposit (found in the account's Magi transactions).
-- first_tx: the Magi transaction of the first deposit found, for a deposit pool.
-- discovered_at: when the check first read the pool.
-- The pool discovery cursor is the magi_watch row state:pool_scan.
USE `sbi`;

ALTER TABLE `magi_positions`
  ADD COLUMN IF NOT EXISTS `source` varchar(16) DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS `first_tx` varchar(64) DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS `discovered_at` datetime DEFAULT NULL;
