-- Adds lassecash_arb_log for hsbi_lassecash_arb.py (LASSECASH cross-pool
-- arbitrage). Safe to run more than once. Apply before enabling the job:
--   mysql < sql/20261216_lassecash_arb.sql
-- (hsbi_lassecash_arb.py: one row per LASSECASH round trip between the core
-- pool and the Altera pool. HBD amounts are milli-HBD, LASSECASH amounts are
-- 1e8 base units. intended_* come from the dry run, actual_* from the
-- account's balances when the trip settles.)
USE `sbi`;

CREATE TABLE IF NOT EXISTS `lassecash_arb_log` (
  `id` bigint(20) unsigned NOT NULL AUTO_INCREMENT,
  `status` enum('SHADOW','PENDING','BROADCAST','CONFIRMED','FAILED','PAUSED') NOT NULL,
  `account` varchar(16) NOT NULL,
  `direction` varchar(16) NOT NULL,
  `quoted_block` bigint(20) DEFAULT NULL,
  `trx_id` varchar(64) DEFAULT NULL,
  `trx_block` bigint(20) DEFAULT NULL,
  `reserves_before` text DEFAULT NULL,
  `balances_before` text DEFAULT NULL,
  `balances_after` text DEFAULT NULL,
  `calls_json` text DEFAULT NULL,
  `intended_hbd_in` bigint(20) NOT NULL,
  `intended_lc_mid` bigint(20) NOT NULL,
  `intended_sell_units` bigint(20) NOT NULL,
  `intended_hbd_out` bigint(20) NOT NULL,
  `intended_profit` bigint(20) NOT NULL,
  `actual_hbd_in` bigint(20) DEFAULT NULL,
  `actual_lc_mid` bigint(20) DEFAULT NULL,
  `actual_hbd_out` bigint(20) DEFAULT NULL,
  `actual_profit` bigint(20) DEFAULT NULL,
  `deviation` bigint(20) DEFAULT NULL,
  `failed_legs` enum('none','buy','sell','both') DEFAULT NULL,
  `fail_reason` text DEFAULT NULL,
  `outcome_flag` varchar(24) DEFAULT NULL,
  `other_swaps` text DEFAULT NULL,
  `error_message` text DEFAULT NULL,
  `broadcast_at` datetime DEFAULT NULL,
  `settled_at` datetime DEFAULT NULL,
  `created_at` datetime NOT NULL,
  `updated_at` datetime NOT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_status` (`status`),
  KEY `idx_created` (`created_at`),
  KEY `idx_settled` (`settled_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb3 COLLATE=utf8mb3_general_ci;

-- PAUSED (added 2026-12-18): a run that made no trip after two front-run or
-- sandwich flags in a row. The row ends the streak, so the pause lasts one
-- run. This statement updates a table that an earlier run of this file made.
ALTER TABLE `lassecash_arb_log`
  MODIFY `status` enum('SHADOW','PENDING','BROADCAST','CONFIRMED','FAILED','PAUSED') NOT NULL;
