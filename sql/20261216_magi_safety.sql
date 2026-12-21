-- Adds the Magi safety check tables for hsbi_lassecash_arb.py
-- (hivesbi/magi_safety.py). Safe to run more than once. Apply before
-- enabling magi_safety:
--   mysql < sql/20261216_magi_safety.sql
-- magi_watch: each watched value (contract code, owner and queued updates,
--   node release and consensus, withdrawal addresses) as accepted and as
--   last seen; the row state:hold keeps a held stop or exit.
-- magi_risk_review: one row per node release reviewed (hard rules and the
--   Claude risk check), kept so a release is reviewed once.
-- magi_positions: the account's LP in each watched pool, with the reserves,
--   as last read (big integers as decimal strings).
-- magi_exit_log: one row per exit step planned (pool removal or withdrawal),
--   SHADOW when magi_safety.act is off.
USE `sbi`;

CREATE TABLE IF NOT EXISTS `magi_watch` (
  `item` varchar(128) NOT NULL,
  `accepted_value` mediumtext DEFAULT NULL,
  `seen_value` mediumtext DEFAULT NULL,
  `accepted_at` datetime DEFAULT NULL,
  `seen_at` datetime DEFAULT NULL,
  `changed_at` datetime DEFAULT NULL,
  PRIMARY KEY (`item`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb3 COLLATE=utf8mb3_general_ci;

CREATE TABLE IF NOT EXISTS `magi_risk_review` (
  `id` bigint(20) unsigned NOT NULL AUTO_INCREMENT,
  `from_commit` varchar(64) NOT NULL,
  `to_commit` varchar(64) NOT NULL,
  `status` enum('OK','FAILED') NOT NULL,
  `category` varchar(16) NOT NULL,
  `verdict_json` text DEFAULT NULL,
  `findings_json` mediumtext DEFAULT NULL,
  `files_json` mediumtext DEFAULT NULL,
  `error_message` text DEFAULT NULL,
  `attempts` int(11) NOT NULL DEFAULT 1,
  `created_at` datetime NOT NULL,
  `updated_at` datetime NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uniq_release` (`from_commit`,`to_commit`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb3 COLLATE=utf8mb3_general_ci;

CREATE TABLE IF NOT EXISTS `magi_positions` (
  `pool_id` varchar(64) NOT NULL,
  `account` varchar(16) NOT NULL,
  `asset0` varchar(32) DEFAULT NULL,
  `asset1` varchar(32) DEFAULT NULL,
  `reserve0` varchar(80) NOT NULL,
  `reserve1` varchar(80) NOT NULL,
  `total_lp` varchar(80) NOT NULL,
  `lp` varchar(80) NOT NULL,
  `seen_at` datetime NOT NULL,
  PRIMARY KEY (`pool_id`,`account`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb3 COLLATE=utf8mb3_general_ci;

CREATE TABLE IF NOT EXISTS `magi_exit_log` (
  `id` bigint(20) unsigned NOT NULL AUTO_INCREMENT,
  `status` enum('SHADOW','SKIPPED','PENDING','BROADCAST','CONFIRMED','FAILED') NOT NULL,
  `level` varchar(16) NOT NULL,
  `step` varchar(24) NOT NULL,
  `target` varchar(64) NOT NULL,
  `amount` varchar(80) NOT NULL,
  `value_milli` bigint(20) DEFAULT NULL,
  `reason` text DEFAULT NULL,
  `op_id` varchar(24) DEFAULT NULL,
  `body_json` text DEFAULT NULL,
  `trx_id` varchar(64) DEFAULT NULL,
  `error_message` text DEFAULT NULL,
  `created_at` datetime NOT NULL,
  `updated_at` datetime NOT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_status` (`status`),
  KEY `idx_step_target` (`step`,`target`),
  KEY `idx_created` (`created_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb3 COLLATE=utf8mb3_general_ci;
