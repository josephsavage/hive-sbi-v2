-- Adds the refund write-ahead table and the switch time for the rule that HBD
-- is a unit transfer only (hivesbi/refunds.py, hivesbi/parse_hist_op.py).
-- Safe to run more than once. Apply right before the new code runs, because
-- hsbi_transfer.py stops without it:
--   mysql < sql/20261222_refund_log.sql
-- refund_log: one row per refund attempt. manual_due = 1 marks a refund that
--   an operator must pay by hand (hsbi_refunds.py).
-- configuration.hbd_unit_only_from: UTC time of this migration. An HBD
--   transfer before it keeps the old result. A second run keeps the first time.
USE `sbi`;

CREATE TABLE IF NOT EXISTS `refund_log` (
  `id` bigint(20) unsigned NOT NULL AUTO_INCREMENT,
  `source_account` varchar(16) NOT NULL,
  `source_index` int(11) DEFAULT NULL,
  `source_trx_id` varchar(64) DEFAULT NULL,
  `attempt` tinyint(3) unsigned NOT NULL DEFAULT 1,
  `recipient` varchar(16) NOT NULL,
  `amount` decimal(15,3) NOT NULL,
  `symbol` varchar(5) NOT NULL,
  `memo` varchar(255) NOT NULL,
  `sender_account` varchar(16) NOT NULL,
  `status` enum('PENDING','BROADCAST','CONFIRMED','FAILED') NOT NULL,
  `manual_due` tinyint(1) NOT NULL DEFAULT 0,
  `trx_id` varchar(64) DEFAULT NULL,
  `error_message` text DEFAULT NULL,
  `broadcast_at` datetime DEFAULT NULL,
  `created_at` datetime NOT NULL,
  `updated_at` datetime NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_source_attempt` (`source_account`,`source_index`,`attempt`),
  KEY `idx_status` (`status`),
  KEY `idx_manual_due` (`manual_due`),
  KEY `idx_trx_id` (`trx_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb3 COLLATE=utf8mb3_general_ci;

ALTER TABLE `configuration`
  ADD COLUMN IF NOT EXISTS `hbd_unit_only_from` datetime DEFAULT NULL;

-- last_paid_comment has ON UPDATE current_timestamp(), so it is set to itself.
UPDATE `configuration`
SET `hbd_unit_only_from` = UTC_TIMESTAMP(), `last_paid_comment` = `last_paid_comment`
WHERE `hbd_unit_only_from` IS NULL;
