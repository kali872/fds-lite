-- Initial FDS transaction table.
-- MySQL executes this file automatically when mysql_data is initialized for the first time.

CREATE TABLE IF NOT EXISTS `TradeData` (
    `step` INT NOT NULL,
    `type` VARCHAR(20) NOT NULL,
    `amount` DOUBLE NOT NULL,
    `nameOrig` VARCHAR(64) NOT NULL,
    `oldbalanceOrg` DOUBLE NOT NULL,
    `newbalanceOrig` DOUBLE NOT NULL,
    `nameDest` VARCHAR(64) NOT NULL,
    `oldbalanceDest` DOUBLE NOT NULL,
    `newbalanceDest` DOUBLE NOT NULL,
    `isFraud` TINYINT NOT NULL DEFAULT 0,
    `isFlaggedFraud` TINYINT NOT NULL DEFAULT 0,
    `isFullTransferAttempt` TINYINT(1) NOT NULL DEFAULT 0,
    `isAmountSurge` TINYINT(1) NOT NULL DEFAULT 0,
    `isRepeatedTransaction` TINYINT(1) NOT NULL DEFAULT 0,
    `isHighRiskType` TINYINT(1) NOT NULL DEFAULT 0,
    CONSTRAINT `chk_tradedata_isfraud` CHECK (`isFraud` IN (0, 1)),
    CONSTRAINT `chk_tradedata_isflaggedfraud` CHECK (`isFlaggedFraud` IN (0, 1)),
    CONSTRAINT `chk_tradedata_fulltransfer` CHECK (`isFullTransferAttempt` IN (0, 1)),
    CONSTRAINT `chk_tradedata_amountsurge` CHECK (`isAmountSurge` IN (0, 1)),
    CONSTRAINT `chk_tradedata_repeated` CHECK (`isRepeatedTransaction` IN (0, 1)),
    CONSTRAINT `chk_tradedata_highrisk` CHECK (`isHighRiskType` IN (0, 1))
) ENGINE=InnoDB
  DEFAULT CHARACTER SET=utf8mb4
  COLLATE=utf8mb4_0900_ai_ci;
