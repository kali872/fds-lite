-- TransactionData를 schema_version/step/nameOrig/nameDest 기반 형식으로 전환한다.
-- 기존 행은 원본 값을 복구할 수 없는 열을 NULL로 두고 schema_version을 legacy로 표시한다.
-- 이미 존재하는 열/인덱스는 건드리지 않아 현재 스키마와 이전 스키마 모두에서 실행 가능하다.

DELIMITER //
CREATE PROCEDURE migrate_transaction_data_v2()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = DATABASE() AND table_name = 'TransactionData' AND column_name = 'schema_version'
    ) THEN
        ALTER TABLE TransactionData ADD COLUMN schema_version VARCHAR(20) NOT NULL DEFAULT 'legacy' AFTER tx_id;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = DATABASE() AND table_name = 'TransactionData' AND column_name = 'step'
    ) THEN
        ALTER TABLE TransactionData ADD COLUMN step INT NULL AFTER tx_id;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = DATABASE() AND table_name = 'TransactionData' AND column_name = 'nameOrig'
    ) THEN
        ALTER TABLE TransactionData ADD COLUMN nameOrig VARCHAR(100) NULL AFTER step;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = DATABASE() AND table_name = 'TransactionData' AND column_name = 'nameDest'
    ) THEN
        ALTER TABLE TransactionData ADD COLUMN nameDest VARCHAR(100) NULL AFTER nameOrig;
    END IF;

    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = DATABASE() AND table_name = 'TransactionData' AND column_name = 'amount_ratio'
    ) THEN
        ALTER TABLE TransactionData DROP COLUMN amount_ratio;
    END IF;

    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = DATABASE() AND table_name = 'TransactionData' AND column_name = 'dest_prev_count'
    ) THEN
        ALTER TABLE TransactionData DROP COLUMN dest_prev_count;
    END IF;

    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = DATABASE() AND table_name = 'TransactionData' AND column_name = 'orig_tx_count'
    ) THEN
        ALTER TABLE TransactionData DROP COLUMN orig_tx_count;
    END IF;

    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = DATABASE() AND table_name = 'TransactionData' AND column_name = 'orig_avg_amount'
    ) THEN
        ALTER TABLE TransactionData DROP COLUMN orig_avg_amount;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM information_schema.statistics
        WHERE table_schema = DATABASE() AND table_name = 'TransactionData' AND index_name = 'idx_transaction_step'
    ) THEN
        CREATE INDEX idx_transaction_step ON TransactionData (step);
    END IF;
END//
DELIMITER ;

CALL migrate_transaction_data_v2();
DROP PROCEDURE migrate_transaction_data_v2;

ALTER TABLE TransactionData ALTER COLUMN schema_version SET DEFAULT 'legacy';
