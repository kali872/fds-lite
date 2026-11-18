-- 기존 TransactionData 테이블을 새 거래 데이터 형식으로 전환하는 수동 마이그레이션.
-- 기존 행의 dest_prev_count는 원본 데이터가 없으므로 0으로 초기화한다.
ALTER TABLE TransactionData
    ADD COLUMN dest_prev_count INT NOT NULL DEFAULT 0,
    DROP INDEX idx_transaction_step,
    DROP COLUMN step,
    DROP COLUMN nameOrig,
    DROP COLUMN orig_tx_count,
    DROP COLUMN orig_avg_amount,
    ALTER COLUMN dest_prev_count DROP DEFAULT;
