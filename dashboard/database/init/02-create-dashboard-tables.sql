CREATE TABLE IF NOT EXISTS DetectionData (
    tx_id          VARCHAR(100) NOT NULL,
    risk_score     DOUBLE NOT NULL,
    threshold      DOUBLE NOT NULL,
    is_suspicious  BOOLEAN NOT NULL,
    model_version  VARCHAR(100) NOT NULL,
    processed_at   DATETIME(3) NOT NULL,
    PRIMARY KEY (tx_id),
    INDEX idx_detection_suspicious_time (is_suspicious, processed_at),
    INDEX idx_detection_risk_score (risk_score)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS TransactionData (
    tx_id           VARCHAR(100) NOT NULL,
    step            INT NOT NULL,
    nameOrig        VARCHAR(100) NOT NULL,
    type            VARCHAR(30) NOT NULL,
    amount          DOUBLE NOT NULL,
    oldbalanceOrg   DOUBLE NOT NULL,
    amount_ratio    DOUBLE NOT NULL,
    orig_tx_count   INT NOT NULL,
    orig_avg_amount DOUBLE NOT NULL,
    PRIMARY KEY (tx_id),
    INDEX idx_transaction_step (step),
    INDEX idx_transaction_type (type)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
