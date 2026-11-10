CREATE TABLE IF NOT EXISTS fds_account_state (
  account_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
  state_version BIGINT NOT NULL DEFAULT 0,
  max_step INT NOT NULL DEFAULT 0,
  history JSON NOT NULL
);
CREATE TABLE IF NOT EXISTS fds_results (
  transaction_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
  payload_hash CHAR(64) NOT NULL,
  payload JSON NOT NULL,
  sender_account_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  step INT NOT NULL,
  transaction_type VARCHAR(16) NOT NULL,
  amount DECIMAL(18,2) NOT NULL,
  history_count INT NOT NULL,
  history_sum DECIMAL(22,2) NOT NULL,
  risk_score DOUBLE NOT NULL,
  threshold DOUBLE NOT NULL,
  model_flag BOOLEAN NOT NULL,
  final_flag BOOLEAN NOT NULL,
  model_version VARCHAR(100) NOT NULL,
  feature_version VARCHAR(100) NOT NULL,
  synthetic_model BOOLEAN NOT NULL,
  account_version BIGINT NOT NULL,
  processing_ms DOUBLE NOT NULL,
  processed_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  INDEX results_time (processed_at),
  INDEX results_account (sender_account_id,step)
);
CREATE TABLE IF NOT EXISTS fds_alert_outbox (
  transaction_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
  payload JSON NOT NULL,
  attempts INT NOT NULL DEFAULT 0,
  available_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  delivered_at TIMESTAMP NULL
);
CREATE TABLE IF NOT EXISTS fds_rejections (
  message_key VARCHAR(256) CHARACTER SET ascii PRIMARY KEY,
  reason VARCHAR(100) NOT NULL,
  payload_hash CHAR(64) NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
