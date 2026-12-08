CREATE DATABASE IF NOT EXISTS bankledger
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;

USE bankledger;

CREATE TABLE IF NOT EXISTS raw_batches (
    batch_id VARCHAR(64) PRIMARY KEY,
    source_filename VARCHAR(255) NOT NULL,
    file_sha256 CHAR(64) NOT NULL UNIQUE,
    total_rows INT NOT NULL CHECK (total_rows >= 0),
    clean_rows INT NOT NULL DEFAULT 0,
    quarantine_rows INT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL DEFAULT 'INGESTED',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS clean_transactions (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    transaction_id VARCHAR(64) NOT NULL UNIQUE,
    batch_id VARCHAR(64) NOT NULL,
    account_id VARCHAR(32) NOT NULL,
    amount DECIMAL(18, 2) NOT NULL,
    currency CHAR(3) NOT NULL CHECK (currency IN ('CLP', 'USD')),
    tx_type VARCHAR(16) NOT NULL CHECK (tx_type IN ('DEBIT', 'CREDIT')),
    occurred_at DATETIME NOT NULL,
    ingested_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_clean_batch FOREIGN KEY (batch_id) REFERENCES raw_batches(batch_id),
    INDEX idx_clean_tx_account_time (account_id, occurred_at)
);

CREATE TABLE IF NOT EXISTS quarantine_transactions (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL,
    raw_transaction_id VARCHAR(128),
    raw_payload TEXT NOT NULL,
    reject_reason VARCHAR(128) NOT NULL,
    rejected_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_quarantine_batch FOREIGN KEY (batch_id) REFERENCES raw_batches(batch_id),
    INDEX idx_quarantine_batch (batch_id)
);

CREATE TABLE IF NOT EXISTS internal_ledger (
    ledger_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    transaction_id VARCHAR(64) NOT NULL UNIQUE,
    account_id VARCHAR(32) NOT NULL,
    expected_amount DECIMAL(18, 2) NOT NULL,
    currency CHAR(3) NOT NULL CHECK (currency IN ('CLP', 'USD')),
    status VARCHAR(24) NOT NULL DEFAULT 'POSTED',
    posted_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS reconciliation_results (
    reconciliation_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL,
    transaction_id VARCHAR(64) NOT NULL,
    account_id VARCHAR(32) NOT NULL,
    discrepancy_type VARCHAR(40) NOT NULL CHECK (
        discrepancy_type IN (
            'AMOUNT_MISMATCH',
            'MISSING_IN_LEDGER',
            'MISSING_IN_ACQUIRER',
            'CURRENCY_MISMATCH'
        )
    ),
    acquirer_amount DECIMAL(18, 2),
    ledger_amount DECIMAL(18, 2),
    diff_amount DECIMAL(18, 2),
    severity VARCHAR(16) NOT NULL CHECK (severity IN ('LOW', 'MEDIUM', 'HIGH')),
    resolved BOOLEAN NOT NULL DEFAULT FALSE,
    detected_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_recon_batch FOREIGN KEY (batch_id) REFERENCES raw_batches(batch_id),
    UNIQUE KEY uq_recon_batch_tx_type (batch_id, transaction_id, discrepancy_type),
    INDEX idx_reconciliation_batch_sev (batch_id, severity, resolved)
);