-- =============================================================================
-- Financial Event Processing Platform - PostgreSQL Schema
-- =============================================================================
-- Every consumer service owns its own tables and enforces idempotency via
-- UNIQUE constraints on event_id inside atomic database transactions.
-- =============================================================================

-- 1. Financial Analytics Consumer Tables (Consumer Group: financial-analytics-group)
CREATE TABLE IF NOT EXISTS analytics_processed_events (
    event_id            VARCHAR(128) PRIMARY KEY,
    transaction_id      VARCHAR(128) NOT NULL,
    account_id          VARCHAR(64)  NOT NULL,
    target_account_id   VARCHAR(64),
    event_type          VARCHAR(32)  NOT NULL,
    amount              NUMERIC(18, 2) NOT NULL,
    currency            VARCHAR(8)   NOT NULL DEFAULT 'USD',
    status              VARCHAR(32)  NOT NULL,
    sequence_no         BIGINT,
    kafka_topic         VARCHAR(128) NOT NULL,
    kafka_partition     INT          NOT NULL,
    kafka_offset        BIGINT       NOT NULL,
    processed_by_pod    VARCHAR(128) NOT NULL,
    event_timestamp     TIMESTAMPTZ  NOT NULL,
    processed_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_analytics_events_account
    ON analytics_processed_events (account_id, kafka_partition, kafka_offset);

CREATE INDEX IF NOT EXISTS idx_analytics_events_pod
    ON analytics_processed_events (processed_by_pod);

CREATE TABLE IF NOT EXISTS account_analytics (
    account_id          VARCHAR(64) PRIMARY KEY,
    total_deposits      NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
    total_withdrawals   NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
    total_transfers_out NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
    total_transfers_in  NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
    net_balance         NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
    event_count         BIGINT         NOT NULL DEFAULT 0,
    last_event_id       VARCHAR(128),
    last_kafka_offset   BIGINT,
    updated_at          TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

-- 2. Fraud Detection Consumer Tables (Consumer Group: fraud-detection-group)
CREATE TABLE IF NOT EXISTS fraud_processed_events (
    event_id            VARCHAR(128) PRIMARY KEY,
    transaction_id      VARCHAR(128) NOT NULL,
    account_id          VARCHAR(64)  NOT NULL,
    event_type          VARCHAR(32)  NOT NULL,
    amount              NUMERIC(18, 2) NOT NULL,
    kafka_partition     INT          NOT NULL,
    kafka_offset        BIGINT       NOT NULL,
    processed_by_pod    VARCHAR(128) NOT NULL,
    risk_score          INT          NOT NULL DEFAULT 0,
    flagged             BOOLEAN      NOT NULL DEFAULT FALSE,
    event_timestamp     TIMESTAMPTZ  NOT NULL,
    processed_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fraud_events_account_ts
    ON fraud_processed_events (account_id, event_timestamp DESC);

CREATE TABLE IF NOT EXISTS fraud_alerts (
    id                  BIGSERIAL PRIMARY KEY,
    event_id            VARCHAR(128) NOT NULL UNIQUE,
    transaction_id      VARCHAR(128) NOT NULL,
    account_id          VARCHAR(64)  NOT NULL,
    event_type          VARCHAR(32)  NOT NULL,
    amount              NUMERIC(18, 2) NOT NULL,
    risk_score          INT          NOT NULL,
    severity            VARCHAR(16)  NOT NULL,
    reasons             TEXT         NOT NULL,
    kafka_partition     INT          NOT NULL,
    kafka_offset        BIGINT       NOT NULL,
    processed_by_pod    VARCHAR(128) NOT NULL,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fraud_alerts_account
    ON fraud_alerts (account_id, created_at DESC);

-- 3. Transaction Statement Consumer Tables (Consumer Group: transaction-statement-group)
CREATE TABLE IF NOT EXISTS statement_entries (
    id                  BIGSERIAL PRIMARY KEY,
    event_id            VARCHAR(128) NOT NULL UNIQUE,
    transaction_id      VARCHAR(128) NOT NULL,
    account_id          VARCHAR(64)  NOT NULL,
    target_account_id   VARCHAR(64),
    event_type          VARCHAR(32)  NOT NULL,
    amount              NUMERIC(18, 2) NOT NULL,
    signed_delta        NUMERIC(18, 2) NOT NULL,
    running_balance     NUMERIC(18, 2) NOT NULL,
    currency            VARCHAR(8)   NOT NULL DEFAULT 'USD',
    status              VARCHAR(32)  NOT NULL,
    sequence_no         BIGINT,
    kafka_partition     INT          NOT NULL,
    kafka_offset        BIGINT       NOT NULL,
    processed_by_pod    VARCHAR(128) NOT NULL,
    event_timestamp     TIMESTAMPTZ  NOT NULL,
    recorded_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_statement_account_order
    ON statement_entries (account_id, id ASC);

CREATE INDEX IF NOT EXISTS idx_statement_account_partition_offset
    ON statement_entries (account_id, kafka_partition, kafka_offset);

-- 4. DLQ Audit Log (Optional secondary audit table populated by consumers when routing to DLQ)
CREATE TABLE IF NOT EXISTS dlq_audit_log (
    id                  BIGSERIAL PRIMARY KEY,
    source_service      VARCHAR(64)  NOT NULL,
    original_topic      VARCHAR(128) NOT NULL,
    original_partition  INT          NOT NULL,
    original_offset     BIGINT       NOT NULL,
    message_key         VARCHAR(128),
    reason              TEXT         NOT NULL,
    raw_payload         TEXT         NOT NULL,
    pod_name            VARCHAR(128) NOT NULL,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Helpful summary view for verification scripts
CREATE OR REPLACE VIEW v_platform_summary AS
SELECT
    (SELECT COUNT(*) FROM analytics_processed_events) AS analytics_events,
    (SELECT COUNT(*) FROM account_analytics)          AS analytics_accounts,
    (SELECT COUNT(*) FROM fraud_processed_events)     AS fraud_events,
    (SELECT COUNT(*) FROM fraud_alerts)               AS fraud_alerts,
    (SELECT COUNT(*) FROM statement_entries)          AS statement_entries,
    (SELECT COUNT(*) FROM dlq_audit_log)              AS dlq_audit_rows;
