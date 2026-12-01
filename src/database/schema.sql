
-- ============================================================
-- REAL-TIME FRAUD DETECTION & INTELLIGENCE PLATFORM
-- PostgreSQL Database Schema
-- ============================================================

-- ============================================================
-- 1. TRANSACTIONS
-- Stores selected original IEEE-CIS transaction attributes.
-- Remaining original columns are stored in JSONB.
-- ============================================================

CREATE TABLE IF NOT EXISTS transactions (

    transaction_id BIGINT PRIMARY KEY,

    dataset_split VARCHAR(10) NOT NULL
        CHECK (dataset_split IN ('train', 'test')),

    is_fraud SMALLINT
        CHECK (is_fraud IN (0, 1)),

    transaction_dt BIGINT,

    transaction_amt NUMERIC(12, 2),

    other_columns JSONB,

    source_file VARCHAR(255),

    batch_id VARCHAR(100),

    ingestion_ts TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);


-- ============================================================
-- 2. IDENTITY
-- Stores identity information associated with transactions.
-- A transaction can have zero or one identity record.
-- ============================================================

CREATE TABLE IF NOT EXISTS identity (

    transaction_id BIGINT PRIMARY KEY,

    identity_columns JSONB,

    source_file VARCHAR(255),

    batch_id VARCHAR(100),

    ingestion_ts TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_identity_transaction
        FOREIGN KEY (transaction_id)
        REFERENCES transactions(transaction_id)
        ON DELETE CASCADE
);


-- ============================================================
-- 3. SILVER TRANSACTIONS
-- Stores cleaned and joined transaction data.
-- One processed record per transaction.
-- ============================================================

CREATE TABLE IF NOT EXISTS silver_transactions (

    transaction_id BIGINT PRIMARY KEY,

    is_fraud SMALLINT
        CHECK (is_fraud IN (0, 1)),

    has_identity BOOLEAN NOT NULL DEFAULT FALSE,

    transaction_dt BIGINT,

    transaction_amt NUMERIC(12, 2),

    event_day INTEGER,

    cleaned_columns JSONB,

    batch_id VARCHAR(100),

    processed_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_silver_transaction
        FOREIGN KEY (transaction_id)
        REFERENCES transactions(transaction_id)
        ON DELETE CASCADE
);


-- ============================================================
-- 4. GOLD FEATURES
-- Stores engineered features used for ML.
-- One feature record per transaction in this design.
-- ============================================================

CREATE TABLE IF NOT EXISTS gold_features (

    transaction_id BIGINT PRIMARY KEY,

    feature_columns JSONB NOT NULL,

    feature_version VARCHAR(50) NOT NULL,

    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_gold_feature_transaction
        FOREIGN KEY (transaction_id)
        REFERENCES silver_transactions(transaction_id)
        ON DELETE CASCADE
);


-- ============================================================
-- 5. MODEL RUNS
-- Stores information about individual model executions.
-- ============================================================

CREATE TABLE IF NOT EXISTS model_runs (

    run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    model_name VARCHAR(100) NOT NULL,

    model_version VARCHAR(50),

    started_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    completed_at TIMESTAMPTZ,

    status VARCHAR(30) NOT NULL,

    parameters JSONB,

    metrics JSONB
);


-- ============================================================
-- 6. GOLD PREDICTIONS
-- Stores model predictions for individual transactions.
-- Multiple predictions can exist for one transaction.
-- ============================================================

CREATE TABLE IF NOT EXISTS gold_predictions (

    prediction_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    transaction_id BIGINT NOT NULL,

    run_id UUID NOT NULL,

    fraud_score NUMERIC(8, 7) NOT NULL
        CHECK (fraud_score BETWEEN 0 AND 1),

    predicted_label SMALLINT NOT NULL
        CHECK (predicted_label IN (0, 1)),

    threshold NUMERIC(8, 7)
        CHECK (threshold BETWEEN 0 AND 1),

    prediction_ts TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_prediction_transaction
        FOREIGN KEY (transaction_id)
        REFERENCES transactions(transaction_id),

    CONSTRAINT fk_prediction_model_run
        FOREIGN KEY (run_id)
        REFERENCES model_runs(run_id)
);


-- ============================================================
-- 7. PIPELINE RUNS
-- Stores information about each pipeline execution.
-- ============================================================

CREATE TABLE IF NOT EXISTS pipeline_runs (

    run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    started_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    completed_at TIMESTAMPTZ,

    status VARCHAR(30) NOT NULL
);


-- ============================================================
-- 8. PIPELINE LOGS
-- Stores execution details for individual pipeline stages.
-- One pipeline run can have multiple log records.
-- ============================================================

CREATE TABLE IF NOT EXISTS pipeline_logs (

    log_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    run_id UUID NOT NULL,

    stage VARCHAR(100) NOT NULL,

    status VARCHAR(30) NOT NULL,

    row_count BIGINT
        CHECK (row_count >= 0),

    error_message TEXT,

    run_ts TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_pipeline_log_run
        FOREIGN KEY (run_id)
        REFERENCES pipeline_runs(run_id)
        ON DELETE CASCADE
);


-- ============================================================
-- 9. INDEXES
-- Improve lookup and filtering performance.
-- ============================================================

CREATE INDEX IF NOT EXISTS idx_transactions_split
    ON transactions(dataset_split);

CREATE INDEX IF NOT EXISTS idx_transactions_batch
    ON transactions(batch_id);

CREATE INDEX IF NOT EXISTS idx_identity_batch
    ON identity(batch_id);

CREATE INDEX IF NOT EXISTS idx_silver_has_identity
    ON silver_transactions(has_identity);

CREATE INDEX IF NOT EXISTS idx_gold_predictions_transaction
    ON gold_predictions(transaction_id);

CREATE INDEX IF NOT EXISTS idx_gold_predictions_run
    ON gold_predictions(run_id);

CREATE INDEX IF NOT EXISTS idx_gold_predictions_timestamp
    ON gold_predictions(prediction_ts);

CREATE INDEX IF NOT EXISTS idx_pipeline_logs_run
    ON pipeline_logs(run_id);


-- ============================================================
-- END OF SCHEMA
-- ============================================================
