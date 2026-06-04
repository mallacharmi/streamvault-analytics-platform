-- StreamVault Database Initialization Script
-- Creates all schemas and tables required for the analytics platform

-- ============================================================
-- SCHEMAS
-- ============================================================
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE SCHEMA IF NOT EXISTS audit;

-- ============================================================
-- RAW SCHEMA TABLES
-- ============================================================

CREATE TABLE IF NOT EXISTS raw.orders (
    order_id        VARCHAR(50)               PRIMARY KEY,
    user_id         VARCHAR(50)               NOT NULL,
    product_id      VARCHAR(50)               NOT NULL,
    quantity        INTEGER                   NOT NULL,
    unit_price      NUMERIC(10,2)             NOT NULL,
    discount_pct    NUMERIC(5,2)              DEFAULT 0,
    order_status    VARCHAR(20)               NOT NULL,
    region          VARCHAR(20)               NOT NULL,
    created_at      TIMESTAMP WITH TIME ZONE  NOT NULL,
    ingested_at     TIMESTAMP WITH TIME ZONE  DEFAULT NOW(),
    source_topic    VARCHAR(100)              NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.user_events (
    event_id        VARCHAR(50)               PRIMARY KEY,
    user_id         VARCHAR(50)               NOT NULL,
    event_type      VARCHAR(50)               NOT NULL,
    product_id      VARCHAR(50),
    session_id      VARCHAR(50)               NOT NULL,
    page_url        TEXT,
    device_type     VARCHAR(20),
    ip_address      VARCHAR(45),
    event_timestamp TIMESTAMP WITH TIME ZONE  NOT NULL,
    properties      JSONB,
    ingested_at     TIMESTAMP WITH TIME ZONE  DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.inventory_updates (
    update_id       VARCHAR(50)               PRIMARY KEY,
    product_id      VARCHAR(50)               NOT NULL,
    warehouse_id    VARCHAR(20)               NOT NULL,
    quantity_delta  INTEGER                   NOT NULL,
    update_type     VARCHAR(30)               NOT NULL,
    updated_at      TIMESTAMP WITH TIME ZONE  NOT NULL,
    ingested_at     TIMESTAMP WITH TIME ZONE  DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.session_metrics (
    session_id                  VARCHAR(50)               PRIMARY KEY,
    session_start               TIMESTAMP WITH TIME ZONE,
    session_end                 TIMESTAMP WITH TIME ZONE,
    session_duration_seconds    DOUBLE PRECISION,
    total_events                BIGINT,
    unique_products_viewed      BIGINT,
    reached_checkout            BOOLEAN,
    converted                   BOOLEAN,
    cart_abandonment            BOOLEAN,
    ingested_at                 TIMESTAMP WITH TIME ZONE  DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.fraud_alerts (
    alert_id        VARCHAR(50)               PRIMARY KEY,
    order_id        VARCHAR(50),
    user_id         VARCHAR(50)               NOT NULL,
    fraud_rule      VARCHAR(50)               NOT NULL,
    fraud_score     NUMERIC(5,4)              NOT NULL,
    detected_at     TIMESTAMP WITH TIME ZONE  DEFAULT NOW(),
    details         JSONB
);

-- ============================================================
-- AUDIT SCHEMA TABLES
-- ============================================================

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id              SERIAL                    PRIMARY KEY,
    pipeline_name       VARCHAR(100)              NOT NULL,
    run_date            DATE                      NOT NULL,
    status              VARCHAR(20)               NOT NULL,
    records_processed   BIGINT                    DEFAULT 0,
    records_failed      BIGINT                    DEFAULT 0,
    started_at          TIMESTAMP WITH TIME ZONE,
    finished_at         TIMESTAMP WITH TIME ZONE,
    error_message       TEXT
);

-- ============================================================
-- INDEXES FOR PERFORMANCE
-- ============================================================

CREATE INDEX IF NOT EXISTS idx_orders_user_id ON raw.orders(user_id);
CREATE INDEX IF NOT EXISTS idx_orders_created_at ON raw.orders(created_at);
CREATE INDEX IF NOT EXISTS idx_orders_region ON raw.orders(region);
CREATE INDEX IF NOT EXISTS idx_orders_status ON raw.orders(order_status);

CREATE INDEX IF NOT EXISTS idx_user_events_user_id ON raw.user_events(user_id);
CREATE INDEX IF NOT EXISTS idx_user_events_session_id ON raw.user_events(session_id);
CREATE INDEX IF NOT EXISTS idx_user_events_timestamp ON raw.user_events(event_timestamp);

CREATE INDEX IF NOT EXISTS idx_inventory_product_id ON raw.inventory_updates(product_id);
CREATE INDEX IF NOT EXISTS idx_inventory_warehouse_id ON raw.inventory_updates(warehouse_id);

CREATE INDEX IF NOT EXISTS idx_fraud_alerts_user_id ON raw.fraud_alerts(user_id);
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_rule ON raw.fraud_alerts(fraud_rule);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_name ON audit.pipeline_runs(pipeline_name);
CREATE INDEX IF NOT EXISTS idx_pipeline_runs_date ON audit.pipeline_runs(run_date);
