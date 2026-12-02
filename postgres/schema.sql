-- Hot storage for recent events, current stock and anomalies.

CREATE TABLE IF NOT EXISTS inventory_events (
    event_id UUID PRIMARY KEY,
    idempotency_key TEXT NOT NULL,
    warehouse_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    delta_quantity INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (idempotency_key)
);

-- Event log, queried by warehouse and time.
CREATE INDEX IF NOT EXISTS idx_inventory_events_warehouse_time
    ON inventory_events (warehouse_id, event_timestamp DESC);

CREATE TABLE IF NOT EXISTS inventory_current (
    warehouse_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    quantity_on_hand INTEGER NOT NULL DEFAULT 0,
    last_updated TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (warehouse_id, product_id)
);

-- Supports per-product availability lookups.
CREATE INDEX IF NOT EXISTS idx_inventory_current_product
    ON inventory_current (product_id);

-- 5-minute window totals per warehouse/product, written by Spark.
CREATE TABLE IF NOT EXISTS inventory_window_aggregates (
    warehouse_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    net_delta INTEGER NOT NULL,
    event_count INTEGER NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (warehouse_id, product_id, window_start)
);

-- Volume spikes and unfulfilled orders detected by Spark.
CREATE TABLE IF NOT EXISTS inventory_anomalies (
    anomaly_id UUID PRIMARY KEY,
    -- Makes inserts idempotent when Spark re-runs a batch.
    dedup_key TEXT NOT NULL UNIQUE,
    anomaly_type TEXT NOT NULL,
    warehouse_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    window_start TIMESTAMPTZ,
    details JSONB NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_inventory_anomalies_detected
    ON inventory_anomalies (detected_at DESC);

-- Average daily demand per warehouse/product from historical data, used
-- for reorder calculations instead of a few hours of live sales.
CREATE TABLE IF NOT EXISTS demand_baseline (
    warehouse_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    avg_daily_demand NUMERIC(12, 3) NOT NULL,
    lookback_days INTEGER NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (warehouse_id, product_id)
);
