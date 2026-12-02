-- Hot storage (Postgres, 7-day retention, indexed for point lookups).
-- A separate Airflow job tiers rows older than 7 days down to DuckDB.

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

-- Append-only event log is queried by warehouse + recency, so index that path.
CREATE INDEX IF NOT EXISTS idx_inventory_events_warehouse_time
    ON inventory_events (warehouse_id, event_timestamp DESC);

CREATE TABLE IF NOT EXISTS inventory_current (
    warehouse_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    quantity_on_hand INTEGER NOT NULL DEFAULT 0,
    last_updated TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (warehouse_id, product_id)
);

-- Serving layer reads "is product X in stock anywhere" frequently.
CREATE INDEX IF NOT EXISTS idx_inventory_current_product
    ON inventory_current (product_id);

-- Output of the Spark Streaming job's 5-minute tumbling window aggregation,
-- one row per (warehouse, product, window). Used for trend queries and as
-- the input to rule-based anomaly detection.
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

-- Rule-based anomalies surfaced by the Spark job: volume spikes within a
-- window, and orders with no matching inventory-decrement event (stream
-- join between order.placed and warehouse.inventory.delta).
CREATE TABLE IF NOT EXISTS inventory_anomalies (
    anomaly_id UUID PRIMARY KEY,
    -- Spark's foreachBatch can re-run a batch after a failure (at-least-once),
    -- so anomaly rows need their own idempotency key, distinct from anomaly_id.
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

-- Batch-computed demand baseline per warehouse/product (average units/day
-- over a trailing window of history). Reorder and stockout maths read this
-- instead of extrapolating from the last few hours of the hot tier: for a
-- wholesale catalogue, one customer buying 48 units once a month would
-- otherwise look like "48 units/day". Real-time stock position (streaming)
-- + historical demand rate (batch) is the standard split for this.
CREATE TABLE IF NOT EXISTS demand_baseline (
    warehouse_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    avg_daily_demand NUMERIC(12, 3) NOT NULL,
    lookback_days INTEGER NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (warehouse_id, product_id)
);
