-- Example analytics queries against the warm tier (inventory_events_warm,
-- 7-30 day old events tiered down from Postgres by airflow/dags/cleanup_dag.py).
-- Run with: duckdb duckdb/inventory_warm.duckdb < duckdb/analytics_queries.sql

-- Daily net inventory movement per warehouse.
SELECT
    warehouse_id,
    date_trunc('day', event_timestamp) AS event_day,
    SUM(delta_quantity) AS net_delta,
    COUNT(*) AS event_count
FROM inventory_events_warm
GROUP BY warehouse_id, event_day
ORDER BY event_day DESC, warehouse_id;

-- Products with the most movement (restocks + sales combined) in the warm window.
SELECT
    product_id,
    SUM(ABS(delta_quantity)) AS total_movement,
    SUM(CASE WHEN event_type = 'sale' THEN -delta_quantity ELSE 0 END) AS total_sold
FROM inventory_events_warm
GROUP BY product_id
ORDER BY total_movement DESC
LIMIT 20;

-- Event type mix per warehouse, for spotting warehouses with unusual
-- adjustment/return rates relative to restocks and sales.
SELECT
    warehouse_id,
    event_type,
    COUNT(*) AS event_count
FROM inventory_events_warm
GROUP BY warehouse_id, event_type
ORDER BY warehouse_id, event_count DESC;
