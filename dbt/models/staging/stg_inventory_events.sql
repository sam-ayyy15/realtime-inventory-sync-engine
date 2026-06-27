select
    event_id,
    idempotency_key,
    warehouse_id,
    product_id,
    delta_quantity,
    event_type,
    event_timestamp,
    ingested_at
from {{ source('inventory', 'inventory_events') }}
