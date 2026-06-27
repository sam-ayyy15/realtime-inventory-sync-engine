select
    warehouse_id,
    date_trunc('day', event_timestamp) as event_day,
    sum(delta_quantity) as net_delta,
    count(*) as event_count,
    sum(case when event_type = 'sale' then -delta_quantity else 0 end) as total_sold
from {{ ref('stg_inventory_events') }}
group by warehouse_id, event_day
