select
    anomaly_type,
    warehouse_id,
    date_trunc('day', detected_at) as detected_day,
    count(*) as anomaly_count
from {{ source('inventory', 'inventory_anomalies') }}
group by anomaly_type, warehouse_id, detected_day
