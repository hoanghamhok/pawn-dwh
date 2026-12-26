select
    event_id,
    event_type,
    event_time,
    device_id,
    platform,
    application_id,
    properties ->> 'product_code' as product_code,
    (properties ->> 'requested_amount')::numeric as requested_amount
from {{ source('raw', 'app_events') }}
