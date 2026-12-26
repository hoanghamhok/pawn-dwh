select
    session_id,
    session_date,
    device_id,
    platform,
    started_at,
    ended_at,
    event_count,
    duration_seconds,
    furthest_step,
    application_id,
    product_code
from {{ source('raw', 'app_sessions') }}
