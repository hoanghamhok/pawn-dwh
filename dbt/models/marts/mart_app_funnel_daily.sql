-- How far app visits get, per day and platform. Each column counts the visits that reached at least that step.
select
    session_date,
    platform,
    count(*) as visits,
    count(*) filter (where furthest_step >= 2) as viewed_product,
    count(*) filter (where furthest_step >= 3) as started_application,
    count(*) filter (where furthest_step >= 4) as submitted_documents,
    count(*) filter (where furthest_step >= 5) as submitted_application,
    count(*) filter (where furthest_step >= 6) as approved,
    round(avg(duration_seconds)) as average_seconds
from {{ ref('stg_app_sessions') }}
group by session_date, platform
