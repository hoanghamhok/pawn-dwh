-- Accumulating snapshot fact. Grain: one row per loan application made in the app, updated as it moves along.
with steps as (

    select
        application_id,
        min(platform) as platform,
        max(product_code) as product_code,
        max(requested_amount) as requested_amount,
        min(event_time) filter (where event_type = 'start_application') as started_at,
        min(event_time) filter (where event_type = 'submit_documents') as documents_at,
        min(event_time) filter (where event_type = 'submit_application') as submitted_at,
        min(event_time) filter (where event_type in ('application_approved', 'application_rejected')) as decided_at,
        bool_or(event_type = 'application_approved') as is_approved
    from {{ ref('stg_app_events') }}
    where application_id is not null
    group by application_id

)

select
    s.application_id,
    s.platform,
    s.product_code,
    s.requested_amount,
    {{ local_date('coalesce(s.started_at, s.documents_at, s.submitted_at, s.decided_at)') }} as application_date,
    s.started_at,
    s.documents_at,
    s.submitted_at,
    s.decided_at,
    c.disbursed_at,
    c.contract_id,
    case
        when c.contract_id is not null then 'DISBURSED'
        when s.is_approved then 'APPROVED'
        when s.decided_at is not null then 'REJECTED'
        when s.submitted_at is not null then 'SUBMITTED'
        else 'ABANDONED'
    end as outcome,
    round(extract(epoch from c.disbursed_at - s.submitted_at) / 3600, 1) as hours_to_disburse
from steps as s
left join {{ ref('fct_disbursement') }} as c on s.application_id = c.application_id
