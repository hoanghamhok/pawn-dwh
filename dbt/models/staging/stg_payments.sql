-- Payments that count. A voided payment has been replaced by a new one in the source system.
with latest as (

    select distinct on (payment_id) *
    from {{ source('raw', 'payments') }}
    order by payment_id, updated_at desc

)

select
    payment_id,
    contract_id,
    paid_at,
    {{ local_date('paid_at') }} as paid_date,
    amount,
    method
from latest
where status = 'POSTED'
