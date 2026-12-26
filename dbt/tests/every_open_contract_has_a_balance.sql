-- The snapshot of the business date contains exactly the contracts that are open on that day.
with expected as (

    select contract_id
    from {{ ref('fct_disbursement') }}
    where
        disbursed_date <= {{ business_date() }}
        and coalesce(closed_date, 'infinity'::date) > {{ business_date() }}

),

actual as (

    select contract_id
    from {{ ref('fct_loan_daily') }}
    where snapshot_date = {{ business_date() }}

)

select contract_id, e.contract_id is null as is_unexpected
from expected as e
full join actual as a using (contract_id)
where e.contract_id is null or a.contract_id is null
