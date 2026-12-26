-- The running total paid on each contract, with the dates between which it applied: [valid_from, valid_to).
{{ config(indexes=[{'columns': ['contract_id', 'valid_from']}]) }}

with per_day as (

    select
        contract_id,
        paid_date,
        sum(amount) as amount
    from {{ ref('stg_payments') }}
    group by contract_id, paid_date

)

select
    contract_id,
    paid_date as valid_from,
    lead(paid_date, 1, 'infinity'::date) over contract as valid_to,
    sum(amount) over contract as total_paid
from per_day
window contract as (partition by contract_id order by paid_date)
