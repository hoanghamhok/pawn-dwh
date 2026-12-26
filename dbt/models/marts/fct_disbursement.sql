-- Transaction fact. Grain: one row per loan contract, on the day the money was paid out.
{{ config(indexes=[{'columns': ['contract_id'], 'unique': True}, {'columns': ['disbursed_date']}]) }}

select
    c.contract_id,
    c.contract_no,
    d.customer_key,
    d.person_key,
    c.branch_id,
    c.product_code,
    c.asset_model_code,
    c.disbursed_date,
    c.disbursed_at,
    c.maturity_date,
    c.term_months,
    c.channel,
    c.application_id,
    c.principal,
    c.appraised_value,
    round(c.principal / c.appraised_value, 4) as ltv_at_disbursement,
    row_number() over (partition by d.person_key order by c.disbursed_at, c.contract_id) as loan_no_of_person,
    c.status,
    c.closed_date,
    c.written_off_amount
from {{ ref('stg_contracts') }} as c
-- the customer as they were at that moment, not as they are now
left join {{ ref('dim_customer') }} as d
    on c.customer_id = d.customer_id
    and c.disbursed_at >= d.valid_from
    and c.disbursed_at < d.valid_to
