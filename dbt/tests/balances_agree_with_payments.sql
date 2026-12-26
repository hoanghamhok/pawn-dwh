-- fct_loan_daily and fct_payment calculate principal in different ways, and must still agree:
-- what is outstanding is what was lent minus the principal paid back.
with paid as (

    select
        contract_id,
        sum(principal_paid) as principal_paid
    from {{ ref('fct_payment') }}
    where paid_date <= {{ business_date() }}
    group by contract_id

)

select
    l.contract_id,
    l.outstanding_principal,
    c.principal - coalesce(p.principal_paid, 0) as expected
from {{ ref('fct_loan_daily') }} as l
inner join {{ ref('fct_disbursement') }} as c on l.contract_id = c.contract_id
left join paid as p on l.contract_id = p.contract_id
where
    l.snapshot_date = {{ business_date() }}
    and l.outstanding_principal <> c.principal - coalesce(p.principal_paid, 0)
