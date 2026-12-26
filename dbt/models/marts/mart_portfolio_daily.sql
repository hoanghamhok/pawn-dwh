-- Loan book per day, branch and product: what the risk and branch reports read.
select
    l.snapshot_date,
    l.branch_id,
    b.branch_name,
    b.province,
    b.region,
    l.product_code,
    p.product_name,
    count(*) as open_contracts,
    sum(l.outstanding_principal) as outstanding_principal,
    sum(l.overdue_amount) as overdue_amount,
    -- portfolio at risk: the whole balance of loans that are more than 30 days late
    coalesce(sum(l.outstanding_principal) filter (where l.days_past_due > 30), 0) as par30_principal,
    coalesce(sum(l.outstanding_principal) filter (where l.debt_group >= 3), 0) as bad_debt_principal,
    sum(l.collateral_value) as collateral_value
from {{ ref('fct_loan_daily') }} as l
inner join {{ ref('dim_branch') }} as b on l.branch_id = b.branch_id
inner join {{ ref('dim_product') }} as p on l.product_code = p.product_code
group by 1, 2, 3, 4, 5, 6, 7
