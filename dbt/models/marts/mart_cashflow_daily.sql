-- Money out and money in per day, branch and product.
with movements as (

    select
        disbursed_date as date_day,
        branch_id,
        product_code,
        1 as new_contracts,
        principal as disbursed,
        0 as collected,
        0 as fee_and_interest,
        0 as liquidation_proceeds
    from {{ ref('fct_disbursement') }}

    union all

    select
        paid_date,
        branch_id,
        product_code,
        0,
        0,
        amount,
        fee_paid + interest_paid,
        case when method = 'LIQUIDATION' then amount else 0 end
    from {{ ref('fct_payment') }}

)

select
    m.date_day,
    m.branch_id,
    b.branch_name,
    b.province,
    b.region,
    m.product_code,
    p.product_name,
    sum(m.new_contracts) as new_contracts,
    sum(m.disbursed) as disbursed,
    sum(m.collected) as collected,
    sum(m.fee_and_interest) as fee_and_interest,
    sum(m.liquidation_proceeds) as liquidation_proceeds
from movements as m
inner join {{ ref('dim_branch') }} as b on m.branch_id = b.branch_id
inner join {{ ref('dim_product') }} as p on m.product_code = p.product_code
group by 1, 2, 3, 4, 5, 6, 7
