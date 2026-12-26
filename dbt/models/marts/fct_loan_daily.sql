-- Periodic snapshot fact. Grain: one row per open contract and snapshot day.
-- Every day is kept since daily_snapshots_from, and month ends before that.
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='snapshot_date',
        indexes=[
            {'columns': ['snapshot_date', 'contract_id'], 'unique': True},
            {'columns': ['contract_id']}
        ]
    )
}}

with days as (

    select date_day as snapshot_date
    from {{ ref('dim_date') }}
    where
        date_day <= {{ business_date() }}
        and (is_month_end or date_day >= '{{ var("daily_snapshots_from") }}'::date)
        {% if is_incremental() %}
            -- The last few days again, because a payment can still be reversed. When runs were missed, count back from
            -- the first missed day: what was reversed since then changes the days before it.
            and date_day > least(
                {{ business_date() }},
                (select coalesce(max(snapshot_date) + 1, '2000-01-01') from {{ this }})
            ) - {{ var('restate_days') }}
        {% endif %}

),

open_contracts as (

    select
        d.snapshot_date,
        c.*
    from days as d
    inner join {{ ref('fct_disbursement') }} as c
        on d.snapshot_date >= c.disbursed_date
        and d.snapshot_date < coalesce(c.closed_date, 'infinity'::date)

),

balances as (

    select
        o.snapshot_date,
        o.contract_id,
        o.branch_id,
        o.product_code,
        -- principal left after the fully paid instalments, minus what is already paid on the current one
        o.principal - unpaid.principal_before
        - greatest(coalesce(paid.total_paid, 0) - unpaid.due_from - unpaid.fee_due - unpaid.interest_due, 0)
            as outstanding_principal,
        greatest(coalesce(due.due_to, 0) - coalesce(paid.total_paid, 0), 0) as overdue_amount,
        greatest(o.snapshot_date - unpaid.due_date, 0) as days_past_due,
        -- today's worth of the collateral: its appraisal, moved along with the market price of that model
        round(o.appraised_value * price_now.price / price_then.price) as collateral_value
    from open_contracts as o
    left join {{ ref('int_payment_ranges') }} as paid
        on o.contract_id = paid.contract_id
        and o.snapshot_date >= paid.valid_from
        and o.snapshot_date < paid.valid_to
    -- the first instalment that is not fully paid
    left join {{ ref('int_installment_ranges') }} as unpaid
        on o.contract_id = unpaid.contract_id
        and coalesce(paid.total_paid, 0) >= unpaid.due_from
        and coalesce(paid.total_paid, 0) < unpaid.due_to
    -- the last instalment whose due date has passed
    left join {{ ref('int_installment_ranges') }} as due
        on o.contract_id = due.contract_id
        and o.snapshot_date > due.due_date
        and o.snapshot_date <= due.next_due_date
    left join {{ ref('int_prices_daily') }} as price_now
        on o.asset_model_code = price_now.asset_model_code and o.snapshot_date = price_now.price_date
    left join {{ ref('int_prices_daily') }} as price_then
        on o.asset_model_code = price_then.asset_model_code and o.disbursed_date = price_then.price_date

)

select
    snapshot_date,
    contract_id,
    branch_id,
    product_code,
    coalesce(outstanding_principal, 0) as outstanding_principal,
    overdue_amount,
    coalesce(days_past_due, 0) as days_past_due,
    {{ debt_group('coalesce(days_past_due, 0)') }} as debt_group,
    collateral_value,
    round(coalesce(outstanding_principal, 0) / nullif(collateral_value, 0), 4) as current_ltv
from balances
