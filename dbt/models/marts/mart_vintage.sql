-- Loan quality by month of disbursement. Following each cohort as it ages shows whether newer loans are better or
-- worse than older ones, which the total bad debt ratio hides while the book is growing.
with cohorts as (

    select
        date_trunc('month', disbursed_date)::date as cohort_month,
        product_code,
        count(*) as contracts,
        sum(principal) as disbursed
    from {{ ref('fct_disbursement') }}
    group by 1, 2

),

month_ends as (

    select date_day as snapshot_date
    from {{ ref('dim_date') }}
    where is_month_end and date_day <= {{ business_date() }}

),

late as (

    select
        date_trunc('month', c.disbursed_date)::date as cohort_month,
        l.product_code,
        l.snapshot_date,
        sum(l.outstanding_principal) as late_principal
    from {{ ref('fct_loan_daily') }} as l
    inner join month_ends using (snapshot_date)
    inner join {{ ref('fct_disbursement') }} as c on l.contract_id = c.contract_id
    where l.days_past_due > 30
    group by 1, 2, 3

),

lost as (

    -- losses stay in the numerator after the contract has left the book
    select
        date_trunc('month', c.disbursed_date)::date as cohort_month,
        c.product_code,
        m.snapshot_date,
        sum(c.written_off_amount) as written_off
    from {{ ref('fct_disbursement') }} as c
    inner join month_ends as m on c.closed_date <= m.snapshot_date
    where c.written_off_amount > 0
    group by 1, 2, 3

)

select
    c.cohort_month,
    c.product_code,
    m.snapshot_date,
    (extract(year from age(m.snapshot_date + 1, c.cohort_month)) * 12
        + extract(month from age(m.snapshot_date + 1, c.cohort_month)))::int - 1 as months_on_book,
    c.contracts,
    c.disbursed,
    coalesce(late.late_principal, 0) as late_principal,
    coalesce(lost.written_off, 0) as written_off,
    round((coalesce(late.late_principal, 0) + coalesce(lost.written_off, 0)) / c.disbursed, 4) as bad_rate
from cohorts as c
inner join month_ends as m on m.snapshot_date >= c.cohort_month
left join late using (cohort_month, product_code, snapshot_date)
left join lost using (cohort_month, product_code, snapshot_date)
