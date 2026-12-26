-- Transaction fact. Grain: one row per payment, split into the fee, interest and principal it covers.
-- Payments and instalments share the money axis of int_installment_ranges, so the split is the overlap of two ranges.
-- Within an instalment the fee is paid first, then the interest, then the principal.
{{ config(indexes=[{'columns': ['payment_id'], 'unique': True}, {'columns': ['paid_date']}]) }}

with payments as (

    select
        *,
        sum(amount) over contract - amount as paid_from,
        sum(amount) over contract as paid_to
    from {{ ref('stg_payments') }}
    window contract as (partition by contract_id order by paid_at, payment_id)

),

split as (

    select
        p.payment_id,
        sum({{ overlap('p.paid_from', 'p.paid_to', 'i.due_from', 'i.due_from + i.fee_due') }}) as fee_paid,
        sum({{ overlap('p.paid_from', 'p.paid_to', 'i.due_from + i.fee_due', 'i.due_to - i.principal_due') }})
            as interest_paid,
        sum({{ overlap('p.paid_from', 'p.paid_to', 'i.due_to - i.principal_due', 'i.due_to') }}) as principal_paid
    from payments as p
    inner join {{ ref('int_installment_ranges') }} as i
        on p.contract_id = i.contract_id
        and p.paid_from < i.due_to
        and p.paid_to > i.due_from
    group by p.payment_id

)

select
    p.payment_id,
    p.contract_id,
    c.branch_id,
    c.product_code,
    p.paid_date,
    p.paid_at,
    p.method,
    p.amount,
    coalesce(s.fee_paid, 0) as fee_paid,
    coalesce(s.interest_paid, 0) as interest_paid,
    coalesce(s.principal_paid, 0) as principal_paid
from payments as p
inner join {{ ref('stg_contracts') }} as c on p.contract_id = c.contract_id
left join split as s on p.payment_id = s.payment_id
