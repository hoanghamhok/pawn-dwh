-- Lay the instalments of a contract end to end on a money axis: instalment n covers [due_from, due_to).
-- The total paid so far is a point on that axis, so a single range join finds the first instalment that is not
-- fully paid. No loop over instalments is needed to know what is outstanding or how late a borrower is.
{{ config(indexes=[{'columns': ['contract_id', 'due_from']}]) }}

select
    contract_id,
    installment_no,
    due_date,
    lead(due_date, 1, 'infinity'::date) over contract as next_due_date,
    principal_due,
    interest_due,
    fee_due,
    sum(total_due) over contract - total_due as due_from,
    sum(total_due) over contract as due_to,
    sum(principal_due) over contract - principal_due as principal_before
from {{ ref('stg_installments') }}
window contract as (partition by contract_id order by installment_no)
