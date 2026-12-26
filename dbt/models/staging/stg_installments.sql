select distinct on (contract_id, installment_no)
    contract_id,
    installment_no,
    due_date,
    principal_due,
    interest_due,
    fee_due,
    principal_due + interest_due + fee_due as total_due
from {{ source('raw', 'installments') }}
order by contract_id, installment_no, updated_at desc
