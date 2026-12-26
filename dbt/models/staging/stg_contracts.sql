select distinct on (contract_id)
    contract_id,
    contract_no,
    customer_id,
    branch_id,
    product_code,
    asset_model_code,
    asset_quantity,
    appraised_value,
    principal,
    monthly_interest_rate,
    monthly_fee_rate,
    term_months,
    disbursed_date,
    maturity_date,
    channel,
    application_id,
    status,
    closed_date,
    written_off_amount,
    created_at as disbursed_at
from {{ source('raw', 'contracts') }}
order by contract_id, updated_at desc
