select distinct on (product_code)
    product_code,
    product_name,
    asset_type,
    monthly_interest_rate,
    monthly_fee_rate,
    max_ltv
from {{ source('raw', 'products') }}
order by product_code, updated_at desc
