select
    model_code as asset_model_code,
    price_date,
    price
from {{ source('raw', 'market_prices') }}
