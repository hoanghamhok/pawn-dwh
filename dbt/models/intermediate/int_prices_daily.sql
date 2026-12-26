-- One price per asset model and day. Days without a usable price take the last known one, and days before the first
-- known price take that first one.
{{ config(indexes=[{'columns': ['asset_model_code', 'price_date'], 'unique': True}]) }}

with known as (

    select * from {{ ref('stg_market_prices') }}

),

days as (

    select
        m.asset_model_code,
        d.date_day as price_date
    from (select distinct asset_model_code from known) as m
    cross join {{ ref('dim_date') }} as d
    where d.date_day between (select min(price_date) from known) and {{ business_date() }}

),

numbered as (

    select
        d.asset_model_code,
        d.price_date,
        k.price,
        -- goes up by one at every known price, so a gap shares the number of the price before it
        greatest(count(k.price) over (partition by d.asset_model_code order by d.price_date), 1) as known_price_no
    from days as d
    left join known as k using (asset_model_code, price_date)

)

select
    asset_model_code,
    price_date,
    max(price) over (partition by asset_model_code, known_price_no) as price,
    price is null as is_filled
from numbered
