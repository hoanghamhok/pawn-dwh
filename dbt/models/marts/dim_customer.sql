-- Slowly changing dimension, type 2: one row per customer and period in which their details stayed the same.
-- It is rebuilt from the versions in raw, so it can be recreated at any time and does not depend on when dbt ran.
{{ config(indexes=[{'columns': ['customer_id', 'valid_from']}]) }}

with changes as (

    select
        *,
        -- skip versions where nothing we report on has changed, for example a new phone number
        lag((province, occupation, monthly_income, has_valid_phone)) over customer
        is distinct from (province, occupation, monthly_income, has_valid_phone) as is_change,
        row_number() over customer as version_no
    from {{ ref('stg_customer_versions') }}
    window customer as (partition by customer_id order by version_at)

),

periods as (

    select
        *,
        -- the first version we know also covers the time before the warehouse existed
        case when version_no = 1 then registered_at else version_at end as valid_from
    from changes
    where version_no = 1 or is_change

)

select
    md5(customer_id || '|' || valid_from) as customer_key,
    customer_id,
    person_key,
    gender,
    date_of_birth,
    province,
    region,
    occupation,
    monthly_income,
    case
        when monthly_income is null then 'Chưa khai báo'
        when monthly_income < 7000000 then 'Dưới 7 triệu'
        when monthly_income < 12000000 then '7-12 triệu'
        when monthly_income < 20000000 then '12-20 triệu'
        else 'Từ 20 triệu'
    end as income_band,
    has_valid_phone,
    registered_at,
    valid_from,
    lead(valid_from, 1, 'infinity') over customer as valid_to,
    lead(valid_from) over customer is null as is_current
from periods
window customer as (partition by customer_id order by valid_from)
