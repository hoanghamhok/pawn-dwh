-- Every version of every customer, cleaned. Names, phone numbers and ID numbers stop here: later layers only see
-- a hash that tells whether two customer records are the same person.
with cleaned as (

    select
        *,
        -- "  NGUYỄN  VĂN AN " and "Nguyễn Văn An" are the same name
        regexp_replace(initcap(trim(full_name) collate pg_c_utf8), '\s+', ' ', 'g') as clean_name,
        -- +84 912..., 84 912... and 0912.345.678 all become 0912345678
        regexp_replace(regexp_replace(phone, '\D', '', 'g'), '^84(?=\d{9})', '0') as clean_phone
    from {{ source('raw', 'customers') }}

)

select
    c.customer_id,
    {{ hash_pii("coalesce(c.national_id, c.clean_name || '|' || c.date_of_birth, c.customer_id::text)") }}
        as person_key,
    c.gender,
    -- borrowers must be adults, so a younger age is a typing error
    case when c.date_of_birth <= c.created_at::date - interval '18 years' then c.date_of_birth end as date_of_birth,
    coalesce(p.province, c.province) as province,
    p.region,
    c.occupation,
    c.monthly_income,
    coalesce(c.clean_phone ~ '^0[35789]\d{8}$', false) as has_valid_phone,
    c.created_at as registered_at,
    c.updated_at as version_at
from cleaned as c
left join {{ ref('province_spellings') }} as p on c.province = p.spelling
