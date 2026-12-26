select distinct on (branch_id)
    branch_id,
    branch_code,
    branch_name,
    province,
    region,
    opened_date
from {{ source('raw', 'branches') }}
order by branch_id, updated_at desc
