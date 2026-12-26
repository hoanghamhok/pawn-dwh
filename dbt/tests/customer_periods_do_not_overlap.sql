-- Two versions of a customer may never be valid at the same moment, or facts would be counted twice.
select a.customer_id
from {{ ref('dim_customer') }} as a
inner join {{ ref('dim_customer') }} as b
    on a.customer_id = b.customer_id
    and a.customer_key <> b.customer_key
    and a.valid_from < b.valid_to
    and b.valid_from < a.valid_to
