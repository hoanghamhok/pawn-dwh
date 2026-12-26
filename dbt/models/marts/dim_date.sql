select
    day::date as date_day,
    extract(isodow from day)::int as day_of_week,
    extract(isodow from day) >= 6 as is_weekend,
    date_trunc('month', day)::date as month_start,
    extract(quarter from day)::int as quarter,
    extract(year from day)::int as year,
    day::date = (date_trunc('month', day) + interval '1 month - 1 day')::date as is_month_end
from generate_series('2025-07-01'::timestamp, '2027-12-31'::timestamp, interval '1 day') as day
