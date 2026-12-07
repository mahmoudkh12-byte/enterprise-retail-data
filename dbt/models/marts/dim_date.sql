-- Calendar dimension over the Phase 1 observation window.
-- Built from the dates seed so the same SQL runs unchanged on the Spark target
-- and on the local DuckDB target: no adapter-specific date function is used.

select
    cast(date_day as date)  as date_id,
    year(date_day)          as year_number,
    quarter(date_day)       as quarter_number,
    month(date_day)         as month_number,
    month_name,
    day(date_day)           as day_of_month,
    week_of_year,
    day_name,
    is_weekend
from {{ ref('dates') }}
