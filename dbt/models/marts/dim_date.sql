select distinct
    sale_date as date_key,
    extract(year from sale_date) as year,
    extract(month from sale_date) as month,
    extract(day from sale_date) as day
from {{ ref('int_unified_sales') }}
