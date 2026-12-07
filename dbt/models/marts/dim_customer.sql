-- customer_name = first_name + space + last_name (contract). Names are masked upstream in Silver.
-- Phone and email are intentionally not exposed in Gold.
select
    customer_id,
    customer_code,
    concat(first_name, ' ', last_name)  as customer_name,
    gender,
    date_of_birth,
    country,
    city,
    registration_date,
    is_active
from {{ ref('stg_customers') }}

union all

select
    '{{ var("unknown_customer_id") }}'  as customer_id,
    'UNKNOWN'                           as customer_code,
    'Unknown'                           as customer_name,
    cast(null as string)                as gender,
    cast(null as date)                  as date_of_birth,
    cast(null as string)                as country,
    cast(null as string)                as city,
    cast(null as date)                  as registration_date,
    true                                as is_active
