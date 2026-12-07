-- 20 physical stores with region from the approved city reference,
-- plus the single Unknown / Online member used by online sales.
select
    s.store_id,
    s.store_code,
    s.store_name,
    s.store_type,
    s.country,
    s.city,
    c.region,
    s.opening_date,
    s.is_active
from {{ ref('stg_stores') }} s
left join {{ ref('city_coordinates') }} c
    on s.country = c.country
   and s.city = c.city

union all

select
    '{{ var("online_store_id") }}'  as store_id,
    'ONLINE'                        as store_code,
    'Unknown / Online'              as store_name,
    'Online'                        as store_type,
    cast(null as string)            as country,
    cast(null as string)            as city,
    cast(null as string)            as region,
    cast(null as date)              as opening_date,
    true                            as is_active
