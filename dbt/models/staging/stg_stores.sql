{{ config(materialized='view') }}

with source as (

    select * from {{ source('erp_master', 'stores') }}

),

latest as (

    select
        *,
        row_number() over (partition by store_id order by updated_at desc) as row_number_latest
    from source

)

select
    cast(store_id as string)        as store_id,
    cast(store_code as string)      as store_code,
    cast(store_name as string)      as store_name,
    cast(store_type as string)      as store_type,
    cast(country as string)         as country,
    cast(city as string)            as city,
    cast(address as string)         as address,
    cast(postal_code as string)     as postal_code,
    cast(phone as string)           as phone,
    cast(email as string)           as email,
    cast(opening_date as date)      as opening_date,
    cast(is_active as boolean)      as is_active,
    cast(created_at as timestamp)   as created_at,
    cast(updated_at as timestamp)   as updated_at
from latest
where row_number_latest = 1
