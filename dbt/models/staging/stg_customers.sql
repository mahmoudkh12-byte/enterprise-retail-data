{{ config(materialized='view') }}

with source as (

    select * from {{ source('erp_master', 'customers') }}

),

latest as (

    select
        *,
        row_number() over (partition by customer_id order by updated_at desc) as row_number_latest
    from source

)

select
    cast(customer_id as string)         as customer_id,
    cast(customer_code as string)       as customer_code,
    cast(first_name as string)          as first_name,
    cast(last_name as string)           as last_name,
    cast(email as string)               as email,
    cast(phone as string)               as phone,
    cast(gender as string)              as gender,
    cast(date_of_birth as date)         as date_of_birth,
    cast(country as string)             as country,
    cast(city as string)                as city,
    cast(address as string)             as address,
    cast(registration_date as date)     as registration_date,
    cast(is_active as boolean)          as is_active,
    cast(created_at as timestamp)       as created_at,
    cast(updated_at as timestamp)       as updated_at
from latest
where row_number_latest = 1
