{{ config(materialized='view') }}

with source as (

    select * from {{ source('api', 'fx_rates') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by rate_date, base_currency_code, target_currency_code
            order by retrieved_at desc
        ) as row_number_latest
    from source

)

select
    cast(rate_date as date)                     as rate_date,
    cast(base_currency_code as string)          as base_currency_code,
    cast(target_currency_code as string)        as target_currency_code,
    cast(exchange_rate as decimal(18,8))        as exchange_rate,
    cast(source_name as string)                 as source_name,
    cast(retrieved_at as timestamp)             as retrieved_at
from deduplicated
where row_number_latest = 1
