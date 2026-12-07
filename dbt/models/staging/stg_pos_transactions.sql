{{ config(materialized='view') }}

with source as (

    select * from {{ source('pos', 'pos_transactions') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by transaction_id
            order by transaction_datetime desc
        ) as row_number_latest
    from source

)

select
    cast(transaction_id as string)              as transaction_id,
    cast(store_id as string)                    as store_id,
    cast(customer_id as string)                 as customer_id,
    cast(transaction_datetime as timestamp)     as transaction_datetime,
    lower(cast(transaction_status as string))   as transaction_status,
    cast(payment_method as string)              as payment_method
from deduplicated
where row_number_latest = 1
