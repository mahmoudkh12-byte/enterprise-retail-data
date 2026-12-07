{{ config(materialized='view') }}

with source as (

    select * from {{ source('online', 'online_orders') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by order_id
            order by order_datetime desc
        ) as row_number_latest
    from source

)

select
    cast(order_id as string)            as order_id,
    cast(customer_id as string)         as customer_id,
    cast(order_datetime as timestamp)   as order_datetime,
    lower(cast(order_status as string)) as order_status,
    cast(sales_channel as string)       as sales_channel,
    cast(payment_method as string)      as payment_method
from deduplicated
where row_number_latest = 1
