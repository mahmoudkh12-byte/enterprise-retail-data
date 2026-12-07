{{ config(materialized='view') }}

with source as (

    select * from {{ source('online', 'online_order_items') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by order_item_id
            order by order_id
        ) as row_number_latest
    from source

)

select
    cast(order_item_id as string)           as order_item_id,
    cast(order_id as string)                as order_id,
    cast(product_id as string)              as product_id,
    cast(quantity as decimal(12,3))         as quantity,
    cast(unit_price as decimal(12,2))       as unit_price,
    cast(discount_amount as decimal(12,2))  as discount_amount,
    cast(line_total as decimal(12,2))       as line_total,
    cast(currency_code as string)           as currency_code
from deduplicated
where row_number_latest = 1
