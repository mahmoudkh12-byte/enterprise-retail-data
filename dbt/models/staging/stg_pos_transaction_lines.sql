{{ config(materialized='view') }}

with source as (

    select * from {{ source('pos', 'pos_transaction_lines') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by transaction_line_id
            order by transaction_id
        ) as row_number_latest
    from source

)

select
    cast(transaction_line_id as string)     as transaction_line_id,
    cast(transaction_id as string)          as transaction_id,
    cast(product_id as string)              as product_id,
    cast(quantity as decimal(12,3))         as quantity,
    cast(unit_price as decimal(12,2))       as unit_price,
    cast(discount_amount as decimal(12,2))  as discount_amount,
    cast(line_total as decimal(12,2))       as line_total,
    cast(currency_code as string)           as currency_code
from deduplicated
where row_number_latest = 1
