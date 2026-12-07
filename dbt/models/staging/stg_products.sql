{{ config(materialized='view') }}

with source as (

    select * from {{ source('erp_master', 'products') }}

),

latest as (

    select
        *,
        row_number() over (partition by product_id order by updated_at desc) as row_number_latest
    from source

)

select
    cast(product_id as string)          as product_id,
    cast(sku as string)                 as sku,
    cast(product_name as string)        as product_name,
    cast(description as string)         as description,
    cast(category as string)            as category,
    cast(subcategory as string)         as subcategory,
    cast(brand as string)               as brand,
    cast(unit_price as decimal(12,2))   as unit_price,
    cast(unit_cost as decimal(12,2))    as unit_cost,
    cast(currency_code as string)       as currency_code,
    cast(unit_of_measure as string)     as unit_of_measure,
    cast(is_active as boolean)          as is_active,
    cast(created_at as timestamp)       as created_at,
    cast(updated_at as timestamp)       as updated_at
from latest
where row_number_latest = 1
