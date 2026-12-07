{{ config(materialized='view') }}

with source as (

    select * from {{ source('gold', 'fact_inventory_snapshot') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by snapshot_date, product_id, store_id
            order by snapshot_date desc
        ) as row_number_latest
    from source

)

select
    cast(snapshot_date as date)                 as snapshot_date,
    cast(product_id as string)                  as product_id,
    cast(store_id as string)                    as store_id,
    cast(quantity_on_hand as decimal(18,3))     as quantity_on_hand,
    cast(quantity_reserved as decimal(18,3))    as quantity_reserved,
    cast(reorder_level as decimal(18,3))        as reorder_level,
    cast(unit_cost as decimal(12,2))            as unit_cost
from deduplicated
where row_number_latest = 1
