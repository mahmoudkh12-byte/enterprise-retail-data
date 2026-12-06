with source as (
    select * from {{ source('retail_raw', 'raw_erp_inventory') }}
),

renamed as (
    select
        product_id,
        warehouse_id,
        stock_quantity,
        reorder_level,
        cast(last_updated as date) as inventory_date
    from source
)

select * from renamed
