with source as (
    select * from {{ source('retail_raw', 'raw_products') }}
),

renamed as (
    select
        product_id,
        product_name,
        category,
        brand,
        unit_price,
        cost,
        cast(created_at as date) as created_date
    from source
)

select * from renamed
