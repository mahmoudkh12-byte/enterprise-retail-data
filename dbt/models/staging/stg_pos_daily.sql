with source as (
    select * from {{ source('retail_raw', 'raw_pos_daily') }}
),

renamed as (
    select
        transaction_id,
        store_id,
        product_id,
        quantity,
        total_amount,
        cast(sale_date as date) as sale_date
    from source
)

select * from renamed
