with source as (
    select * from {{ source('retail_raw', 'raw_online_orders') }}
),

renamed as (
    select
        order_id,
        customer_id,
        product_id,
        quantity,
        total_amount,
        order_status,
        cast(order_date as date) as order_date
    from source
)

select * from renamed
