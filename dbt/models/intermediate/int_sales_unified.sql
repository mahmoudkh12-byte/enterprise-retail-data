with pos as (
    select
        sale_date as sale_date,
        product_id,
        quantity,
        total_amount,
        'pos' as channel
    from {{ ref('stg_pos_daily') }}
),

online as (
    select
        order_date as sale_date,
        product_id,
        quantity,
        total_amount,
        'online' as channel
    from {{ ref('stg_online_orders') }}
    where order_status = 'completed'
)

select * from pos
union all
select * from online
