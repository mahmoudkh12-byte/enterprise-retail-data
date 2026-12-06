with pos as (
    select
        sale_date as date,
        store_id,
        sku,
        units_sold,
        revenue
    from {{ ref('stg_pos_daily') }}
),
online as (
    select
        cast(order_date as date) as date,
        NULL as store_id,
        sku,
        quantity as units_sold,
        amount as revenue
    from {{ ref('stg_online_orders') }}
),
combined as (
    select * from pos
    union all
    select * from online
)
select
    date,
    sku,
    sum(units_sold) as total_units,
    sum(revenue) as total_revenue
from combined
group by date, sku
