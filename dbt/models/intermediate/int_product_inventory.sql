with products as (
    select * from {{ ref('stg_products') }}
),

inventory as (
    select * from {{ ref('stg_erp_inventory') }}
),

joined as (
    select
        p.product_id,
        p.product_name,
        p.category,
        p.brand,
        p.unit_price,
        p.cost,
        coalesce(i.stock_quantity, 0) as stock_quantity,
        i.warehouse_id,
        i.reorder_level,
        case
            when coalesce(i.stock_quantity, 0) = 0 then 'out_of_stock'
            when coalesce(i.stock_quantity, 0) <= i.reorder_level then 'low_stock'
            else 'in_stock'
        end as stock_status
    from products p
    left join inventory i
        on p.product_id = i.product_id
)

select * from joined
