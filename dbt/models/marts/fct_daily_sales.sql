with sales as (
    select * from {{ ref('int_sales_unified') }}
),

products as (
    select * from {{ ref('int_product_inventory') }}
),

final as (
    select
        s.sale_date,
        s.channel,
        s.product_id,
        p.product_name,
        p.category,
        p.brand,
        sum(s.quantity) as total_quantity,
        sum(s.total_amount) as total_revenue,
        sum(s.quantity * p.cost) as total_cost,
        sum(s.total_amount) - sum(s.quantity * p.cost) as total_profit
    from sales s
    left join products p
        on s.product_id = p.product_id
    group by
        s.sale_date,
        s.channel,
        s.product_id,
        p.product_name,
        p.category,
        p.brand
)

select * from final
