select
    i.product_id,
    p.product_name,
    p.category,
    sum(i.quantity) as total_qty_sold,
    sum(i.line_amount) as total_revenue
from {{ ref('stg_ecommerce_order_items') }} i
left join {{ ref('stg_products') }} p
    on i.product_id = p.product_id
group by i.product_id, p.product_name, p.category
