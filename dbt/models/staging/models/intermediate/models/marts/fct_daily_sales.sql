select
    s.date,
    s.sku,
    p.product_name,
    p.category,
    s.total_units,
    s.total_revenue
from {{ ref('int_daily_sales') }} s
left join {{ ref('stg_products') }} p
    on s.sku = p.sku
