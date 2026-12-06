select
    i.product_id,
    p.product_name,
    i.warehouse_id,
    i.stock_quantity,
    case
        when i.stock_quantity = 0 then 'out_of_stock'
        when i.stock_quantity < 10 then 'low_stock'
        else 'healthy'
    end as stock_status
from {{ ref('stg_inventory') }} i
left join {{ ref('stg_products') }} p
    on i.product_id = p.product_id
