select
    i.sku,
    p.product_name,
    p.category,
    i.store_id,
    i.stock_on_hand,
    i.reorder_point,
    case
        when i.stock_on_hand <= i.reorder_point then 'NEEDS_REORDER'
        else 'OK'
    end as inventory_status
from {{ ref('stg_erp_inventory') }} i
left join {{ ref('stg_products') }} p
    on i.sku = p.sku
