select
    sku,
    product_name,
    category,
    unit_price as price
from {{ source('erp', 'products') }}
