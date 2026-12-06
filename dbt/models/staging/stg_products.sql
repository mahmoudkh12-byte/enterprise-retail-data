select
    sku,
    product_name,
    category,
    price
from {{ source('erp', 'products') }}
