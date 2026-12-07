select
    product_id,
    sku,
    product_name,
    description,
    category,
    subcategory,
    brand,
    unit_price,
    unit_cost,
    currency_code,
    unit_of_measure,
    is_active
from {{ ref('stg_products') }}
