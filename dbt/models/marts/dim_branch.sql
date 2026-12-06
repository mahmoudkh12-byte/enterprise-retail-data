select distinct
    branch_id
from {{ ref('int_unified_sales') }}
