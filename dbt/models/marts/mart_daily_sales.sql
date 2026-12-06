select
    sale_date,
    channel,
    branch_id,
    count(*) as total_transactions,
    sum(amount) as total_revenue
from {{ ref('int_unified_sales') }}
group by sale_date, channel, branch_id
