select
    transaction_id,
    branch_id,
    business_date,
    transaction_status, 
    total_amount,
    cast(business_date as date) as business_date_cast
from {{ source('pos', 'pos_daily') }}
where transaction_status = 'completed'
