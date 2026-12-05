select
    transaction_id,
    user_id,
    product_id,
    transaction_time as purchased_at,
    cast(transaction_time as date) as purchase_date,
    price
from {{ source('raw', 'transactions') }}
