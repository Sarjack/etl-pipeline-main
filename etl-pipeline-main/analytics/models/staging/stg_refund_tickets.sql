select
    ticket_id,
    user_name,
    transaction_id,
    transaction_amount as claimed_amount,
    ticket_raise_time as raised_at
from {{ source('raw', 'refund_tickets') }}
