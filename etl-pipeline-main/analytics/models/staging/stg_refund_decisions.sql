select
    ticket_id,
    'accepted' as decision,
    cast(null as varchar) as reject_reason
from {{ source('raw', 'valid_refunds') }}

union all

select
    ticket_id,
    'rejected' as decision,
    refund_reject_reason as reject_reason
from {{ source('raw', 'rejected_refunds') }}
