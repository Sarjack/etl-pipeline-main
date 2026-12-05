select
    k.ticket_id,
    k.user_name,
    k.transaction_id,
    k.claimed_amount,
    k.raised_at,
    t.transaction_id is not null as transaction_found,
    t.user_id,
    t.purchased_at,
    t.price,
    t.category,
    t.brand,
    t.is_discounted,
    t.channel,
    t.is_prime,
    t.signed_up_at,
    date_diff('second', t.purchased_at, k.raised_at) / 3600.0 as hours_since_purchase,
    k.claimed_amount - t.price as claim_excess,
    -- 1 for the first ticket on a transaction, 2+ for repeat tickets
    row_number() over (
        partition by k.transaction_id
        order by k.raised_at, k.ticket_id
    ) as ticket_seq_for_transaction,
    coalesce(d.decision, 'pending') as decision,
    d.reject_reason
from {{ ref('stg_refund_tickets') }} as k
left join {{ ref('int_transactions_enriched') }} as t using (transaction_id)
left join {{ ref('stg_refund_decisions') }} as d using (ticket_id)
