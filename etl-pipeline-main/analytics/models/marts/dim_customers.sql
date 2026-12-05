with purchases as (
    select
        user_id,
        count(*) as purchases,
        sum(price) as total_spent,
        min(purchased_at) as first_purchase_at,
        max(purchased_at) as last_purchase_at
    from {{ ref('int_transactions_enriched') }}
    group by user_id
),

tickets as (
    select
        user_id,
        count(*) as refund_tickets,
        count(distinct transaction_id) as purchases_with_refund_request,
        count(*) filter (where decision = 'accepted') as refunds_accepted,
        coalesce(sum(price) filter (where decision = 'accepted'), 0) as amount_refunded,
        count(*) filter (where claim_excess > 0) as inflated_claims,
        count(*) filter (where ticket_seq_for_transaction > 1) as repeat_tickets,
        round(median(hours_since_purchase), 2) as median_hours_to_refund
    from {{ ref('int_refund_tickets_enriched') }}
    where transaction_found
    group by user_id
)

select
    u.user_id,
    u.user_name,
    u.channel,
    u.is_prime,
    u.signed_up_at,
    coalesce(p.purchases, 0) as purchases,
    coalesce(p.total_spent, 0) as total_spent,
    p.first_purchase_at,
    p.last_purchase_at,
    coalesce(t.refund_tickets, 0) as refund_tickets,
    coalesce(t.refunds_accepted, 0) as refunds_accepted,
    coalesce(t.amount_refunded, 0) as amount_refunded,
    round(coalesce(t.purchases_with_refund_request, 0) / nullif(p.purchases, 0), 4) as refund_rate,
    coalesce(t.inflated_claims, 0) as inflated_claims,
    coalesce(t.repeat_tickets, 0) as repeat_tickets,
    t.median_hours_to_refund
from {{ ref('stg_users') }} as u
left join purchases as p using (user_id)
left join tickets as t using (user_id)
