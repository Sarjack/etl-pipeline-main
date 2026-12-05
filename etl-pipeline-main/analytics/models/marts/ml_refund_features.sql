{#
    One row per refund ticket: the training / scoring table for a refund risk model.

    Point in time: every "prior_*" column only counts events that happened
    before the ticket was raised, so the model never sees information it would
    not have had when the decision was made (no look-ahead leakage).
#}
with tickets as (
    select * from {{ ref('int_refund_tickets_enriched') }}
),

prior_purchases as (
    select
        k.ticket_id,
        count(t.transaction_id) as prior_purchases,
        coalesce(sum(t.price), 0) as prior_spend
    from tickets as k
    left join {{ ref('int_transactions_enriched') }} as t
        on t.user_id = k.user_id
        and t.purchased_at < k.raised_at
    group by k.ticket_id
),

prior_tickets as (
    select
        k.ticket_id,
        count(p.ticket_id) as prior_refund_tickets,
        count(p.ticket_id) filter (where p.claim_excess > 0) as prior_inflated_claims,
        count(p.ticket_id) filter (where p.ticket_seq_for_transaction > 1) as prior_repeat_tickets,
        median(p.hours_since_purchase) as prior_median_hours_to_refund
    from tickets as k
    left join tickets as p
        on p.user_id = k.user_id
        and p.raised_at < k.raised_at
    group by k.ticket_id
)

select
    k.ticket_id,
    k.transaction_id,
    k.raised_at,
    k.transaction_found,
    k.user_id,

    -- Ticket and purchase
    k.claimed_amount,
    k.price,
    round(k.claimed_amount / nullif(k.price, 0), 4) as claim_ratio,
    round(k.hours_since_purchase, 3) as hours_since_purchase,
    k.ticket_seq_for_transaction > 1 as is_repeat_ticket,
    k.category,
    k.brand,
    k.is_discounted,
    hour(k.raised_at) as raised_hour,
    isodow(k.raised_at) >= 6 as raised_on_weekend,

    -- Customer, as known when the ticket was raised
    k.channel,
    k.is_prime,
    date_diff('day', k.signed_up_at, k.raised_at) as customer_tenure_days,
    case when k.transaction_found then pp.prior_purchases end as prior_purchases,
    case when k.transaction_found then pp.prior_spend end as prior_spend,
    case when k.transaction_found then pt.prior_refund_tickets end as prior_refund_tickets,
    case when k.transaction_found
        then round(pt.prior_refund_tickets / nullif(pp.prior_purchases, 0), 4)
    end as prior_refund_rate,
    case when k.transaction_found then pt.prior_inflated_claims end as prior_inflated_claims,
    case when k.transaction_found then pt.prior_repeat_tickets end as prior_repeat_tickets,
    round(pt.prior_median_hours_to_refund, 3) as prior_median_hours_to_refund,

    -- What the rule-based refund pipeline decided (not a model feature)
    k.decision,
    k.reject_reason
from tickets as k
left join prior_purchases as pp using (ticket_id)
left join prior_tickets as pt using (ticket_id)
