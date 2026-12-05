-- Guards against look-ahead leakage in ml_refund_features:
-- - a customer's first ticket cannot have earlier tickets
-- - the refunded purchase happened before the ticket, so it is always counted
-- - prior counts never exceed the customer's lifetime totals
with firsts as (
    select user_id, min(raised_at) as first_ticket_at
    from {{ ref('ml_refund_features') }}
    where transaction_found
    group by user_id
)

select f.ticket_id, f.prior_refund_tickets, f.prior_purchases
from {{ ref('ml_refund_features') }} as f
join firsts using (user_id)
join {{ ref('dim_customers') }} as c using (user_id)
where f.transaction_found
  and (
       (f.raised_at = firsts.first_ticket_at and f.prior_refund_tickets > 0)
    or f.prior_purchases < 1
    or f.prior_purchases > c.purchases
    or f.prior_refund_tickets >= c.refund_tickets
  )
