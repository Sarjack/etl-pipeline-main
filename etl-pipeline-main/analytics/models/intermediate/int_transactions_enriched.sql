select
    t.transaction_id,
    t.user_id,
    t.product_id,
    t.purchased_at,
    t.purchase_date,
    t.price,
    p.product_name,
    coalesce(p.category, 'Unknown') as category,
    coalesce(p.brand, 'Unknown') as brand,
    p.list_price,
    coalesce(t.price < p.list_price, false) as is_discounted,
    isodow(t.purchased_at) >= 6 as is_weekend,
    hour(t.purchased_at) as purchase_hour,
    u.channel,
    u.is_prime,
    u.signed_up_at
from {{ ref('stg_transactions') }} as t
left join {{ ref('stg_products') }} as p using (product_id)
left join {{ ref('stg_users') }} as u using (user_id)
