select
    purchase_date as sale_date,
    category,
    brand,
    count(*) as units,
    sum(price) as revenue,
    round(avg(price), 2) as avg_price,
    count(*) filter (where is_discounted) as discounted_units,
    max(cast(is_weekend as integer)) = 1 as is_weekend
from {{ ref('int_transactions_enriched') }}
group by all
