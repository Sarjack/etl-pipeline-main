-- dbt and the transaction pipeline compute sales independently. For every
-- bucket the pipeline has finished (before its watermark) they must agree.
with watermark as (
    select last_processed_at as processed_until
    from {{ source('raw', 'pipeline_watermarks') }}
    where pipeline_name = 'transaction'
),

dbt_side as (
    select count(*) as units, coalesce(sum(price), 0) as revenue
    from {{ ref('int_transactions_enriched') }}, watermark
    where purchased_at < processed_until
),

pipeline_side as (
    select coalesce(sum(units), 0) as units, coalesce(sum(revenue), 0) as revenue
    from {{ source('raw', 'sales_metrics') }}, watermark
    where dimension = 'category' and bucket_start < processed_until
)

select
    d.units as dbt_units, p.units as pipeline_units,
    d.revenue as dbt_revenue, p.revenue as pipeline_revenue
from dbt_side as d, pipeline_side as p, watermark
where d.units <> p.units or d.revenue <> p.revenue
