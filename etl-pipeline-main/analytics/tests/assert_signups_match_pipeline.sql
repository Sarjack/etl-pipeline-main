-- dbt and the user signup pipeline count signups independently. For every
-- bucket the pipeline has finished (before its watermark) they must agree,
-- in total and per channel.
with watermark as (
    select last_processed_at as processed_until
    from {{ source('raw', 'pipeline_watermarks') }}
    where pipeline_name = 'user_signup'
),

dbt_side as (
    select channel, count(*) as signups, count(*) filter (where is_prime) as prime_signups
    from {{ ref('stg_users') }}, watermark
    where signed_up_at < processed_until
    group by channel
),

pipeline_side as (
    select source as channel, sum(signups) as signups, sum(prime_signups) as prime_signups
    from {{ source('raw', 'signup_metrics') }}, watermark
    where bucket_start < processed_until
    group by source
)

select
    coalesce(d.channel, p.channel) as channel,
    d.signups as dbt_signups, p.signups as pipeline_signups,
    d.prime_signups as dbt_prime, p.prime_signups as pipeline_prime
from dbt_side as d
full outer join pipeline_side as p on d.channel = p.channel
where coalesce(d.signups, 0) <> coalesce(p.signups, 0)
   or coalesce(d.prime_signups, 0) <> coalesce(p.prime_signups, 0)
