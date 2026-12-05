select
    signup_date,
    channel,
    count(*) as signups,
    count(*) filter (where is_prime) as prime_signups,
    round(count(*) filter (where is_prime) / count(*), 4) as prime_rate,
    -- Signups whose source was not recorded (counted as Organic): spikes point to tracking problems
    count(*) filter (where source_recorded is null or source_recorded = 'Not Available') as untracked_signups
from {{ ref('stg_users') }}
group by all
