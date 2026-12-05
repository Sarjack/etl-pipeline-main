select
    user_id,
    user_email as email,
    user_name,
    source as source_recorded,
    -- Same rule as the signup pipeline: a missing source counts as organic traffic
    case
        when source is null or source = 'Not Available' then 'Organic'
        else source
    end as channel,
    coalesce(is_prime, 0) = 1 as is_prime,
    signup_time as signed_up_at,
    cast(signup_time as date) as signup_date
from {{ source('raw', 'users') }}
