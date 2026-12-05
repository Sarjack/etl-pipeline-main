-- Every ticket raised up to the refund pipeline's watermark has been processed,
-- so it must be either accepted or rejected.
select k.ticket_id, k.raised_at, k.decision
from {{ ref('int_refund_tickets_enriched') }} as k
join {{ source('raw', 'pipeline_watermarks') }} as w
    on w.pipeline_name = 'refund_validation'
where k.raised_at <= w.last_processed_at
  and k.decision = 'pending'
