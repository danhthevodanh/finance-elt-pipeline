-- Quality gate (ERROR): a day with far fewer rows than a typical day usually
-- means a partial or failed delivery, not a quiet day. Compares each day with
-- the median day across the window.
{{ config(severity='error', tags=['quality_gate']) }}

with daily as (
    {{ daily_quality() }}
),

typical as (
    select median(total_count) as median_count from daily
)

select daily.txn_date, daily.total_count, typical.median_count
from daily, typical
where daily.total_count < {{ var('dq_min_volume_ratio') }} * typical.median_count
