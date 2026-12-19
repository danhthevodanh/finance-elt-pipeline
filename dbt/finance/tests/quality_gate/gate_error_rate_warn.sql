-- Quality gate (WARN): days whose error rate (rejected + duplicate share)
-- is above the warning threshold. Surfaces drift early without blocking.
{{ config(severity='warn', tags=['quality_gate']) }}

select txn_date, error_rate_pct
from ({{ daily_quality() }}) as daily
where error_rate_pct > {{ var('dq_error_rate_warn_pct') }}
