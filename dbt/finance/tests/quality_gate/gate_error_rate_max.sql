-- Quality gate (ERROR): any day whose error rate is above the hard limit
-- fails the build and blocks every model downstream of staging.
{{ config(severity='error', tags=['quality_gate']) }}

select txn_date, error_rate_pct
from ({{ daily_quality() }}) as daily
where error_rate_pct > {{ var('dq_error_rate_max_pct') }}
