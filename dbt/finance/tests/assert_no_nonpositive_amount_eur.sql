-- Business rule: no transaction in the fact table may have a non-positive
-- EUR amount. Fails (returns rows) if any slips through.
select transaction_id, amount_eur
from {{ ref('fct_transactions') }}
where amount_eur <= 0
