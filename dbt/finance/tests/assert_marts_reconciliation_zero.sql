-- Fails if the fact table drops rows or distorts the original-currency total
-- relative to the clean staging feed.
select *
from {{ ref('recon_marts') }}
where count_diff <> 0
   or amount_diff <> 0
