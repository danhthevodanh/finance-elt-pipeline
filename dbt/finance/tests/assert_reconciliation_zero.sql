-- Fails if the raw -> staging row-count split does not balance.
select *
from {{ ref('recon_transactions') }}
where difference <> 0
