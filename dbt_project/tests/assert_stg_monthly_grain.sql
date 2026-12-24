-- Fails (returns rows) if a loan has two rows for the same month.
select loan_id, reporting_month
from {{ ref('stg_monthly') }}
group by loan_id, reporting_month
having count(*) > 1