-- payoff_rate assumes a closed loan has no later monthly rows.
select loan_id
from {{ ref('stg_monthly') }}
group by loan_id
having max(reporting_month) > min(reporting_month) filter (where is_terminated)
