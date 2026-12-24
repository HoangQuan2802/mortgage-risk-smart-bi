-- One row per loan and reporting month.
select
    loan_id,
    reporting_month,
    origination_vintage,
    current_actual_upb,
    current_interest_rate,
    loan_age,
    delinquency_status,
    months_delinquent,
    previous_months_delinquent,
    has_previous_month,
    max_months_delinquent_to_date,
    is_unknown,
    is_reo,
    is_terminated,
    is_before_first_payment,
    zero_balance_code
from {{ source('silver', 'monthly') }}