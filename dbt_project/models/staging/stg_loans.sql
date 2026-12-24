-- One row per loan: the attributes known at origination.
select
    loan_id,
    origination_vintage,
    credit_score,
    original_upb,
    original_interest_rate,
    original_loan_term,
    original_ltv,
    original_dti,
    loan_purpose,
    occupancy_status,
    property_type,
    property_state,
    channel,
    first_payment_date
from {{ source('silver', 'loans') }}