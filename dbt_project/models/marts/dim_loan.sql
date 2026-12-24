-- One row per loan. Business labels and bands follow docs/metric_contract.md.
select
    loan_id,
    origination_vintage,
    property_state as state_code,
    case loan_purpose
        when 'P' then 'Purchase'
        when 'C' then 'Cash-out refinance'
        when 'N' then 'No cash-out refinance'
        else 'Unknown'
    end as loan_purpose,
    case
        when credit_score is null then 'Unknown'
        when credit_score < 620 then '<620'
        when credit_score < 680 then '620-679'
        when credit_score < 740 then '680-739'
        when credit_score < 800 then '740-799'
        else '800+'
    end as credit_score_band,
    case
        when original_ltv is null then 'Unknown'
        when original_ltv <= 60 then '<=60'
        when original_ltv <= 80 then '61-80'
        when original_ltv <= 90 then '81-90'
        when original_ltv <= 95 then '91-95'
        else '>95'
    end as ltv_band,
    credit_score,
    original_ltv,
    original_dti,
    original_upb,
    original_interest_rate
from {{ ref('stg_loans') }}