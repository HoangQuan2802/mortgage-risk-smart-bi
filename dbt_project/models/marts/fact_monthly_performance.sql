-- One row per loan and reporting month, with the flags every metric is built
-- from (docs/metric_contract.md). A view, so 11 million rows are not copied.
{{ config(materialized='view') }}

with monthly as (
    select
        *,
        not is_terminated as is_active,
        -- Eligible for delinquency rates: active, numeric status, payment due.
        not is_terminated
            and months_delinquent is not null
            and not is_before_first_payment as is_eligible
    from {{ ref('stg_monthly') }}
)

select
    monthly.loan_id,
    monthly.reporting_month,
    loans.state_code,
    monthly.current_actual_upb as upb,
    monthly.current_interest_rate as interest_rate,
    monthly.months_delinquent,
    monthly.is_active,
    monthly.is_eligible,
    monthly.is_reo,
    monthly.is_eligible and monthly.months_delinquent >= 1 as is_30_plus,
    monthly.is_eligible and monthly.months_delinquent >= 3 as is_90_plus,
    -- Roll rate 30 -> 60+: exactly 1 month late last month, still open now.
    coalesce(
        not monthly.is_terminated
        and monthly.months_delinquent is not null
        and monthly.previous_months_delinquent = 1,
        false
    ) as is_roll_30_base,
    coalesce(
        not monthly.is_terminated
        and monthly.months_delinquent >= 2
        and monthly.previous_months_delinquent = 1,
        false
    ) as is_roll_30_to_60,
    -- Payoff rate: only loans that also had a row in the previous month.
    monthly.has_previous_month as is_payoff_base,
    coalesce(monthly.has_previous_month and monthly.zero_balance_code = '01', false)
        as is_payoff
from monthly
inner join {{ ref('dim_loan') }} as loans
    on loans.loan_id = monthly.loan_id