-- Pre-aggregated metrics. One row per reporting month and combination of the
-- dimensions in docs/metric_contract.md.
--
-- Only additive numerators and denominators are stored. A rate is always
-- sum(numerator) / nullif(sum(denominator), 0) over the rows being asked for.
-- Counts and balances can be summed across dimensions, never across months.
select
    fact.reporting_month,
    fact.state_code,
    loans.origination_vintage,
    loans.loan_purpose,
    loans.credit_score_band,
    loans.ltv_band,

    count(*) filter (where fact.is_active) as active_loans,
    coalesce(sum(fact.upb) filter (where fact.is_active), 0) as active_upb,
    -- Weighted average interest rate = rate_times_upb / rate_upb.
    coalesce(sum(fact.interest_rate * fact.upb) filter (where fact.is_active), 0)
        as rate_times_upb,
    coalesce(
        sum(fact.upb) filter (where fact.is_active and fact.interest_rate is not null), 0
    ) as rate_upb,

    count(*) filter (where fact.is_eligible) as eligible_loans,
    coalesce(sum(fact.upb) filter (where fact.is_eligible), 0) as eligible_upb,
    count(*) filter (where fact.is_30_plus) as dpd30_loans,
    count(*) filter (where fact.is_90_plus) as dpd90_loans,
    coalesce(sum(fact.upb) filter (where fact.is_90_plus), 0) as dpd90_upb,

    count(*) filter (where fact.is_roll_30_base) as roll_30_base_loans,
    count(*) filter (where fact.is_roll_30_to_60) as roll_30_to_60_loans,
    count(*) filter (where fact.is_payoff_base) as payoff_base_loans,
    count(*) filter (where fact.is_payoff) as payoff_loans,
    count(*) filter (where fact.is_active and fact.is_reo) as reo_loans
from {{ ref('fact_monthly_performance') }} as fact
inner join {{ ref('dim_loan') }} as loans
    on loans.loan_id = fact.loan_id
group by all