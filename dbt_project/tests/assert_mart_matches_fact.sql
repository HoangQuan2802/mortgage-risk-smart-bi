-- Fails if the mart and the detailed fact disagree for any month.
with from_fact as (
    select
        reporting_month,
        count(*) filter (where is_active) as active_loans,
        coalesce(sum(upb) filter (where is_active), 0) as active_upb,
        count(*) filter (where is_eligible) as eligible_loans,
        count(*) filter (where is_30_plus) as dpd30_loans,
        count(*) filter (where is_90_plus) as dpd90_loans,
        count(*) filter (where is_payoff) as payoff_loans
    from {{ ref('fact_monthly_performance') }}
    group by reporting_month
),
from_mart as (
    select
        reporting_month,
        sum(active_loans) as active_loans,
        sum(active_upb) as active_upb,
        sum(eligible_loans) as eligible_loans,
        sum(dpd30_loans) as dpd30_loans,
        sum(dpd90_loans) as dpd90_loans,
        sum(payoff_loans) as payoff_loans
    from {{ ref('mart_monthly_credit_risk') }}
    group by reporting_month
)
-- EXCEPT in both directions lists any month that is missing or different.
(select * from from_fact except select * from from_mart)
union all
(select * from from_mart except select * from from_fact)