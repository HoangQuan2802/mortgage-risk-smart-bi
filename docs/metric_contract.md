# Metric Contract

Version 1.0. These definitions are project choices for descriptive analytics, not regulatory standards. dbt models, the knowledge graph, the agent and the evaluation questions must all follow this file.

## Common terms

| Term | Definition |
|---|---|
| Snapshot month | One reporting month. Stock metrics are computed for a single month. |
| Active loan | Has a row in the snapshot month and no zero balance code. |
| Delinquency-eligible loan | Active, has a numeric delinquency status (not `XX` or `RA`) and the month is not before the first payment month. |
| UPB | Current actual unpaid principal balance, in USD. |

## Common rules

- Rates are ratios between 0 and 1.
- A zero or missing denominator gives NULL, never 0.
- To roll up a rate, sum numerators and denominators first, then divide. Never average rates.
- Counts and UPB can be added across states or bands, but not across months.

## Metrics

| ID | Also called | Numerator | Denominator |
|---|---|---|---|
| `active_loan_count` | number of loans, active loans | Active loans | none |
| `outstanding_upb` | balance, exposure, UPB | Sum of UPB of active loans | none |
| `weighted_avg_interest_rate` | average rate, WAC | Sum of interest rate × UPB of active loans | Sum of UPB of those loans |
| `dpd30_rate` | 30+ delinquency rate | Eligible loans at least 1 month past due | Eligible loans |
| `dpd90_rate` | 90+ delinquency rate, serious delinquency | Eligible loans at least 3 months past due | Eligible loans |
| `dpd90_upb_rate` | balance-weighted 90+ rate | UPB of eligible loans at least 3 months past due | UPB of eligible loans |
| `roll_rate_30_to_60` | roll rate, migration to 60+ | Of the denominator, loans now at least 2 months past due | Loans exactly 1 month past due in the previous calendar month, with a numeric status and no zero balance code now |
| `payoff_rate` | prepayment rate, payoffs | Loans with zero balance code `01` this month that have a row in the previous month | Loans with a row in this month and in the previous month |

`weighted_avg_interest_rate` is in percent, as in the source. All other rates are ratios.

## Dimensions

| Dimension | Values |
|---|---|
| Reporting month | 2025-01 to 2026-06 |
| State | Property state |
| Origination vintage | 2025Q1 to 2025Q4 |
| Loan purpose | Purchase (`P`), Cash-out refinance (`C`), No cash-out refinance (`N`), Unknown |
| Credit score band | `<620`, `620-679`, `680-739`, `740-799`, `800+`, `Unknown` |
| LTV band (original) | `<=60`, `61-80`, `81-90`, `91-95`, `>95`, `Unknown` |

Credit score and LTV bands are project conventions.

## Ambiguity policy

- "Delinquency rate" without a threshold: ask whether 30+ or 90+ is meant.
- "Default rate" or "loss rate": not supported. 90+ days past due is not a default.
- No month given: use the latest reporting month and say so.

## Caveats to state with answers

- Data covers Freddie Mac 30-year fixed-rate loans originated in 2025, not all US mortgages.
- In early 2025, later quarters are not yet originated, so trends partly reflect portfolio growth.
- UPB of loans aged six months or less is rounded to USD 1,000 by the provider.

## Where to query

| Object | Use it for |
|---|---|
| `mart_monthly_credit_risk` | Every metric above by any dimension above. It stores additive numerators and denominators. |
| `fact_monthly_performance` with `dim_loan` | Only questions the mart cannot answer. |

## Verified example SQL

Each metric below was run on the mart for June 2026 and matched an independently written query on the fact table.

| Metric | SELECT expression on the mart |
|---|---|
| `active_loan_count` | `sum(active_loans)` |
| `outstanding_upb` | `sum(active_upb)` |
| `weighted_avg_interest_rate` | `sum(rate_times_upb) / nullif(sum(rate_upb), 0)` |
| `dpd30_rate` | `sum(dpd30_loans) / nullif(sum(eligible_loans), 0)` |
| `dpd90_rate` | `sum(dpd90_loans) / nullif(sum(eligible_loans), 0)` |
| `dpd90_upb_rate` | `sum(dpd90_upb) / nullif(sum(eligible_upb), 0)` |
| `roll_rate_30_to_60` | `sum(roll_30_to_60_loans) / nullif(sum(roll_30_base_loans), 0)` |
| `payoff_rate` | `sum(payoff_loans) / nullif(sum(payoff_base_loans), 0)` |

Always filter to one reporting month, or group by it:

```sql
-- 30+ delinquency rate in California for June 2026.
select sum(m.dpd30_loans) / nullif(sum(m.eligible_loans), 0) as dpd30_rate
from mart_monthly_credit_risk as m
join dim_geography as g using (state_code)
where g.state_name = 'California'
  and m.reporting_month = date '2026-06-01';
```

## Small denominators

Some rates rest on very few loans (for example the roll rate in early 2025). Answers must show the denominator, or warn when it is small.