-- Fails if joining the loan dimension dropped or multiplied monthly rows.
with fact as (select count(*) as n from {{ ref('fact_monthly_performance') }}),
staging as (select count(*) as n from {{ ref('stg_monthly') }})
select fact.n as fact_rows, staging.n as staging_rows
from fact, staging
where fact.n <> staging.n
