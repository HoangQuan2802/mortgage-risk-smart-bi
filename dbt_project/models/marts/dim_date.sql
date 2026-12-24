-- One row per reporting month present in the data.
select distinct
    reporting_month,
    year(reporting_month) as reporting_year,
    quarter(reporting_month) as reporting_quarter,
    strftime(reporting_month, '%Y-%m') as month_label
from {{ ref('stg_monthly') }}