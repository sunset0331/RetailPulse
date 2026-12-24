-- Monthly cohorts: customers by the month of their first purchase in the data, and the
-- share who bought again in each later month. (The data starts 2018-09-20, so the first
-- cohort also holds earlier customers seen for the first time in the data.)
with purchases as (
    select distinct f.customer_key, date_trunc('month', d.date) as month
    from {{ ref('fact_sales') }} f
    join {{ ref('dim_date') }} d using (date_key)
),
firsts as (
    select customer_key, min(month) as cohort from purchases group by customer_key
),
activity as (
    select f.cohort, datediff('month', f.cohort, p.month) as months_since_first, count(*) as active
    from purchases p join firsts f using (customer_key)
    group by all
),
sizes as (select cohort, count(*) as customers from firsts group by cohort)
select strftime(a.cohort, '%Y-%m') as cohort, s.customers, a.months_since_first, a.active,
       round(a.active / s.customers, 4) as retention
from activity a join sizes s using (cohort)
order by cohort, months_since_first
