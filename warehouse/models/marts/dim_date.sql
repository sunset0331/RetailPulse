-- One row per calendar day the data covers. A role-playing dimension: every date in the
-- warehouse (here, the purchase date) joins to it.
-- The retail week runs Wednesday to Tuesday, like the competition's test week
-- (2020-09-23 to 2020-09-29), so weekly sales line up with the recommender's evaluation.
with bounds as (
    select min(purchase_date) as first_day, max(purchase_date) as last_day
    from {{ ref('stg_transactions') }}
),
days as (
    select cast(unnest(generate_series(first_day, last_day, interval 1 day)) as date) as day
    from bounds
)
select
    cast(strftime(day, '%Y%m%d') as integer) as date_key,
    day as date,
    year(day) as year,
    quarter(day) as quarter,
    month(day) as month,
    strftime(day, '%B') as month_name,
    strftime(day, '%Y-%m') as year_month,
    isoyear(day) as iso_year,
    week(day) as iso_week,
    isodow(day) as iso_day_of_week,
    strftime(day, '%A') as day_name,
    isodow(day) in (6, 7) as is_weekend,
    cast(day - (((isodow(day) - 3) + 7) % 7) * interval 1 day as date) as retail_week_start
from days
