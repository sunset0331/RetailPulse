-- Grouping sets: yearly, quarterly and monthly totals in one pass over the fact table.
select
    case grouping(d.year, d.quarter, d.year_month)
        when 3 then 'year' when 1 then 'quarter' when 6 then 'month' end as level,
    d.year,
    d.quarter,
    d.year_month,
    sum(f.quantity) as units,
    round(sum(f.revenue), 2) as revenue
from {{ ref('fact_sales') }} f
join {{ ref('dim_date') }} d using (date_key)
group by grouping sets ((d.year), (d.year, d.quarter), (d.year_month))
order by level, d.year, d.quarter, d.year_month
