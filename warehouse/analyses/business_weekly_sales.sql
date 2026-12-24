-- Weekly sales by retail week (Wednesday to Tuesday): revenue, units, buyers and the
-- share of revenue through channel 2. Partial first and last weeks are flagged.
select
    d.retail_week_start,
    count(distinct d.date) as days_in_data,
    count(distinct d.date) = 7 as full_week,
    sum(f.quantity) as units,
    round(sum(f.revenue), 2) as revenue,
    count(distinct f.customer_key) as buyers,
    round(sum(f.revenue) filter (where ch.sales_channel_id = 2) / sum(f.revenue), 4) as channel_2_share
from {{ ref('fact_sales') }} f
join {{ ref('dim_date') }} d using (date_key)
join {{ ref('dim_channel') }} ch using (channel_key)
group by d.retail_week_start
order by d.retail_week_start
