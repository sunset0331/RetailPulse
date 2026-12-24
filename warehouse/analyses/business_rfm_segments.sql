-- RFM segments as of the last day in the data. Recency: days since the last purchase;
-- frequency: distinct purchase days; monetary: revenue. Each is scored 1 to 5 by
-- quintile (5 = best), and the scores map to named segments by rule.
with per_customer as (
    select f.customer_key,
           datediff('day', max(d.date), (select max(date) from {{ ref('dim_date') }})) as recency_days,
           count(distinct d.date) as frequency,
           sum(f.revenue) as monetary
    from {{ ref('fact_sales') }} f
    join {{ ref('dim_date') }} d using (date_key)
    group by f.customer_key
),
scored as (
    select *,
           6 - ntile(5) over (order by recency_days) as r,
           ntile(5) over (order by frequency) as f,
           ntile(5) over (order by monetary) as m
    from per_customer
),
segmented as (
    select *,
           case
               when r >= 4 and f >= 4 then 'Champions'
               when r >= 3 and f >= 3 then 'Loyal'
               when r >= 4 and f <= 2 then 'New or promising'
               when r = 3 and f <= 2 then 'Need attention'
               when r <= 2 and f >= 3 then 'At risk'
               else 'Hibernating'
           end as segment
    from scored
)
select segment,
       count(*) as customers,
       round(count(*) / sum(count(*)) over (), 4) as share_of_customers,
       round(sum(monetary) / sum(sum(monetary)) over (), 4) as share_of_revenue,
       round(median(recency_days), 1) as median_recency_days,
       round(median(frequency), 1) as median_purchase_days
from segmented
group by segment
order by share_of_revenue desc
