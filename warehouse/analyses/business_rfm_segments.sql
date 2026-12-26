-- RFM segments on the last day in the data (scores and segment rules: models/marts/customer_rfm.sql).
select segment,
       count(*) as customers,
       round(count(*) / sum(count(*)) over (), 4) as share_of_customers,
       round(sum(monetary) / sum(sum(monetary)) over (), 4) as share_of_revenue,
       round(median(recency_days), 1) as median_recency_days,
       round(median(frequency), 1) as median_purchase_days
from {{ ref('customer_rfm') }}
group by segment
order by share_of_revenue desc
