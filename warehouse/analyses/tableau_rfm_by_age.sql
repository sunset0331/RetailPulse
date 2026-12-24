-- Tableau extract: RFM segment sizes and revenue by age band (segments: models/marts/customer_rfm.sql).
select r.segment, c.age_band, count(*) as customers, round(sum(r.monetary), 4) as revenue
from {{ ref('customer_rfm') }} r
join {{ ref('dim_customer') }} c using (customer_key)
group by all
order by r.segment, c.age_band
