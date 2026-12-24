-- Cube: every combination of channel and age band, with subtotals for each and both.
select
    coalesce(ch.channel_name, 'All channels') as channel,
    coalesce(c.age_band, 'All ages') as age_band,
    grouping(ch.channel_name, c.age_band) as grouping_id,
    count(distinct f.customer_key) as customers,
    sum(f.quantity) as units,
    round(sum(f.revenue), 2) as revenue,
    round(sum(f.revenue) / count(distinct f.customer_key), 4) as revenue_per_customer
from {{ ref('fact_sales') }} f
join {{ ref('dim_channel') }} ch using (channel_key)
join {{ ref('dim_customer') }} c using (customer_key)
group by cube (ch.channel_name, c.age_band)
order by grouping_id, channel, age_band
