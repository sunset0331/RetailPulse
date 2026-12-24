-- Tableau extract: monthly sales by product hierarchy, channel and age band.
-- Pre-aggregated so it stays small (tens of thousands of rows instead of 28.8 million),
-- with only additive measures, so Tableau can sum them along any dimension.
select
    d.year_month,
    d.year,
    d.quarter,
    a.index_group_name,
    a.section_name,
    a.garment_group_name,
    ch.channel_name,
    c.age_band,
    count(*) as lines,
    cast(sum(f.quantity) as bigint) as units,
    round(sum(f.revenue), 4) as revenue
from {{ ref('fact_sales') }} f
join {{ ref('dim_date') }} d using (date_key)
join {{ ref('dim_article') }} a using (article_key)
join {{ ref('dim_channel') }} ch using (channel_key)
join {{ ref('dim_customer') }} c using (customer_key)
group by all
order by d.year_month, a.index_group_name, a.section_name
