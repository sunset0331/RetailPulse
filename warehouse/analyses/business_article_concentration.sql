-- Revenue concentration: the share of revenue from the top 1, 5, 10 and 20 % of articles
-- that sold at least once, ranked by revenue.
with by_article as (
    select article_key, sum(revenue) as revenue from {{ ref('fact_sales') }} group by article_key
),
ranked as (
    select revenue,
           row_number() over (order by revenue desc) as rank,
           count(*) over () as articles,
           sum(revenue) over () as total
    from by_article
)
select
    top_share,
    any_value(articles) as articles_sold,
    cast(ceil(top_share * any_value(articles)) as integer) as top_articles,
    round(sum(revenue) filter (where rank <= ceil(top_share * articles)) / any_value(total), 4) as revenue_share
from ranked, (values (0.01), (0.05), (0.10), (0.20), (0.50)) as t(top_share)
group by top_share
order by top_share
