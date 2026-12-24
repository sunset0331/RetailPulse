-- Tableau extract: the 500 articles with the most revenue, with their hierarchy and colour,
-- for a best-sellers table and treemap.
with by_article as (
    select f.article_key, cast(sum(f.quantity) as bigint) as units, sum(f.revenue) as revenue,
           count(distinct f.customer_key) as buyers,
           min(d.date) as first_sale, max(d.date) as last_sale
    from {{ ref('fact_sales') }} f
    join {{ ref('dim_date') }} d using (date_key)
    group by f.article_key
)
select
    a.article_id, a.prod_name, a.product_type_name, a.product_group_name, a.colour_group_name,
    a.index_group_name, a.section_name, a.department_name, a.garment_group_name,
    b.units, round(b.revenue, 4) as revenue, b.buyers, b.first_sale, b.last_sale
from by_article b
join {{ ref('dim_article') }} a using (article_key)
order by b.revenue desc
limit 500
