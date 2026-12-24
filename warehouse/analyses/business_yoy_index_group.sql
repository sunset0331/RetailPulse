-- Year-over-year growth by index group over the two complete twelve-month periods in the
-- data: October 2018 to September 2019 against October 2019 to September 2020.
with periods as (
    select a.index_group_name,
           case when d.date between date '2018-10-01' and date '2019-09-30' then 'oct18_sep19'
                when d.date between date '2019-10-01' and date '2020-09-30' then 'oct19_sep20' end as period,
           f.revenue, f.quantity
    from {{ ref('fact_sales') }} f
    join {{ ref('dim_date') }} d using (date_key)
    join {{ ref('dim_article') }} a using (article_key)
)
select index_group_name,
       round(sum(revenue) filter (where period = 'oct18_sep19'), 2) as revenue_oct18_sep19,
       round(sum(revenue) filter (where period = 'oct19_sep20'), 2) as revenue_oct19_sep20,
       round(sum(revenue) filter (where period = 'oct19_sep20') / sum(revenue) filter (where period = 'oct18_sep19') - 1, 4) as growth
from periods
where period is not null
group by index_group_name
order by revenue_oct19_sep20 desc
