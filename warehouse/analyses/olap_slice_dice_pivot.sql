-- Slice, dice and pivot on the sales cube (date x article x channel):
--   slice: fix one dimension to one value (calendar year 2019);
--   dice:  restrict several dimensions to subsets (channel 2; Ladieswear and Divided);
--   pivot: turn months into columns, one row per index group.
pivot (
    select a.index_group_name, d.year_month, f.revenue
    from {{ ref('fact_sales') }} f
    join {{ ref('dim_date') }} d using (date_key)
    join {{ ref('dim_article') }} a using (article_key)
    join {{ ref('dim_channel') }} ch using (channel_key)
    where d.year = 2019                                          -- slice
      and ch.sales_channel_id = 2                                -- dice
      and a.index_group_name in ('Ladieswear', 'Divided')        -- dice
)
on year_month
using round(sum(revenue), 2)
group by index_group_name
order by index_group_name
