-- One row per customer who bought: recency, frequency and monetary value on the last day
-- in the data, each scored 1 to 5 by quintile (5 = best), and the named segment the scores
-- map to. Defined once here; the RFM analyses and the Tableau extract read it.
--
-- Scores come from the percent rank, so tied customers share a score. ntile()
-- would split a tie across two scores by row order, which is arbitrary: about a third of
-- customers bought on exactly one day, so segment counts changed from run to run.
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
           6 - {{ quintile('recency_days') }} as r_score,
           {{ quintile('frequency') }} as f_score,
           {{ quintile('monetary') }} as m_score
    from per_customer
)
select *,
       case
           when r_score >= 4 and f_score >= 4 then 'Champions'
           when r_score >= 3 and f_score >= 3 then 'Loyal'
           when r_score >= 4 and f_score <= 2 then 'New or promising'
           when r_score = 3 and f_score <= 2 then 'Need attention'
           when r_score <= 2 and f_score >= 3 then 'At risk'
           else 'Hibernating'
       end as segment
from scored
