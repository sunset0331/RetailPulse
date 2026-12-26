-- Roll-up and drill-down: revenue at every level of the product hierarchy in one query.
-- ROLLUP(a, b, c) gives (a, b, c), (a, b), (a) and the grand total; GROUPING() says which
-- level a row belongs to, so totals are not mistaken for an "Unknown" member.
select
    case grouping(a.index_group_name, a.section_name, a.department_no)
        when 0 then 'department' when 1 then 'section' when 3 then 'index group' else 'all'
    end as level,
    a.index_group_name,
    a.section_name,
    a.department_no,
    case when grouping(a.department_no) = 0 then any_value(a.department_name) end as department_name,
    sum(f.quantity) as units,
    round(sum(f.revenue), 2) as revenue,
    round(sum(f.revenue) / sum(sum(f.revenue)) over (partition by grouping(a.index_group_name, a.section_name, a.department_no)), 4) as share_of_level
from {{ ref('fact_sales') }} f
join {{ ref('dim_article') }} a using (article_key)
group by rollup (a.index_group_name, a.section_name, a.department_no)
order by grouping(a.index_group_name, a.section_name, a.department_no) desc, revenue desc,
         a.index_group_name, a.section_name, a.department_no  -- ties in rounded revenue: a fixed order
