-- One row per article with its full product hierarchy, for drill-down:
-- index group > index > section > department > product type > product > article.
-- Hierarchy levels are identified by their codes: 22 department names are shared by
-- several department numbers. Key -1 is the unknown member.
select
    cast(row_number() over (order by article_id) as integer) as article_key,
    *
from {{ ref('stg_articles') }}
union all by name
select -1 as article_key, 'UNKNOWN' as article_id, 'UNKNOWN' as product_code, 'Unknown' as prod_name,
       -1 as product_type_no, 'Unknown' as product_type_name, 'Unknown' as product_group_name,
       -1 as department_no, 'Unknown' as department_name, 'U' as index_code, 'Unknown' as index_name,
       -1 as index_group_no, 'Unknown' as index_group_name, -1 as section_no, 'Unknown' as section_name,
       -1 as garment_group_no, 'Unknown' as garment_group_name, false as has_description
