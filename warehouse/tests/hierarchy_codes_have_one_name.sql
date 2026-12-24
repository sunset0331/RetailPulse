-- Hierarchy levels are keyed by code: each code must carry exactly one name.
-- (The reverse does not hold in H&M's data: 22 department names belong to several codes.)
{% set levels = [('product_type_no', 'product_type_name'), ('department_no', 'department_name'),
                 ('section_no', 'section_name'), ('index_code', 'index_name'),
                 ('index_group_no', 'index_group_name'), ('garment_group_no', 'garment_group_name')] %}
{% for code, name in levels %}
select '{{ code }}' as level, cast({{ code }} as varchar) as code, count(distinct {{ name }}) as names
from {{ ref('dim_article') }}
group by {{ code }}
having count(distinct {{ name }}) > 1
{% if not loop.last %}union all{% endif %}
{% endfor %}
