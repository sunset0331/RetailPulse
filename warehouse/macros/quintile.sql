{# Score 1 to 5 by quintile of a column, lowest values scoring 1. Tied rows share the score
   at the bottom of their range (percent_rank), unlike ntile, which splits a tie by row order. #}
{% macro quintile(column) -%}
    cast(least(5, 1 + floor(percent_rank() over (order by {{ column }}) * 5)) as integer)
{%- endmacro %}
