-- The star schema must not lose or duplicate purchase lines, units or revenue in its joins.
with silver as (
    select count(*) as lines, sum(quantity) as units, sum(revenue) as revenue from {{ ref('stg_transactions') }}
),
fact as (
    select count(*) as lines, sum(quantity) as units, sum(revenue) as revenue from {{ ref('fact_sales') }}
)
select silver.*, fact.lines as fact_lines, fact.units as fact_units, fact.revenue as fact_revenue
from silver, fact
where silver.lines <> fact.lines
   or silver.units <> fact.units
   or abs(silver.revenue - fact.revenue) > 1e-9 * silver.revenue
