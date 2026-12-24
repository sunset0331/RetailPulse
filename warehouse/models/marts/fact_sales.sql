-- Grain: one row per purchase line, i.e. one customer buying one article at one price
-- through one channel on one day. Measures are additive (quantity, revenue) except
-- unit_price. Unmatched keys fall back to the unknown members (-1) instead of dropping rows.
select
    d.date_key,
    coalesce(c.customer_key, -1) as customer_key,
    coalesce(a.article_key, -1) as article_key,
    coalesce(ch.channel_key, -1) as channel_key,
    t.quantity,
    t.unit_price,
    t.revenue,
    t.quantity >= {{ var('bulk_line_min_quantity') }} as is_bulk_line
from {{ ref('stg_transactions') }} as t
join {{ ref('dim_date') }} as d on d.date = t.purchase_date
left join {{ ref('dim_customer') }} as c on c.customer_id = t.customer_id
left join {{ ref('dim_article') }} as a on a.article_id = t.article_id
left join {{ ref('dim_channel') }} as ch on ch.sales_channel_id = t.sales_channel_id
