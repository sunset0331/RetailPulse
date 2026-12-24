-- One row per purchase line, as cleaned by Spark (identical rows already collapsed into quantity).
select
    purchase_date,
    customer_id,
    article_id,
    sales_channel_id,
    unit_price,
    quantity,
    revenue
from {{ source('silver', 'transactions') }}
