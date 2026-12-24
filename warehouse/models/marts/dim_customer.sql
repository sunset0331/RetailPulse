-- One row per customer, with an integer surrogate key; key -1 is the unknown member
-- (Kimball), so a fact row whose customer is missing still joins.
select
    cast(row_number() over (order by customer_id) as integer) as customer_key,
    *
from {{ ref('stg_customers') }}
union all by name
select -1 as customer_key, 'UNKNOWN' as customer_id, false as fn_subscribed, false as is_active,
       'UNKNOWN' as club_member_status, 'UNKNOWN' as fashion_news_frequency, 'UNKNOWN' as age_band,
       false as postal_code_known
