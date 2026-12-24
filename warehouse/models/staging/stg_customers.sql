select
    customer_id,
    fn_subscribed,
    is_active,
    club_member_status,
    fashion_news_frequency,
    age,
    age_band,
    postal_code,
    postal_code_known
from {{ source('silver', 'customers') }}
