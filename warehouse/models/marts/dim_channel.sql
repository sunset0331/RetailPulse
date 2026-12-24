-- Sales channels. H&M codes them 1 and 2 without saying which is online, so the names
-- stay neutral. Key -1 is the unknown member.
select
    cast(row_number() over (order by sales_channel_id) as integer) as channel_key,
    sales_channel_id,
    'Channel ' || sales_channel_id as channel_name
from (select distinct sales_channel_id from {{ ref('stg_transactions') }})
union all by name
select -1 as channel_key, -1 as sales_channel_id, 'Unknown' as channel_name
