-- Profiling found no transaction with an unknown customer or article; warn if that changes.
{{ config(severity='warn') }}
select * from {{ ref('fact_sales') }} where customer_key = -1 or article_key = -1 or channel_key = -1
