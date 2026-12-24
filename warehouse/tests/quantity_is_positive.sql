select * from {{ ref('fact_sales') }} where quantity < 1 or revenue <= 0
