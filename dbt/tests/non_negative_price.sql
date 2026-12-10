select * from {{ ref('product_events') }} where price < 0
