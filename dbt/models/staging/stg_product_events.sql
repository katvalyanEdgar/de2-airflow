-- The DAG validates batch_id against a strict allow-list pattern before dbt.
select
    payload->>'event_id' as event_id,
    (payload->>'product_id')::bigint as product_id,
    (payload->>'event_at')::timestamptz as event_at,
    payload->>'operation' as operation,
    btrim(payload->>'name') as name,
    lower(btrim(payload->>'category')) as category,
    (payload->>'price')::numeric(12,2) as price,
    batch_id
from {{ source('raw', 'product_events') }}
where batch_id = '{{ var("batch_id") }}'
