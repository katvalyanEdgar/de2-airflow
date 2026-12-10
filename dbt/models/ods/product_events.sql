{{ config(materialized='incremental', unique_key='event_id',
          incremental_strategy='delete+insert', full_refresh=false,
          on_schema_change='fail') }}

select s.* from {{ ref('stg_product_events') }} s
{% if is_incremental() %}
-- Events are immutable: accepted event_id values are never rewritten.
-- Updates to products are NEW events, not updates to an old event.
where not exists (select 1 from {{ this }} t where t.event_id = s.event_id)
{% endif %}
