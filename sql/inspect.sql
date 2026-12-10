SELECT batch_id, sha256, row_count, status FROM meta.batches ORDER BY batch_id;
SELECT batch_id, row_number, payload FROM raw.product_events ORDER BY batch_id, row_number;
SELECT * FROM ods.product_events ORDER BY event_id;
SELECT * FROM ods.products_history ORDER BY product_id, valid_from;
SELECT * FROM ods.products_current ORDER BY product_id;
SELECT count(*) AS rows, count(DISTINCT event_id) AS unique_keys FROM ods.product_events;
