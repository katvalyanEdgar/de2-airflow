-- Every query returns the number of violations. All must equal zero.
SELECT 'duplicate_event_id' AS rule, count(*) AS violations
FROM (SELECT event_id FROM ods.product_events GROUP BY event_id HAVING count(*) > 1) q
UNION ALL
SELECT 'required_fields', count(*) FROM ods.product_events
WHERE event_id IS NULL OR product_id IS NULL OR event_at IS NULL
   OR name IS NULL OR btrim(name) = '' OR category IS NULL OR price IS NULL
UNION ALL
SELECT 'price_range', count(*) FROM ods.product_events WHERE price < 0 OR price > 9999999999.99
UNION ALL
SELECT 'allowed_category', count(*) FROM ods.product_events
WHERE category NOT IN ('electronics', 'home', 'stationery')
UNION ALL
SELECT 'exactly_one_current_version', count(*) FROM (
    SELECT e.product_id FROM (SELECT DISTINCT product_id FROM ods.product_events) e
    LEFT JOIN ods.products_history h ON e.product_id = h.product_id AND h.is_current
    GROUP BY e.product_id HAVING count(h.product_id) <> 1
) q
UNION ALL
SELECT 'scd2_overlaps', count(*) FROM ods.products_history a
JOIN ods.products_history b ON a.product_id = b.product_id AND a.valid_from < b.valid_from
WHERE a.valid_to IS NULL OR a.valid_to > b.valid_from
UNION ALL
SELECT 'scd2_invalid_intervals', count(*) FROM ods.products_history
WHERE valid_to <= valid_from OR is_current <> (valid_to IS NULL)
UNION ALL
SELECT 'current_matches_latest_event', count(*) FROM (
    SELECT DISTINCT ON (product_id) * FROM ods.product_events ORDER BY product_id, event_at DESC
) e LEFT JOIN ods.products_history h ON e.product_id = h.product_id AND h.is_current
WHERE h.product_id IS NULL OR
      ROW(h.name, h.category, h.price, h.is_deleted)
      IS DISTINCT FROM ROW(e.name, e.category, e.price, e.operation = 'delete');
