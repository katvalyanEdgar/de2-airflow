-- Rebuild only touched business keys; all other product histories stay intact.
CREATE TEMP TABLE affected_products ON COMMIT DROP AS
SELECT DISTINCT (payload->>'product_id')::bigint AS product_id
FROM raw.product_events WHERE batch_id = %(batch_id)s;

DELETE FROM ods.products_history h
USING affected_products a WHERE h.product_id = a.product_id;

INSERT INTO ods.products_history
    (product_id, valid_from, valid_to, is_current, is_deleted,
     name, category, price, source_event_id)
WITH ordered AS (
    SELECT e.*,
           row_number() OVER w AS position,
           lag(jsonb_build_array(name, category, price, operation)) OVER w AS previous_state,
           jsonb_build_array(name, category, price, operation) AS current_state
    FROM ods.product_events e
    JOIN affected_products a USING (product_id)
    WINDOW w AS (PARTITION BY product_id ORDER BY event_at)
), changes AS (
    SELECT * FROM ordered
    WHERE position = 1 OR current_state IS DISTINCT FROM previous_state
), versions AS (
    SELECT *, lead(event_at) OVER (PARTITION BY product_id ORDER BY event_at) AS next_at
    FROM changes
)
SELECT product_id, event_at, next_at, next_at IS NULL, operation = 'delete',
       name, category, price, event_id
FROM versions;
