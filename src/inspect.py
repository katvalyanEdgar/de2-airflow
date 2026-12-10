"""Machine-readable snapshot used by the reproducible Airflow demonstration."""
import hashlib
import json
from psycopg2.extras import RealDictCursor
from src.pipeline import connection, check_warehouse


def snapshot():
    result = {}
    queries = {
        "batches": "SELECT batch_id, sha256, row_count, status FROM meta.batches ORDER BY batch_id",
        "raw": "SELECT batch_id, row_number, payload FROM raw.product_events ORDER BY batch_id, row_number",
        "events": "SELECT * FROM ods.product_events ORDER BY event_id",
        "history": "SELECT * FROM ods.products_history ORDER BY product_id, valid_from",
        "current": "SELECT * FROM ods.products_current ORDER BY product_id",
    }
    with connection() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        for name, query in queries.items():
            cur.execute(query)
            result[name] = [dict(row) for row in cur.fetchall()]
        cur.execute("SELECT count(*) AS rows, count(DISTINCT event_id) AS unique_keys FROM ods.product_events")
        result["event_uniqueness"] = dict(cur.fetchone())
    result["checks"] = check_warehouse()
    result["counts"] = {name: len(result[name]) for name in queries}
    result["fingerprints"] = {
        name: hashlib.sha256(json.dumps(result[name], sort_keys=True, default=str).encode()).hexdigest()
        for name in queries
    }
    return result


if __name__ == "__main__":
    print(json.dumps(snapshot(), indent=2, default=str))
