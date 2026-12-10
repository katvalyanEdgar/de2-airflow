"""Airflow task implementations. All SQL parameters are bound, never interpolated."""
from collections import Counter
from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal, InvalidOperation
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import subprocess
import tempfile

import psycopg2
from psycopg2.extras import Json, RealDictCursor, execute_values

ROOT = Path(__file__).resolve().parents[1]
LOG = logging.getLogger(__name__)
FIELDS = {"event_id", "product_id", "event_at", "operation", "name", "category", "price"}


class DataQualityError(ValueError):
    """Critical data contract violation; Airflow must fail the task."""


@contextmanager
def connection():
    conn = psycopg2.connect(
        host=os.environ["WAREHOUSE_HOST"], port=os.environ.get("WAREHOUSE_PORT", "5432"),
        dbname=os.environ["WAREHOUSE_DB"], user=os.environ["WAREHOUSE_USER"],
        password=os.environ["WAREHOUSE_PASSWORD"], connect_timeout=10,
        options="-c timezone=UTC",
    )
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def checked_batch_id(batch_id):
    if not isinstance(batch_id, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", batch_id):
        raise ValueError("batch_id must contain only letters, digits, '_' or '-' (1..80 chars)")
    return batch_id


def init_storage():
    with connection() as conn, conn.cursor() as cur:
        cur.execute((ROOT / "sql/001_schema.sql").read_text(encoding="utf-8"))
    LOG.info("Storage initialized: raw, ods, meta")


def ingest_raw(batch_id):
    batch_id = checked_batch_id(batch_id)
    contents = (ROOT / "sample_data" / f"{batch_id}.json").read_bytes()
    checksum = hashlib.sha256(contents).hexdigest()
    rows = json.loads(contents)
    if not isinstance(rows, list) or not rows or not all(isinstance(r, dict) for r in rows):
        raise DataQualityError("Source must be a nonempty JSON array of objects")
    with connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(20261202)")
        cur.execute("SELECT sha256, row_count FROM meta.batches WHERE batch_id = %s", (batch_id,))
        previous = cur.fetchone()
        if previous:
            if previous != (checksum, len(rows)):
                raise DataQualityError(f"Immutable batch {batch_id}: SHA-256 differs")
            LOG.info("RAW replay: batch=%s rows=%s sha256=%s; inserted=0", batch_id, len(rows), checksum)
        else:
            cur.execute("INSERT INTO meta.batches(batch_id, sha256, row_count) VALUES (%s, %s, %s)",
                        (batch_id, checksum, len(rows)))
            execute_values(cur, "INSERT INTO raw.product_events(batch_id, row_number, payload) VALUES %s",
                           [(batch_id, index, Json(row)) for index, row in enumerate(rows, 1)])
            LOG.info("RAW loaded: batch=%s rows=%s sha256=%s", batch_id, len(rows), checksum)
    return batch_id


def normalize_rows(rows):
    """Validate before casts; return normalized rows for immutable-event comparison."""
    failures, clean = [], []
    for index, row in enumerate(rows, 1):
        errors = []
        if set(row) != FIELDS:
            errors.append("required_fields: missing or unexpected fields")
        event_id = row.get("event_id")
        if not isinstance(event_id, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", event_id):
            errors.append("required_fields: event_id")
        product_id = row.get("product_id")
        if type(product_id) is not int or not 0 < product_id <= 9223372036854775807:
            errors.append("product_id: positive bigint required")
        event_at = None
        try:
            raw_time = row.get("event_at")
            if not isinstance(raw_time, str):
                raise ValueError
            event_at = datetime.fromisoformat(raw_time.replace("Z", "+00:00"))
            if event_at.tzinfo is None or event_at.utcoffset() is None:
                raise ValueError
        except (ValueError, TypeError):
            errors.append("event_at: ISO 8601 with timezone required")
        operation = row.get("operation")
        if operation not in ("upsert", "delete"):
            errors.append("allowed_operation")
        name = row.get("name")
        if not isinstance(name, str) or not name.strip():
            errors.append("not_null: name")
        category = row.get("category")
        if not isinstance(category, str) or category.strip(" ").lower() not in {"electronics", "home", "stationery"}:
            errors.append("allowed_category")
        price = None
        try:
            value = row.get("price")
            if not isinstance(value, (str, int, float)) or isinstance(value, bool):
                raise ValueError
            price = Decimal(str(value))
            if not price.is_finite() or not Decimal("0") <= price <= Decimal("9999999999.99"):
                raise ValueError
            if price != price.quantize(Decimal("0.01")):
                raise ValueError
        except (InvalidOperation, ValueError):
            errors.append("price_range: finite numeric(12,2), >= 0 required")
        if errors:
            failures.append(f"row {index}: {', '.join(errors)}")
        else:
            clean.append({"event_id": event_id, "product_id": product_id, "event_at": event_at,
                          "operation": operation, "name": name.strip(" "),
                          "category": category.strip(" ").lower(), "price": price})
    # Check original rows as well: an invalid attribute must not hide a duplicate id.
    ids = Counter(row.get("event_id") for row in rows if isinstance(row.get("event_id"), str))
    if any(count > 1 for count in ids.values()):
        failures.append("unique_event_id: duplicate event_id in batch")
    times = Counter((r["product_id"], r["event_at"]) for r in clean)
    if any(count > 1 for count in times.values()):
        failures.append("unique_product_time: ambiguous order for product events")
    if failures:
        raise DataQualityError("Data quality failed:\n" + "\n".join(failures))
    return clean


def validate_raw(batch_id):
    checked_batch_id(batch_id)
    with connection() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT payload FROM raw.product_events WHERE batch_id = %s ORDER BY row_number", (batch_id,))
        rows = [r["payload"] for r in cur.fetchall()]
        if not rows:
            raise DataQualityError("Batch contains no raw rows")
        clean = normalize_rows(rows)
        for row in clean:
            cur.execute("SELECT event_id, product_id, event_at, operation, name, category, price "
                        "FROM ods.product_events WHERE event_id = %s", (row["event_id"],))
            old = cur.fetchone()
            if old and dict(old) != row:
                raise DataQualityError(f"immutable_event: conflicting event_id {row['event_id']}")
            cur.execute("SELECT event_id FROM ods.product_events WHERE product_id = %s AND event_at = %s "
                        "AND event_id <> %s", (row["product_id"], row["event_at"], row["event_id"]))
            if cur.fetchone():
                raise DataQualityError("unique_product_time: conflicting existing event")
    LOG.info("QUALITY PASS batch=%s rows=%s: unique_event_id, unique_product_time, not_null, "
             "price_range, allowed_category, allowed_operation, immutable_event", batch_id, len(rows))
    return batch_id


def build_ods(batch_id):
    checked_batch_id(batch_id)
    with tempfile.TemporaryDirectory(prefix="de2-dbt-") as target:
        command = [os.environ.get("DBT_BIN", "dbt"), "build", "--project-dir", str(ROOT / "dbt"),
                   "--profiles-dir", str(ROOT / "dbt"), "--target-path", target,
                   "--vars", json.dumps({"batch_id": batch_id}), "--no-use-colors"]
        # No shell expansion and no passwords in command arguments.
        result = subprocess.run(command, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        LOG.info("dbt build output:\n%s", result.stdout)
        if result.returncode:
            raise RuntimeError(f"dbt build failed, exit code {result.returncode}")
        results = json.loads((Path(target) / "run_results.json").read_text())
        LOG.info("dbt results: %s", json.dumps([
            {"node": r["unique_id"], "status": r["status"], "message": r.get("message")}
            for r in results["results"]]))
    return batch_id


def update_history(batch_id):
    checked_batch_id(batch_id)
    with connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(20261202)")
        cur.execute((ROOT / "sql/002_scd2.sql").read_text(encoding="utf-8"), {"batch_id": batch_id})
        LOG.info("SCD2 batch=%s: rebuilt %s versions for affected products", batch_id, cur.rowcount)
    return batch_id


def check_warehouse():
    with connection() as conn, conn.cursor() as cur:
        cur.execute((ROOT / "sql/003_quality.sql").read_text(encoding="utf-8"))
        checks = dict(cur.fetchall())
    LOG.info("Warehouse quality: %s", json.dumps(checks, sort_keys=True))
    if any(checks.values()):
        raise DataQualityError(f"Warehouse quality failed: {checks}")
    return checks


def mark_processed(batch_id):
    checked_batch_id(batch_id)
    with connection() as conn, conn.cursor() as cur:
        cur.execute("UPDATE meta.batches SET status = 'processed', processed_at = coalesce(processed_at, now()) "
                    "WHERE batch_id = %s", (batch_id,))
        if cur.rowcount != 1:
            raise RuntimeError("Missing batch in progress ledger")
    LOG.info("PROGRESS committed: batch=%s", batch_id)
