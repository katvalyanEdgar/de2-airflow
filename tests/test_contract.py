"""Boundary cases that protect incremental keys and business-time ordering."""
import copy
import json
from pathlib import Path
import unittest

from src.pipeline import DataQualityError, checked_batch_id, normalize_rows

ROOT = Path(__file__).resolve().parents[1]


class SourceContractTests(unittest.TestCase):
    def setUp(self):
        self.row = json.loads((ROOT / "sample_data/batch_001.json").read_text())[0]

    def test_bad_sample_reports_multiple_independent_rules(self):
        rows = json.loads((ROOT / "sample_data/batch_bad.json").read_text())
        with self.assertRaises(DataQualityError) as caught:
            normalize_rows(rows)
        for rule in ("unique_event_id", "not_null", "price_range", "allowed_category"):
            self.assertIn(rule, str(caught.exception))

    def test_ambiguous_business_time_is_rejected(self):
        other = copy.deepcopy(self.row)
        other["event_id"] = "different_event"
        # Same instant expressed with another timezone is still a conflict.
        other["event_at"] = "2026-01-01T12:00:00+03:00"
        with self.assertRaisesRegex(DataQualityError, "unique_product_time"):
            normalize_rows([self.row, other])

    def test_price_cannot_be_rounded_silently(self):
        for bad in ("NaN", "Infinity", "-0.01", "0.001", "10000000000.00", True):
            with self.subTest(value=bad):
                self.row["price"] = bad
                with self.assertRaisesRegex(DataQualityError, "price_range"):
                    normalize_rows([self.row])

    def test_timezone_is_required(self):
        self.row["event_at"] = "2026-01-01T09:00:00"
        with self.assertRaisesRegex(DataQualityError, "timezone"):
            normalize_rows([self.row])

    def test_normalization_matches_postgres_btrim(self):
        self.row["name"] = "  \tKeyboard\t  "
        self.assertEqual(normalize_rows([self.row])[0]["name"], "\tKeyboard\t")
        self.row["category"] = "\thome"
        with self.assertRaisesRegex(DataQualityError, "allowed_category"):
            normalize_rows([self.row])

    def test_source_order_does_not_exclude_late_events(self):
        rows = json.loads((ROOT / "sample_data/batch_002.json").read_text())
        clean = normalize_rows(rows)
        self.assertEqual(len(clean), 4)
        self.assertLess(clean[2]["event_at"], clean[0]["event_at"])

    def test_batch_id_cannot_escape_source_directory_or_sql_literal(self):
        for value in ("../secret", "foo' or 1=1 --", "a/b", "", None):
            with self.subTest(value=value), self.assertRaises(ValueError):
                checked_batch_id(value)


if __name__ == "__main__":
    unittest.main()
