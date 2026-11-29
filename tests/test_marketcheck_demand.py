import json
import tempfile
import unittest
from pathlib import Path

from marketcheck_demand import (
    ACTIVE_PATH,
    INCENTIVE_PATH,
    MDS_PATH,
    Extractor,
    normalize_powertrain,
    resolve_environment,
    validate_environment_key,
)


class FakeClient:
    def __init__(self):
        self.network_calls = 0
        self.quota_remaining = 499

    def request(self, path, params):
        self.network_calls += 1
        if path == ACTIVE_PATH and params.get("facets"):
            return {"facets": {"engine": [{"term": "5.7L HEMI V8", "count": 50}, {"term": "3.0L Hurricane I6", "count": 40}]}}, "facet-hash"
        if path == ACTIVE_PATH:
            return {
                "num_found": 100,
                "stats": {
                    "price": {"count": 90, "mean": 40000},
                    "msrp": {"count": 95, "mean": 42000},
                },
            }, "active-hash"
        if path == MDS_PATH:
            return {"mds": 45, "total_active_cars_for_ymmt": 100, "total_cars_sold_in_last_45_days": 100}, "mds-hash"
        if path == INCENTIVE_PATH:
            if params["start"] != "0":
                return {"num_found": 1, "listings": []}, "incentive-page"
            return {
                "num_found": 1,
                "listings": [{
                    "id": "offer-1",
                    "base_sha": "base-1",
                    "offer": {
                        "offer_type": "finance",
                        "oem_program_name": "Test APR",
                        "valid_from": "11/01/2026",
                        "valid_through": "11/30/2026",
                        "amounts": [{"apr": 1.9, "term": 36, "term_unit": "month"}],
                        "vehicles": [{"year": 2026, "trim": "Sport"}],
                    },
                    "msa_code": "123",
                    "state": "MI",
                }],
            }, "incentive-hash"
        raise AssertionError(path)


class ExtractorTests(unittest.TestCase):
    def setUp(self):
        self.config = {
            "quality": {"min_active_inventory": 30, "min_price_count": 30, "min_msrp_count": 30},
            "quota": {"incentive_max_pages": 3},
            "powertrain": {"enabled_nameplates": ["Ram 1500"], "max_engine_groups_per_nameplate": 4},
        }
        self.target = {
            "brand": "RAM",
            "nameplate": "Ram 1500",
            "resolved_make": "RAM",
            "resolved_model": "1500",
        }

    def test_powertrain_normalization(self):
        self.assertEqual(normalize_powertrain("5.7L HEMI V8"), "HEMI")
        self.assertEqual(normalize_powertrain("3.0L Hurricane I6"), "HURRICANE")
        self.assertEqual(normalize_powertrain("3.0L EcoDiesel V6"), "DIESEL")

    def test_sandbox_environment_requires_test_key(self):
        environment, base_url = resolve_environment("sandbox")
        self.assertEqual(environment, "sandbox")
        self.assertEqual(base_url, "https://api.sandbox.marketcheck.com")
        validate_environment_key("mc_test_example", environment)
        with self.assertRaises(ValueError):
            validate_environment_key("mc_live_example", environment)

    def test_metric_formula_and_simplified_columns(self):
        client = FakeClient()
        with tempfile.TemporaryDirectory() as directory:
            extractor = Extractor(client, self.config, Path(directory))
            row = extractor._metric_record(self.target)
        self.assertEqual(row["active_inventory"], 100)
        self.assertEqual(row["sold_last_45_days"], 100)
        self.assertEqual(row["implied_daily_sales"], 100 / 45)
        self.assertEqual(row["implied_monthly_sales"], (100 / 45) * 30)
        self.assertAlmostEqual(row["implied_discount_pct"], (2000 / 42000) * 100)
        self.assertEqual(row["active_sample_count"], 100)
        self.assertEqual(row["price_sample_count"], 90)
        self.assertEqual(row["msrp_sample_count"], 95)
        self.assertNotIn("market", row)
        self.assertNotIn("source_request_hash", row)

    def test_incentive_is_compact_and_converts_terms(self):
        client = FakeClient()
        with tempfile.TemporaryDirectory() as directory:
            extractor = Extractor(client, self.config, Path(directory))
            rows = extractor._incentive_rows(self.target)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["term_months"], 36)
        self.assertEqual(rows[0]["msa_count"], 1)
        self.assertEqual(rows[0]["states"], "MI")
        self.assertNotIn("base_sha", rows[0])
        self.assertNotIn("source", rows[0])


if __name__ == "__main__":
    unittest.main()
