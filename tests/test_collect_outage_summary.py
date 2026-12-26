"""Offline tests for the county-only outage archive."""
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import collect_outage_summary as collector

NOW = datetime(2026, 12, 26, 16, 7, tzinfo=timezone.utc)


def feed(state, rows):
    return collector.validate_feed(state, {
        "data": {"state": state, "coverage": 0.9, "counties": [
            {"fips": fips, "name": name, "customers_out": count}
            for fips, name, count in rows
        ]},
        "meta": {"updated": "2026-12-26T16:00:00Z"},
    })


class OutageSummaryTests(unittest.TestCase):
    def test_scopes_and_shared_california_feed(self):
        self.assertEqual({r: len(p) for r, p in collector.COUNTY_POINTS.items()},
                         {"denver-boulder": 22, "dc-baltimore": 69, "bay-area": 10, "socal": 7})
        ca = feed("CA", [("06001", "Alameda", 12), ("06037", "Los Angeles", 9),
                         ("06085", "Santa Clara", 0), ("06067", "Sacramento", 300)])
        with tempfile.TemporaryDirectory() as tmp, patch.object(collector, "fetch_state", return_value=ca) as fetch:
            root = Path(tmp)
            self.assertTrue(collector.collect_outage_summary(root, NOW, ["bay-area", "socal"]))
            fetch.assert_called_once_with("CA")
            for region, total in [("bay-area", 12), ("socal", 9)]:
                directory = root / f"region-{region}" / collector.DATA_TYPE
                relative = "2026/12/26/20261226-1607UTC.json"
                data = json.loads((directory / relative).read_text())
                self.assertEqual(data["totalCustomers"], total)
                self.assertEqual(len(data["byCounty"]), 1)
                self.assertNotIn("outages", data)
                self.assertNotIn("areas", data)
                self.assertEqual(json.loads((directory / "index.json").read_text())["snapshots"], [relative])
                if region == "bay-area":
                    self.assertEqual(data["counties"][1]["customers"], 0)
                    self.assertIn("06013", data["archive"]["missingCountyFips"])
            # Same minute is immutable, even if the source values change.
            fetch.return_value = feed("CA", [("06001", "Alameda", 200), ("06037", "LA", 100)])
            self.assertTrue(collector.collect_outage_summary(root, NOW, ["bay-area"]))
            data = json.loads((root / "region-bay-area" / collector.DATA_TYPE /
                               "2026/12/26/20261226-1607UTC.json").read_text())
            self.assertEqual(data["totalCustomers"], 12)

    def test_dc_partial_state_and_distinct_labels(self):
        data = collector.build_snapshot("dc-baltimore", {
            "DE": feed("DE", [("10001", "Kent", 7)]),
            "MD": feed("MD", [("24029", "Kent", 11)]),
        }, NOW)
        self.assertEqual(data["totalCustomers"], 18)
        self.assertEqual([r["county"] for r in data["byCounty"]], ["Kent, MD", "Kent, DE"])
        self.assertEqual(data["countyTotalsUnavailableStates"], ["DC", "NJ", "PA", "VA", "WV"])
        self.assertTrue(data["archive"]["partial"])
        self.assertEqual(data["countyMarkers"]["features"][0]["properties"]["id"], "24029")

    def test_real_reported_zero_not_missing(self):
        data = collector.build_snapshot("denver-boulder", {
            "CO": feed("CO", [("08013", "Boulder", 0)]),
        }, NOW)
        self.assertEqual(data["totalCustomers"], 0)
        self.assertEqual(data["byCounty"], [])
        self.assertEqual(data["counties"][0]["customers"], 0)
        self.assertNotIn("08013", data["archive"]["missingCountyFips"])

    def test_empty_or_unrelated_feed_never_creates_zero_snapshot(self):
        for rows in ([], [("06067", "Sacramento", 9)]):
            with self.assertRaises(ValueError):
                collector.build_snapshot("bay-area", {"CA": feed("CA", rows)}, NOW)
        with tempfile.TemporaryDirectory() as tmp, patch.object(collector, "fetch_state", side_effect=OSError("offline")):
            self.assertFalse(collector.collect_outage_summary(Path(tmp), NOW, ["bay-area"]))
            self.assertEqual(list(Path(tmp).rglob("*.json")), [])

    def test_invalid_and_conflicting_counts(self):
        for value in (-1, None, True, 2.5, float("nan")):
            with self.assertRaises(ValueError):
                feed("CO", [("08013", "Boulder", value)])
        with self.assertRaises(ValueError):
            feed("CO", [("08013", "Boulder", 1), ("08013", "Boulder", 2)])


if __name__ == "__main__":
    unittest.main()
