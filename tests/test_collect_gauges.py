"""Offline tests for the hydrograph archive format."""
from datetime import datetime, timezone
from pathlib import Path
import hashlib
import json
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import collect_gauges as collector

NOW = datetime(2026, 12, 25, 19, 55, tzinfo=timezone.utc)
GAUGE = {"lid": "TEST", "name": "Test Gauge", "latitude": 37.5, "longitude": -122.4,
         "status": {"observed": {"primary": 76.4, "primaryUnit": "ft", "floodCategory": "no_flooding",
                                 "validTime": "2026-12-25T18:30:00Z"},
                    "forecast": {"primary": 84.46, "floodCategory": "minor",
                                 "validTime": "2026-12-30T12:00:00Z"}}}
META = {"flood": {"stageUnits": "ft", "categories": {
    "action": {"stage": 82}, "minor": {"stage": 84}, "moderate": {"stage": 85}, "major": {"stage": 89}}}}
FLOW = {"observed": {"primaryUnits": "ft", "data": [
    {"validTime": "2026-12-21T23:00:00Z", "primary": 70},
    {"validTime": "2026-12-22T06:00:00Z", "primary": 74},  # cutoff day, excluded in chart
    {"validTime": "2026-12-22T20:00:00Z", "primary": 75},
    {"validTime": "2026-12-25T18:30:00Z", "primary": 76.4},
    {"validTime": "2026-12-25T19:30:00Z", "primary": 76.36},
    {"validTime": "2026-12-25T20:00:00Z", "primary": 77},  # after selected snapshot
    {"validTime": "invalid", "primary": 80},
    {"validTime": "2026-12-25T18:00:00Z", "primary": -9999},
]}, "forecast": {"primaryUnits": "ft", "issuedTime": "2026-12-25T16:10:00Z", "data": [
    {"validTime": "2026-12-26T12:00:00Z", "primary": 78},
    {"validTime": "2026-12-30T12:00:00Z", "primary": 84.46},
]}}


def fake_fetch(url, timeout=50):
    if url.endswith("/stageflow"):
        return FLOW
    if "/gauges?" in url:
        return {"gauges": [GAUGE]}
    return META


class HydrographTest(unittest.TestCase):
    def test_capture_and_deduplicate(self):
        with patch.object(collector, "fetch_json", side_effect=fake_fetch) as fetch:
            summary, detail = collector.enrich(GAUGE, NOW)
            self.assertEqual(fetch.call_count, 2)
        self.assertEqual(summary["category"], "minor")
        self.assertEqual(detail["forecastIssued"], FLOW["forecast"]["issuedTime"])
        self.assertEqual(len(detail["observed"]), 4)
        self.assertEqual(len(detail["forecast"]), 2)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            first = collector.archive_detail(path, detail)
            second = collector.archive_detail(path, detail)
            self.assertEqual(first, second)
            self.assertEqual(len(list(path.rglob("*.json"))), 3)
            for digest in first["observedChunks"] + [first["forecastChunk"]]:
                data = (path / "series" / digest[:2] / (digest + ".json")).read_bytes()
                self.assertEqual(hashlib.sha256(data).hexdigest(), digest)
                self.assertIsInstance(json.loads(data), list)

    def test_gauge_without_flood_thresholds_still_has_series(self):
        gauge = json.loads(json.dumps(GAUGE))
        gauge["status"]["observed"]["floodCategory"] = "not_defined"
        with patch.object(collector, "fetch_json", side_effect=fake_fetch) as fetch:
            summary, detail = collector.enrich(gauge, NOW)
        self.assertEqual(fetch.call_count, 1)
        self.assertIsNone(summary["thresholds"])
        self.assertTrue(detail["observed"])

    def test_newer_forecast_not_substituted(self):
        newer = json.loads(json.dumps(FLOW))
        newer["forecast"]["issuedTime"] = "2026-12-25T20:15:00Z"
        with patch.object(collector, "fetch_json", side_effect=[META, newer]):
            _, detail = collector.enrich(GAUGE, NOW)
        self.assertTrue(detail["forecastAfterSnapshot"])
        self.assertEqual(detail["forecast"], [])

    def test_failed_stageflow_keeps_summary(self):
        with patch.object(collector, "fetch_json", side_effect=[META, OSError("test outage")]):
            summary, detail = collector.enrich(GAUGE, NOW)
        self.assertIsNone(detail)
        self.assertEqual(summary["observed"]["stage"], 76.4)

    def test_existing_snapshot_not_overwritten(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "region-bay-area/gauges/2026/12/25/20261225-1955UTC.json"
            path.parent.mkdir(parents=True)
            path.write_text('{"old":true}\n')
            with patch.object(collector, "fetch_json", side_effect=fake_fetch) as fetch:
                self.assertTrue(collector.collect_gauges(root, NOW, ["bay-area"]))
            self.assertEqual(fetch.call_count, 1)
            self.assertEqual(path.read_text(), '{"old":true}\n')


if __name__ == "__main__":
    unittest.main()
