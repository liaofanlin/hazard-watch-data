"""Regression tests for live-equivalent alert geometry and regional selection."""
from datetime import datetime, timezone, timedelta
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
from urllib.parse import urlparse, parse_qs

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import collect_data as c

NOW = datetime(2026, 12, 28, 18, 43, tzinfo=timezone.utc)
FORECAST = c.NWS + "/zones/forecast/MDZ014"
PUBLIC = c.NWS + "/zones/public/MDZ014"
FIRE = c.NWS + "/zones/fire/MDZ014"
COUNTY = c.NWS + "/zones/county/MDC005"


def box(x, y, w=.1, h=.1):
    return {"type": "Polygon", "coordinates": [
        [[x, y], [x+w, y], [x+w, y+h], [x, y+h], [x, y]]
    ]}


def alert(key, event="Wind Advisory", geom=None, urls=(), same=(), ugc=(), **props):
    return {"type": "Feature", "geometry": geom, "properties": {
        "id": key, "event": event, "affectedZones": list(urls),
        "geocode": {"SAME": list(same), "UGC": list(ugc)}, **props
    }}


def feeds(region, features):
    states = c.REGIONS[region][1]
    result = {state: ([], NOW.isoformat()) for state in states}
    result[states[0]] = (features, NOW.isoformat())
    return result


def archive(region, features, zones=None, gis=None, observed=NOW):
    return c.build_snapshot(region, feeds(region, features), zones or {}, NOW, gis, observed)


class AlertParityTests(unittest.TestCase):
    def test_native_and_zone_geometry_preserves_every_part(self):
        a, b = box(-77, 39), box(-76, 39)
        multi = {"type": "MultiPolygon", "coordinates": [a["coordinates"], b["coordinates"]]}
        snapshot = archive("dc-baltimore", [
            alert("native", geom=a, urls=[FORECAST]),
            alert("zones", urls=[FORECAST, FIRE, PUBLIC]),
        ], {FORECAST: multi, FIRE: b, PUBLIC: a}, {FIRE})
        features = snapshot["features"]
        self.assertEqual([f["properties"]["id"] for f in features], ["native", "zones"])
        self.assertEqual(features[0]["geometry"], a)
        self.assertEqual(features[0]["archive"]["geometrySource"], "nws-alert")
        self.assertEqual(features[1]["geometry"]["coordinates"],
                         [a["coordinates"], b["coordinates"], b["coordinates"], a["coordinates"]])
        self.assertEqual(features[1]["archive"]["gisZoneUrls"], [FIRE])
        self.assertFalse(snapshot["archive"]["geometryIncomplete"])

    def test_operational_gis_exact_ids_layers_and_multiple_records(self):
        a, b = box(-77, 39), box(-76, 39)
        def get_json(url):
            parsed = urlparse(url)
            self.assertEqual(parsed.netloc, "mapservices.weather.noaa.gov")
            self.assertEqual(parse_qs(parsed.query), {
                "where": ["state_zone IN ('MD014')"], "outFields": ["state_zone"],
                "returnGeometry": ["true"], "outSR": ["4326"], "f": ["geojson"]})
            self.assertIn(parsed.path.split("/")[-2], ["8", "9"])
            items = [a, b] if "/8/" in parsed.path else [b]
            return {"type": "FeatureCollection", "features": [
                {"properties": {"state_zone": "MD014"}, "geometry": g} for g in items
            ] + [{"properties": {"state_zone": "MD999"}, "geometry": a},
                 {"properties": {"state_zone": "MD014"}, "geometry": None}]}
        with patch.object(c, "get_json", side_effect=get_json) as request:
            result = c.gis_zone_fallback([FORECAST, PUBLIC, FIRE, COUNTY])
        self.assertEqual(request.call_count, 2)
        self.assertEqual(set(result), {FORECAST, PUBLIC, FIRE})
        self.assertEqual(result[FORECAST], result[PUBLIC])
        self.assertEqual(result[FORECAST]["coordinates"], [a["coordinates"], b["coordinates"]])
        self.assertEqual(result[FIRE], b)

    def test_gis_batches_are_limited_and_failed_batch_does_not_discard_others(self):
        urls = [c.NWS + f"/zones/forecast/MDZ{i:03}" for i in range(35)]
        def get_json(url):
            where = parse_qs(urlparse(url).query)["where"][0]
            if "MD000" in where:
                raise OSError("mocked failed batch")
            self.assertEqual(where, "state_zone IN ('MD032','MD033','MD034')")
            return {"type": "FeatureCollection", "features": [
                {"properties": {"state_zone": "MD034"}, "geometry": box(-77, 39)}]}
        with patch.object(c, "get_json", side_effect=get_json):
            result = c.gis_zone_fallback(urls)
        self.assertEqual(set(result), {urls[-1]})

    def test_dc_bay_bbox_and_ugc_fallback(self):
        for region, enclosing, outside, ugc in [
            ("dc-baltimore", box(-79, 37, 6, 4), box(-90, 39), "MDC005"),
            ("bay-area", box(-124, 36, 4, 4), box(-130, 39), "CAC001"),
        ]:
            with self.subTest(region=region):
                snapshot = archive(region, [
                    alert("enclosing", geom=enclosing),
                    alert("outside", geom=outside, ugc=[ugc]),
                    alert("incomplete", urls=[FORECAST], ugc=[ugc]),
                    alert("missing-unmatched", urls=[FIRE]),
                    alert("not-public", geom=enclosing, status="Test"),
                ])
                self.assertEqual([f["properties"]["id"] for f in snapshot["features"]], ["enclosing", "incomplete"])
                self.assertTrue(snapshot["archive"]["geometryIncomplete"])
                self.assertEqual(set(snapshot["archive"]["unresolvedZones"]), {FORECAST, FIRE})

    def test_socal_filters_water_county_vertices(self):
        inside = box(-118, 34)
        enclosing = box(-122, 31, 8, 6)
        features = [
            alert("water", "Flood Watch", inside, same=["006037"]),
            alert("wind", "Wind Advisory", inside, same=["006037"]),
            alert("outside-counties", "Flood Watch", inside, ugc=["CAC037"]),
            alert("enclosing-no-vertices", "Flood Watch", enclosing, same=["006037"]),
            alert("missing-county", "Flood Watch", urls=[FORECAST], same=["006037"]),
            alert("missing-unmatched", "Flood Watch", urls=[FIRE]),
        ]
        snapshot = archive("socal", features)
        self.assertEqual([f["properties"]["id"] for f in snapshot["features"]], ["water", "missing-county"])
        self.assertEqual(snapshot["archive"]["unresolvedZones"], [FORECAST])

    def test_colorado_event_filters(self):
        geom = box(-108, 38, 7, 4)
        events = ["Red Flag Warning", "Flood Watch", "Winter Storm Warning", "Tornado Watch",
                  "High Wind Warning", "Extreme Cold Warning", "Coastal Flood Warning", "Test Alert"]
        snapshot = archive("denver-boulder", [alert(e, e, geom) for e in events])
        self.assertEqual([f["properties"]["event"] for f in snapshot["features"]], events[:6])

    def test_state_dedup_uses_latest_and_preserves_order_then_expires(self):
        region = "dc-baltimore"
        geom = box(-77, 39)
        original = alert("a", geom=geom)
        modified = alert("a", geom=box(-76, 39))
        old = (NOW - timedelta(minutes=1)).isoformat()
        feed = feeds(region, [original, alert("b", geom=geom)])
        feed["PA"] = ([original, alert("b", geom=geom)], NOW.isoformat())
        feed["NJ"] = ([modified], old)
        feed["DE"] = ([alert("z", geom=geom, ends=(NOW + timedelta(seconds=5)).isoformat())], NOW.isoformat())
        snapshot = c.build_snapshot(region, feed, {}, NOW, evaluated_at=NOW + timedelta(seconds=10))
        self.assertEqual([f["properties"]["id"] for f in snapshot["features"]], ["a", "b"])
        self.assertEqual(snapshot["features"][0]["geometry"], geom)
        self.assertEqual(snapshot["features"][0]["archive"]["sourceStates"], ["PA", "NJ"])
        feed["NJ"] = ([modified], (NOW + timedelta(seconds=3)).isoformat())
        self.assertEqual(c.build_snapshot(region, feed, {}, NOW)["features"][0]["geometry"], modified["geometry"])

    def test_structural_validation_not_topological_repair(self):
        self.assertFalse(c.is_zone_geometry({"type": "Polygon", "coordinates": [[[0, 0], [1, 1], [0, 0]]]}))
        self.assertFalse(c.is_zone_geometry(box(181, 50)))
        self.assertFalse(c.is_zone_geometry({"type": "Polygon", "coordinates": None}))
        bowtie = {"type": "Polygon", "coordinates": [[[0, 0], [1, 1], [1, 0], [0, 1], [0, 0]]]}
        self.assertTrue(c.is_zone_geometry(bowtie))

if __name__ == "__main__":
    unittest.main()
