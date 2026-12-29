#!/usr/bin/env python3
"""Archive Hazard Watch data in UTC-timestamped snapshots (Python 3.10+)."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import math
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
NWS = "https://api.weather.gov"
# Same operational NWS reference map as hazard-watch/src/lib/api/nwsZoneGis.ts.
GIS_BASE = "https://mapservices.weather.noaa.gov/static/rest/services/nws_reference_maps/nws_reference_map/MapServer"
HEADERS = {
    "User-Agent": "Hazard Watch Data (https://github.com/liaofanlin/hazard-watch-data)",
    "Accept": "application/geo+json",
}
# Bounds (west, south, east, north), state feeds, and county SAME codes
# from hazard-watch/src/lib/region.ts. Match the live site's region filters.
REGIONS = {
    "denver-boulder": (
        (-107, 38.55, -102, 41.05), ("CO",),
        "008001 008005 008013 008014 008019 008031 008035 008039 008047 008049 008057 008059 008069 008073 008075 008087 008093 008095 008115 008117 008121 008123",
    ),
    "socal": (
        (-120.7, 32.5, -116.0, 35.1), ("CA",),
        "006083 006111 006037 006059 006065 006071 006073",
    ),
    "dc-baltimore": (
        (-78.1, 38.1, -73.9, 39.8), ("PA", "NJ", "DE", "MD", "DC", "VA", "WV"),
        "010001 010003 010005 011001 024003 024005 024009 024011 024013 024015 024017 024019 024021 024025 024027 024029 024031 024033 024035 024037 024039 024041 024043 024045 024047 024510 034001 034005 034007 034009 034011 034015 034029 034033 042001 042029 042055 042057 042071 042133 051013 051033 051043 051047 051057 051059 051061 051069 051099 051107 051109 051113 051137 051153 051157 051159 051177 051179 051187 051193 051510 051600 051610 051630 051683 051685 054003 054037 054065",
    ),
    "bay-area": (
        (-123.3, 36.9, -121.4, 38.8), ("CA",),
        "006001 006013 006041 006055 006075 006081 006085 006087 006095 006097",
    ),
}
STATE_FIPS = {"CA": "06", "PA": "42", "NJ": "34", "DE": "10",
              "MD": "24", "DC": "11", "VA": "51", "WV": "54"}
TEST_EVENTS = re.compile(
    r"^(test message|test alert|required weekly test|required monthly test|"
    r"national periodic test|practice/demo warning|exercise message)$", re.I
)

# Keep these rules in sync with hazard-watch/src/lib/api/nws.ts.
BBOX_REGIONS = {"denver-boulder", "dc-baltimore", "bay-area"}
UGC_REGIONS = {"dc-baltimore", "bay-area"}
WATER_EVENTS = re.compile(r"flood|hydrologic|coastal|surf|tsunami|surge|rain", re.I)
INLAND_FLOOD_EVENTS = re.compile(r"^(?:(?:flash |areal )?flood\b|hydrologic\b)", re.I)
COLORADO_WEATHER_EVENTS = [
    re.compile(pattern, re.I) for pattern in (
        r"^(?:red flag warning|fire weather watch)$",
        r"^(?:winter storm|winter weather|blizzard|snow squall|ice storm|freezing rain|blowing snow|heavy snow) (?:warning|watch|advisory)$",
        r"^(?:severe thunderstorm|tornado) (?:warning|watch)$",
        r"^(?:high wind|extreme wind|wind) (?:warning|watch|advisory)$",
        r"^(?:extreme heat|excessive heat|heat|extreme cold|cold weather|wind chill|hard freeze|freeze|frost) (?:warning|watch|advisory)$",
    )
]


def utc_now():
    return datetime.now(timezone.utc)


def get_json(url):
    parsed = urlparse(url)
    is_gis_query = (
        parsed.netloc == "mapservices.weather.noaa.gov"
        and parsed.path in {urlparse(GIS_BASE).path + f"/{layer}/query" for layer in (8, 9)}
    )
    if parsed.scheme != "https" or (parsed.netloc != "api.weather.gov" and not is_gis_query):
        raise ValueError(f"Unexpected NWS URL: {url}")
    for attempt in range(3):
        try:
            with urlopen(Request(url, headers=HEADERS), timeout=25) as response:
                return json.load(response)
        except HTTPError as exc:
            if exc.code < 500 or attempt == 2:
                raise
        except (OSError, ValueError):
            if attempt == 2:
                raise
        time.sleep(2 ** attempt)


def get_state(state):
    url = f"{NWS}/alerts/active?{urlencode({'area': state})}"
    features, seen = [], set()
    while url:
        if url in seen:
            raise ValueError(f"Repeated pagination URL for {state}")
        seen.add(url)
        feed = get_json(url)
        batch = feed.get("features")
        if not isinstance(batch, list) or any(
            not isinstance(f, dict) or not isinstance(f.get("properties"), dict)
            or not f["properties"].get("id") or not f["properties"].get("event")
            for f in batch
        ):
            raise ValueError(f"Invalid NWS feed for {state}")
        features.extend(batch)
        url = (feed.get("pagination") or {}).get("next")
    return features, utc_now().isoformat()


def is_public(feature):
    p = feature["properties"]
    status = (p.get("status") or "").strip().lower()
    return (not status or status == "actual") and not TEST_EVENTS.fullmatch(p["event"].strip())


def is_unexpired(feature, now):
    p = feature["properties"]
    ends = p.get("ends") if p.get("ends") is not None else p.get("expires")
    if ends:
        try:
            return datetime.fromisoformat(ends.replace("Z", "+00:00")) > now
        except (TypeError, ValueError):
            pass
    return True


def polygons(geometry):
    if not isinstance(geometry, dict):
        return []
    if geometry.get("type") == "Polygon":
        return [geometry.get("coordinates")]
    if geometry.get("type") == "MultiPolygon":
        return geometry.get("coordinates") or []
    return []


def is_zone_geometry(geometry):
    """Same structural checks as the live site; do not repair or simplify."""
    parts = polygons(geometry)
    def valid_point(point):
        return (isinstance(point, (list, tuple)) and len(point) >= 2
                and all(type(n) in (int, float) and math.isfinite(n) and abs(n) <= limit
                        for n, limit in zip(point[:2], (180, 90))))
    return (isinstance(parts, (list, tuple)) and bool(parts)
            and all(isinstance(part, (list, tuple)) and part
                    and all(isinstance(ring, (list, tuple)) and len(ring) >= 4
                            and all(valid_point(point) for point in ring)
                            for ring in part)
                    for part in parts))


def overlaps(geometry, bbox):
    west, south, east, north = bbox
    for polygon in polygons(geometry):
        if not polygon or not polygon[0]:
            continue
        lons, lats = zip(*[(point[0], point[1]) for point in polygon[0]])
        if min(lons) <= east and max(lons) >= west and min(lats) <= north and max(lats) >= south:
            return True
    return False


def touches_region(geometry, bbox):
    west, south, east, north = bbox
    return any(west <= point[0] <= east and south <= point[1] <= north
               for polygon in polygons(geometry) for ring in polygon for point in ring)


def county_matches(feature, fips, region):
    geocode = feature["properties"].get("geocode") or {}
    if set(geocode.get("SAME") or []) & fips:
        return True
    if region not in UGC_REGIONS:
        return False
    for code in geocode.get("UGC") or []:
        match = re.fullmatch(r"([A-Z]{2})C(\d{3})", code)
        if match and match[1] in STATE_FIPS and f"0{STATE_FIPS[match[1]]}{match[2]}" in fips:
            return True
    return False


def relevant_alerts(region, feeds):
    """Deduplicate by newest state fetch, then apply the live pre-geometry filters."""
    bbox, states, codes = REGIONS[region]
    fips = set(codes.split())
    by_id, source_states = {}, {}
    for state in states:
        features, fetched_at = feeds[state]
        for feature in features:
            alert_id = feature["properties"]["id"]
            sources = source_states.setdefault(alert_id, [])
            if state not in sources:
                sources.append(state)
            previous = by_id.get(alert_id)
            if previous is None or fetched_at >= previous[1]:
                by_id[alert_id] = (feature, fetched_at)

    relevant = []
    for alert_id, (feature, _) in by_id.items():
        if not is_public(feature):
            continue
        event = feature["properties"]["event"]
        geometry = feature.get("geometry")
        if region in UGC_REGIONS:
            keep = not is_zone_geometry(geometry) or overlaps(geometry, bbox)
        elif region == "socal":
            keep = county_matches(feature, fips, region) and WATER_EVENTS.search(event)
        else:
            keep = INLAND_FLOOD_EVENTS.search(event) or any(
                pattern.search(event) for pattern in COLORADO_WEATHER_EVENTS)
        if keep:
            relevant.append((feature, source_states[alert_id]))
    return relevant


def fetch_many(keys, getter, workers=4):
    """Return successful values and explicitly log failures."""
    values, errors = {}, {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {key: pool.submit(getter, key) for key in keys}
        for key, future in futures.items():
            try:
                values[key] = future.result()
            except Exception as exc:
                errors[key] = str(exc)
                print(f"WARNING: {key}: {exc}", file=sys.stderr)
    return values, errors


def get_zone(url):
    geometry = get_json(url).get("geometry")
    if not is_zone_geometry(geometry):
        raise ValueError("No valid polygon geometry in zone response")
    return geometry


def gis_zone_key(url):
    match = re.fullmatch(r"https://api\.weather\.gov/zones/(forecast|public|fire)/([A-Z]{2})Z(\d{3})", url)
    return (9 if match[1] == "fire" else 8, match[2] + match[3]) if match else None


def gis_zone_query(layer, ids):
    if layer not in (8, 9) or not 1 <= len(ids) <= 32 or any(
        not re.fullmatch(r"[A-Z]{2}\d{3}", zone_id) for zone_id in ids
    ):
        raise ValueError("Invalid NWS GIS zone query")
    params = {
        "where": "state_zone IN (" + ",".join("'" + zone_id + "'" for zone_id in ids) + ")",
        "outFields": "state_zone",
        "returnGeometry": "true",
        "outSR": "4326",
        "f": "geojson",
    }
    return f"{GIS_BASE}/{layer}/query?{urlencode(params)}"


def read_gis_zone_response(feed, ids):
    if not isinstance(feed, dict) or feed.get("type") != "FeatureCollection" or not isinstance(feed.get("features"), list):
        raise ValueError("Invalid NWS GIS zone response")
    result = {}
    for feature in feed["features"]:
        zone_id = (feature.get("properties") or {}).get("state_zone")
        geometry = feature.get("geometry")
        if zone_id not in ids or not is_zone_geometry(geometry):
            continue
        if zone_id in result:
            geometry = {"type": "MultiPolygon", "coordinates": [
                *polygons(result[zone_id]), *polygons(geometry)]}
        result[zone_id] = geometry
    return result


def gis_zone_fallback(urls):
    """Match live forecast/public (8) and fire (9) exact zones, in batches of 32."""
    by_layer = {}
    for url in urls:
        key = gis_zone_key(url)
        if key:
            layer, zone_id = key
            by_layer.setdefault(layer, {}).setdefault(zone_id, []).append(url)
    batches = []
    for layer, by_id in by_layer.items():
        ids = sorted(by_id)
        for i in range(0, len(ids), 32):
            batches.append((layer, tuple(ids[i:i + 32])))

    def fetch_batch(batch):
        layer, ids = batch
        return read_gis_zone_response(get_json(gis_zone_query(layer, ids)), ids)

    results, _ = fetch_many(batches, fetch_batch, workers=2)
    recovered = {}
    for (layer, _), result in results.items():
        for zone_id, geometry in result.items():
            for url in by_layer[layer][zone_id]:
                recovered[url] = geometry
    return recovered


def build_snapshot(region, feeds, zones, now, gis_zones=None, evaluated_at=None):
    gis_zones = gis_zones or set()
    evaluated_at = evaluated_at or now
    bbox, states, codes = REGIONS[region]
    fips = set(codes.split())
    matched, unresolved = [], set()
    for feature, sources in relevant_alerts(region, feeds):
        alert_id = feature["properties"]["id"]
        native = is_zone_geometry(feature.get("geometry"))
        geometry = feature.get("geometry") if native else None
        county = county_matches(feature, fips, region)
        gis_used = []
        incomplete = False
        if not native:
            urls = feature["properties"].get("affectedZones") or []
            missing = [url for url in urls if not is_zone_geometry(zones.get(url))]
            incomplete = bool(missing) or not urls
            gis_used = sorted({url for url in urls if url in gis_zones and is_zone_geometry(zones.get(url))})
            # Match live mergeZones: preserve every part in affectedZones order.
            merged = [p for url in urls if is_zone_geometry(zones.get(url)) for p in polygons(zones[url])]
            geometry = {"type": "MultiPolygon", "coordinates": merged} if merged else None
            if incomplete and (county or region in BBOX_REGIONS):
                unresolved.update(missing if urls else [f"alert:{alert_id}"])
        visible = geometry and (overlaps(geometry, bbox) if region in BBOX_REGIONS else touches_region(geometry, bbox))
        if (visible or (county and (incomplete or not geometry))) and is_unexpired(feature, evaluated_at):
            matched.append({
                **feature,
                "geometry": geometry,
                "archive": {
                    "geometrySource": "nws-alert" if native else
                                      "nws-zones-gis" if gis_used else
                                      "nws-zones" if geometry else "unavailable",
                    **({"gisZoneUrls": gis_used, "gisZoneDataset": "nws-reference-map",
                        "gisZoneDatasetUrl": GIS_BASE} if gis_used else {}),
                    "geometryIncomplete": incomplete,
                    "sourceStates": sources,
                },
            })
    return {
        "type": "FeatureCollection",
        "features": matched,
        "archive": {
            "schemaVersion": 1,
            "dataType": "alerts",
            "region": region,
            "snapshotHour": now.strftime("%Y-%m-%dT%H:00:00Z"),
            "collectedAt": now.isoformat(),
            "alertEvaluatedAt": evaluated_at.isoformat(),
            "source": f"{NWS}/alerts/active",
            "stateFetchedAt": {state: feeds[state][1] for state in states},
            "bbox": list(bbox),
            "geometryIncomplete": bool(unresolved),
            "unresolvedZones": sorted(unresolved),
        },
    }


def save_snapshot(root, region, data_type, now, payload):
    path = root / f"region-{region}" / data_type / now.strftime("%Y/%m/%d/%Y%m%d-%H%MUTC.json")
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        # Keep the first complete observation for the minute. A later complete
        # observation may repair an incomplete snapshot from the same minute.
        old = json.loads(path.read_text(encoding="utf-8"))
        if not old["archive"]["geometryIncomplete"] or payload["archive"]["geometryIncomplete"]:
            print(f"Already archived: {path}")
            return
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
    tmp.replace(path)
    print(f"Saved {path} ({len(payload['features'])} alerts)")


def update_alert_index(root, regions):
    """Publish available snapshot paths, including existing historical files."""
    for region in regions:
        directory = root / f"region-{region}" / "alerts"
        if not directory.exists():
            continue
        paths = []
        for path in directory.glob("*/*/*/*UTC.json"):
            relative = path.relative_to(directory).as_posix()
            try:
                stamp = datetime.strptime(path.name, "%Y%m%d-%H%MUTC.json")
            except ValueError:
                continue
            if relative == stamp.strftime("%Y/%m/%d/%Y%m%d-%H%MUTC.json"):
                paths.append(relative)
        payload = json.dumps({"schemaVersion": 1, "snapshots": sorted(paths)}, separators=(",", ":")) + "\n"
        index = directory / "index.json"
        if index.exists() and index.read_text(encoding="utf-8") == payload:
            continue
        tmp = index.with_suffix(".tmp")
        tmp.write_text(payload, encoding="utf-8")
        tmp.replace(index)
        print(f"Indexed {len(paths)} snapshots: {index}")


def collect_alerts(root, now, regions):
    states = sorted({state for region in regions for state in REGIONS[region][1]})
    feeds, errors = fetch_many(states, get_state)
    eligible = [region for region in regions if all(state in feeds for state in REGIONS[region][1])]
    evaluated_at = utc_now()
    # Only resolve zone URLs relevant under the same filters as the live site.
    # Shared California feed and shared zone URLs are fetched once per run.
    urls = list(dict.fromkeys(
        url for region in eligible
        for feature, _ in relevant_alerts(region, feeds)
        if not is_zone_geometry(feature.get("geometry"))
        for url in feature["properties"].get("affectedZones") or []
    ))
    zones, zone_errors = fetch_many(urls, get_zone, workers=6)
    gis = gis_zone_fallback(zone_errors) if zone_errors else {}
    zones.update(gis)
    if gis:
        print(f"Recovered {len(gis)} zone geometries from operational NWS GIS")
    failed = bool(errors)
    for region in regions:
        if region not in eligible:
            print(f"Skipping {region}: incomplete state feeds", file=sys.stderr)
            continue
        payload = build_snapshot(region, feeds, zones, now, set(gis), evaluated_at)
        save_snapshot(root, region, "alerts", now, payload)
        if payload["archive"]["geometryIncomplete"]:
            # Preserve the quality flag but do not fail a saved snapshot solely
            # because one or more polygons are missing.
            print(f"::warning::{region}: incomplete zone geometry", file=sys.stderr)
    return not failed


# Register additional collectors here (e.g. power-outages, wildfires).
from collect_gauges import collect_gauges
from collect_outage_summary import collect_outage_summary, DATA_TYPE, update_index as update_outage_index

# Fetch the fast outage snapshot first, before potentially slow gauge enrichment.
COLLECTORS = {DATA_TYPE: collect_outage_summary, "alerts": collect_alerts, "gauges": collect_gauges}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--types", nargs="+", choices=COLLECTORS, default=list(COLLECTORS))
    parser.add_argument("--regions", nargs="+", choices=REGIONS, default=list(REGIONS))
    parser.add_argument("--output-dir", type=Path, default=ROOT)
    parser.add_argument("--index-only", action="store_true", help="Refresh indexes without collecting data")
    args = parser.parse_args()
    if args.index_only:
        update_alert_index(args.output_dir, args.regions)
        for region in args.regions:
            directory = args.output_dir / f"region-{region}" / DATA_TYPE
            if directory.exists():
                update_outage_index(directory)
        return 0
    now = utc_now()
    ok = True
    for data_type in dict.fromkeys(args.types):
        try:
            ok = COLLECTORS[data_type](args.output_dir, now, list(dict.fromkeys(args.regions))) and ok
        except Exception as exc:
            print(f"ERROR collecting {data_type}: {exc}", file=sys.stderr)
            ok = False
    if "alerts" in args.types:
        update_alert_index(args.output_dir, args.regions)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
