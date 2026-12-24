#!/usr/bin/env python3
"""Archive Hazard Watch data in UTC-timestamped snapshots (Python 3.10+, stdlib only)."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
NWS = "https://api.weather.gov"
HEADERS = {
    "User-Agent": "Hazard Watch Data (https://github.com/liaofanlin/hazard-watch-data)",
    "Accept": "application/geo+json",
}
# Bounds (west, south, east, north), state feeds, and county SAME codes
# from hazard-watch/src/lib/region.ts. Archive all public event types.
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
STATE_FIPS = {"CA": "06", "CO": "08", "PA": "42", "NJ": "34", "DE": "10",
              "MD": "24", "DC": "11", "VA": "51", "WV": "54"}
TEST_EVENTS = re.compile(
    r"^(test message|test alert|required weekly test|required monthly test|"
    r"national periodic test|practice/demo warning|exercise message)$", re.I
)


def utc_now():
    return datetime.now(timezone.utc)


def get_json(url):
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.netloc != "api.weather.gov":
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
    ends = p.get("ends") or p.get("expires")
    if ends:
        try:
            return datetime.fromisoformat(ends.replace("Z", "+00:00")) > now
        except (TypeError, ValueError):
            pass
    return True


def polygons(geometry):
    if not geometry:
        return []
    if geometry.get("type") == "Polygon":
        return [geometry["coordinates"]]
    if geometry.get("type") == "MultiPolygon":
        return geometry["coordinates"]
    return []


def overlaps(geometry, bbox):
    west, south, east, north = bbox
    for polygon in polygons(geometry):
        if not polygon or not polygon[0]:
            continue
        lons, lats = zip(*[(point[0], point[1]) for point in polygon[0]])
        if min(lons) <= east and max(lons) >= west and min(lats) <= north and max(lats) >= south:
            return True
    return False


def county_matches(feature, fips):
    geocode = feature["properties"].get("geocode") or {}
    if set(geocode.get("SAME") or []) & fips:
        return True
    for code in geocode.get("UGC") or []:
        match = re.fullmatch(r"([A-Z]{2})C(\d{3})", code)
        if match and match[1] in STATE_FIPS and f"0{STATE_FIPS[match[1]]}{match[2]}" in fips:
            return True
    return False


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
    if not polygons(geometry):
        raise ValueError("No polygon geometry in zone response")
    return geometry


def build_snapshot(region, feeds, zones, now):
    bbox, states, codes = REGIONS[region]
    fips = set(codes.split())
    # Deduplicate alerts issued for multiple states.
    by_id, source_states = {}, {}
    for state in states:
        for feature in feeds[state][0]:
            p = feature["properties"]
            if is_public(feature) and is_unexpired(feature, now):
                by_id[p["id"]] = feature
                source_states.setdefault(p["id"], set()).add(state)

    matched, unresolved = [], set()
    for alert_id, feature in sorted(by_id.items()):
        geometry = feature.get("geometry")
        county = county_matches(feature, fips)
        missing = []
        if not polygons(geometry):
            urls = feature["properties"].get("affectedZones") or []
            missing = [url for url in urls if url not in zones]
            merged = [p for url in urls if url in zones for p in polygons(zones[url])]
            geometry = {"type": "MultiPolygon", "coordinates": merged} if merged else None
            # A failed zone could potentially intersect this region. Flag uncertainty
            # even when the available pieces do not intersect.
            unresolved.update(missing)
            if not urls and county:
                unresolved.add(f"alert:{alert_id}")
        incomplete = bool(missing) or (not geometry and county)
        if overlaps(geometry, bbox) or (county and (incomplete or not geometry)):
            matched.append({
                **feature,
                "geometry": geometry,
                "archive": {
                    "geometrySource": "nws-alert" if polygons(feature.get("geometry")) else
                                      "nws-zones" if geometry else "unavailable",
                    "geometryIncomplete": incomplete,
                    "sourceStates": sorted(source_states[alert_id]),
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
            "source": f"{NWS}/alerts/active",
            "stateFetchedAt": {state: feeds[state][1] for state in states},
            "bbox": list(bbox),
            "geometryIncomplete": bool(unresolved),
            "unresolvedZones": sorted(unresolved),
        },
    }


def save_snapshot(root, region, data_type, now, payload):
    path = root / region / data_type / now.strftime("%Y/%m/%d/%Y%m%d-%H%MUTC.json")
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


def collect_alerts(root, now, regions):
    states = sorted({state for region in regions for state in REGIONS[region][1]})
    feeds, errors = fetch_many(states, get_state)
    eligible = [region for region in regions if all(state in feeds for state in REGIONS[region][1])]
    # Shared California feed and shared zone URLs are fetched only once per run.
    urls = sorted({
        url for state in {s for r in eligible for s in REGIONS[r][1]}
        for feature in feeds[state][0]
        if is_public(feature) and is_unexpired(feature, now) and not polygons(feature.get("geometry"))
        for url in feature["properties"].get("affectedZones") or []
    })
    zones, _ = fetch_many(urls, get_zone, workers=6)
    failed = bool(errors)
    for region in regions:
        if region not in eligible:
            print(f"Skipping {region}: incomplete state feeds", file=sys.stderr)
            continue
        payload = build_snapshot(region, feeds, zones, now)
        save_snapshot(root, region, "alerts", now, payload)
        if payload["archive"]["geometryIncomplete"]:
            print(f"WARNING: {region}: incomplete zone geometry", file=sys.stderr)
            failed = True
    return not failed


# Register additional collectors here (e.g. power-outages, wildfires).
COLLECTORS = {"alerts": collect_alerts}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--types", nargs="+", choices=COLLECTORS, default=list(COLLECTORS))
    parser.add_argument("--regions", nargs="+", choices=REGIONS, default=list(REGIONS))
    parser.add_argument("--output-dir", type=Path, default=ROOT)
    args = parser.parse_args()
    now = utc_now()
    ok = True
    for data_type in dict.fromkeys(args.types):
        try:
            ok = COLLECTORS[data_type](args.output_dir, now, list(dict.fromkeys(args.regions))) and ok
        except Exception as exc:
            print(f"ERROR collecting {data_type}: {exc}", file=sys.stderr)
            ok = False
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
