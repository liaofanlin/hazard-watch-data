#!/usr/bin/env python3
"""Archive only the Power Out Map county summary used by Hazard Watch."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import math
import sys
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from collect_gauges import atomic_json, update_index

SOURCE = "https://poweroutmap.com/api/v1/outages/states"
DATA_TYPE = "power-outage-summary"
STATE_BY_FIPS = {"06": "CA", "08": "CO", "10": "DE", "11": "DC", "24": "MD",
                 "34": "NJ", "42": "PA", "51": "VA", "54": "WV"}

# Exact county scopes and representative map points from hazard-watch:
# src/lib/api/colorado.ts, outages.ts, phiSummaryCounties.ts.
# These points are county labels, never incident locations.
COUNTY_POINTS = {
    "denver-boulder": {
        "08001": [-104.806,39.986],
        "08005": [-104.754,39.614],
        "08013": [-105.29,40.036],
        "08014": [-105.07,39.933],
        "08031": [-104.972,39.737],
        "08059": [-105.228,39.704],
        "08019": [-105.51,39.71],
        "08035": [-104.86,39.37],
        "08039": [-104.46,39.35],
        "08047": [-105.51,39.8],
        "08049": [-106.11,40.06],
        "08057": [-106.28,40.73],
        "08069": [-105.08,40.59],
        "08073": [-103.54,39.14],
        "08075": [-103.21,40.63],
        "08087": [-103.8,40.25],
        "08093": [-105.99,39.22],
        "08095": [-102.31,40.58],
        "08115": [-102.26,40.99],
        "08117": [-106.04,39.48],
        "08121": [-103.21,40.16],
        "08123": [-104.71,40.42],
    },
    "dc-baltimore": {
        "10001": [-75.502982,39.097088],
        "10003": [-75.644132,39.575915],
        "10005": [-75.337024,38.673227],
        "11001": [-77.016524,38.904243],
        "24003": [-76.560894,38.991617],
        "24005": [-76.616569,39.443167],
        "24009": [-76.529762,38.522719],
        "24011": [-75.831662,38.871531],
        "24013": [-77.01533,39.563328],
        "24015": [-75.941585,39.562354],
        "24017": [-77.015428,38.472854],
        "24019": [-76.047433,38.429196],
        "24021": [-77.397636,39.470176],
        "24025": [-76.299789,39.537429],
        "24027": [-76.924406,39.252264],
        "24029": [-76.125986,39.241279],
        "24031": [-77.203063,39.137381],
        "24033": [-76.848188,38.829278],
        "24035": [-76.085841,39.047013],
        "24037": [-76.534487,38.223077],
        "24039": [-75.79863,38.106893],
        "24041": [-76.178476,38.748349],
        "24043": [-77.814671,39.603621],
        "24045": [-75.632086,38.367369],
        "24047": [-75.309931,38.222133],
        "24510": [-76.610476,39.300032],
        "34001": [-74.633759,39.469355],
        "34005": [-74.6511,39.791035],
        "34007": [-74.881032,39.730758],
        "34009": [-74.846354,39.085841],
        "34011": [-75.121628,39.328434],
        "34015": [-75.145681,39.722875],
        "34029": [-74.216525,39.798392],
        "34033": [-75.357356,39.573828],
        "42001": [-77.231487,39.799604],
        "42029": [-75.954801,39.723053],
        "42055": [-77.778938,39.722772],
        "42057": [-78.064531,39.799614],
        "42071": [-76.171695,39.796485],
        "42133": [-76.61905,39.725242],
        "51013": [-77.100703,38.878337],
        "51033": [-77.301076,38.126458],
        "51043": [-77.990748,39.115307],
        "51047": [-77.956476,38.48593],
        "51057": [-77.088603,38.100303],
        "51059": [-77.273252,38.82952],
        "51061": [-77.8215,38.744096],
        "51069": [-78.06681,39.264208],
        "51099": [-77.162638,38.277179],
        "51107": [-77.638898,39.0812],
        "51109": [-77.978665,38.10026],
        "51113": [-78.092348,38.330383],
        "51137": [-78.011092,38.249326],
        "51153": [-77.479579,38.701119],
        "51157": [-78.01977,38.69315],
        "51159": [-76.884319,38.100121],
        "51177": [-77.657226,38.182431],
        "51179": [-77.458048,38.423084],
        "51187": [-78.052461,38.97985],
        "51193": [-76.803933,38.109311],
        "51510": [-77.08367,38.819251],
        "51600": [-77.299025,38.853183],
        "51610": [-77.175603,38.884722],
        "51630": [-77.486658,38.299272],
        "51683": [-77.482633,38.746808],
        "51685": [-77.442323,38.769398],
        "54003": [-78.037753,39.447938],
        "54037": [-77.86322,39.307398],
        "54065": [-78.061861,39.621533],
    },
    "bay-area": {
        "06001": [-122.27,37.8],
        "06013": [-122.13,38.02],
        "06041": [-122.53,37.97],
        "06055": [-122.29,38.3],
        "06075": [-122.42,37.77],
        "06081": [-122.24,37.49],
        "06085": [-121.89,37.34],
        "06087": [-122.03,36.97],
        "06095": [-122.04,38.25],
        "06097": [-122.71,38.44],
    },
    "socal": {
        "06083": [-119.7,34.42],
        "06111": [-119.23,34.27],
        "06037": [-118.24,34.05],
        "06059": [-117.87,33.75],
        "06065": [-117.4,33.98],
        "06071": [-117.29,34.11],
        "06073": [-117.16,32.72],
    },
}


def utc_now():
    return datetime.now(timezone.utc)


def parse_stamp(value):
    if not isinstance(value, str):
        raise ValueError("Invalid source timestamp")
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        raise ValueError("Source timestamp has no timezone")
    return stamp.astimezone(timezone.utc)


def valid_count(value):
    return (type(value) in (int, float) and math.isfinite(value)
            and value >= 0 and int(value) == value)


def validate_feed(state, payload):
    data = payload["data"]
    if data["state"] != state or not isinstance(data["counties"], list):
        raise ValueError(f"Unexpected data for {state}")
    updated = parse_stamp(payload["meta"]["updated"])
    coverage = data.get("coverage")
    if type(coverage) not in (int, float) or not 0 <= coverage <= 1:
        coverage = None
    rows = {}
    for row in data["counties"]:
        fips, name, customers = row["fips"], row["name"], row["customers_out"]
        if (not isinstance(fips, str) or len(fips) != 5 or not fips.isdigit()
                or STATE_BY_FIPS.get(fips[:2]) != state or not isinstance(name, str)
                or not name.strip() or not valid_count(customers)):
            raise ValueError(f"Invalid county row for {state}")
        normalized = {"fips": fips, "name": name, "state": state, "customers": int(customers)}
        if fips in rows and rows[fips] != normalized:
            raise ValueError(f"Conflicting duplicate county {fips}")
        rows[fips] = normalized
    return {"rows": rows, "updated": updated, "coverage": coverage,
            "fetchedAt": utc_now().isoformat()}


def fetch_state(state):
    request = Request(f"{SOURCE}/{state}", headers={
        "User-Agent": "Hazard Watch Data (https://github.com/liaofanlin/hazard-watch-data)",
        "Accept": "application/json",
    })
    for attempt in range(3):
        try:
            with urlopen(request, timeout=20) as response:
                return validate_feed(state, json.load(response))
        except HTTPError as exc:
            if (exc.code != 429 and exc.code < 500) or attempt == 2:
                raise
        except (OSError, ValueError, KeyError, TypeError):
            if attempt == 2:
                raise
        time.sleep(2 ** attempt)


def required_states(region):
    return sorted({STATE_BY_FIPS[fips[:2]] for fips in COUNTY_POINTS[region]})


def build_snapshot(region, feeds, now):
    points = COUNTY_POINTS[region]
    states = required_states(region)
    # A response with no configured county records is not evidence of zero outages.
    available = {
        state: feeds[state] for state in states if state in feeds
        and any(fips in feeds[state]["rows"] for fips in points)
    }
    if not available:
        raise ValueError("No configured counties reported; refusing false zero")
    missing_states = [state for state in states if state not in available]
    rows = [row for feed in available.values() for fips, row in feed["rows"].items()
            if fips in points]
    rows.sort(key=lambda row: (-row["customers"], row["fips"]))
    reported = {row["fips"] for row in rows}
    missing_counties = sorted(set(points) - reported)
    positive = [row for row in rows if row["customers"] > 0]

    def label(row):
        return (f'{row["name"]}, {row["state"]}' if region == "dc-baltimore"
                else row["name"])

    return {
        # Keep fields aligned with the live OutageReport summary.
        "totalCustomers": sum(row["customers"] for row in positive),
        "byCounty": [{"county": label(row), "outages": None, "customers": row["customers"]}
                     for row in positive],
        "countyTotalsSource": "poweroutmap",
        "countyTotalsUpdatedAt": min(feed["updated"] for feed in available.values()).isoformat(),
        "countyTotalsUnavailable": False,
        "countyTotalsUnavailableStates": missing_states,
        "countyStateCoverage": [
            {"state": state, "coverage": available[state]["coverage"] if state in available else None}
            for state in states
        ],
        "countyMarkers": {"type": "FeatureCollection", "features": [
            {"type": "Feature", "geometry": {"type": "Point", "coordinates": points[row["fips"]]},
             "properties": {"id": row["fips"], "county": label(row),
                            "customers": row["customers"], "source": "poweroutmap"}}
            for row in positive
        ]},
        # Include explicitly reported zeroes for analysis, but never synthesize zeroes.
        "counties": rows,
        "archive": {
            "schemaVersion": 1, "dataType": DATA_TYPE, "region": region,
            "snapshotHour": now.strftime("%Y-%m-%dT%H:00:00Z"),
            "collectedAt": now.isoformat(), "source": SOURCE,
            "stateFetchedAt": {s: f["fetchedAt"] for s, f in available.items()},
            "stateUpdatedAt": {s: f["updated"].isoformat() for s, f in available.items()},
            "expectedCountyCount": len(points), "reportedCountyCount": len(rows),
            "missingCountyFips": missing_counties, "partial": bool(missing_counties or missing_states),
        },
    }


def collect_outage_summary(root, now, regions):
    # Fetch CA just once; all four regions together need nine state/DC feeds.
    states = sorted({state for region in regions for state in required_states(region)})
    feeds = {}
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = {state: pool.submit(fetch_state, state) for state in states}
        for state, future in futures.items():
            try:
                feeds[state] = future.result()
            except Exception as exc:
                print(f"WARNING: Power Out Map {state}: {exc}", file=sys.stderr)
    success = True
    for region in regions:
        try:
            directory = root / f"region-{region}" / DATA_TYPE
            path = directory / now.strftime("%Y/%m/%d/%Y%m%d-%H%MUTC.json")
            if path.exists():
                print(f"Already archived: {path}")
                update_index(directory)
                continue
            payload = build_snapshot(region, feeds, now)
            atomic_json(path, payload)
            update_index(directory)
            print(f"Saved {path} ({payload['totalCustomers']} reported customers)")
            if payload["archive"]["partial"]:
                archive = payload["archive"]
                missing_states = payload["countyTotalsUnavailableStates"]
                print(
                    f"::warning::{region}: outage summary has missing county reports "
                    f"({archive['reportedCountyCount']}/{archive['expectedCountyCount']} reported; "
                    f"states without regional reports: {', '.join(missing_states) or 'none'})"
                )
            failed_states = [
                state for state in required_states(region) if state not in feeds
            ]
            if failed_states:
                print(f"::error::{region}: outage feed failed for {', '.join(failed_states)}",
                      file=sys.stderr)
                success = False
        except Exception as exc:
            success = False
            print(f"ERROR: {region} outage summary: {exc}", file=sys.stderr)
    return success
