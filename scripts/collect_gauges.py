#!/usr/bin/env python3
"""Collect NWPS river gauge summaries for the four Hazard Watch regions.

The payload intentionally matches Hazard Watch GaugeSummary for future History View use.
"""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sys
import time
from urllib.parse import urlencode, quote
from urllib.request import Request, urlopen

NWPS = "https://api.water.noaa.gov/nwps/v1"
MISSING = -999
HEADERS = {"User-Agent": "HazardWatchArchive/1.0 (https://github.com/liaofanlin/hazard-watch-data)", "Accept": "application/json"}
CATEGORIES = {"no_flooding": "none", "action": "action", "minor": "minor", "moderate": "moderate", "major": "major"}
RANK = {"unknown": -1, "none": 0, "action": 1, "minor": 2, "moderate": 3, "major": 4}


def fetch_json(url, timeout=50):
    for attempt in range(3):
        try:
            with urlopen(Request(url, headers=HEADERS), timeout=timeout) as response:
                return json.load(response)
        except Exception:
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)


def reading(status):
    if not isinstance(status, dict):
        return None
    value = status.get("primary")
    if not valid_number(value):
        return None
    return {"stage": value, "time": status.get("validTime"),
            "category": CATEGORIES.get(status.get("floodCategory"), "unknown")}


def valid_number(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) and v > MISSING


def thresholds(meta):
    categories = (meta.get("flood") or {}).get("categories") or {}
    out = {}
    for key in ("action", "minor", "moderate", "major"):
        node = categories.get(key) or {}
        value = node.get("stage")
        out[key] = value if valid_number(value) else None
    return out if any(v is not None for v in out.values()) else None


def worst(*categories):
    return max((c for c in categories if c in RANK), key=lambda c: RANK[c], default="unknown")


def classify(value, levels):
    for cat in ("major", "moderate", "minor", "action"):
        if levels.get(cat) is not None and value >= levels[cat]:
            return cat
    minor = levels.get("minor")
    if levels.get("action") is None and minor is not None and value >= minor - .5:
        return "action"
    if levels.get("action") is None and minor is None:
        return "unknown"
    return "none"


def series(raw):
    return [{"t": p["validTime"], "v": p["primary"]}
            for p in (raw or {}).get("data", [])
            if valid_number(p.get("primary")) and isinstance(p.get("validTime"), str)]


def slope(points):
    if len(points) < 3:
        return None
    xs = [datetime.fromisoformat(p["t"].replace("Z", "+00:00")).timestamp() / 3600 for p in points]
    ys = [p["v"] for p in points]
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    den = sum((x - mx)**2 for x in xs)
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / den if den else None


def correlation(a, b):
    pairs = [(x, y) for x, y in zip(a, b) if x is not None and y is not None]
    if len(pairs) < 12:
        return None
    mx = sum(x for x, _ in pairs) / len(pairs)
    my = sum(y for _, y in pairs) / len(pairs)
    sxy = sum((x - mx) * (y - my) for x, y in pairs)
    sxx = sum((x - mx)**2 for x, _ in pairs)
    syy = sum((y - my)**2 for _, y in pairs)
    return sxy / math.sqrt(sxx * syy) if sxx and syy else None


def tidal(observed, now):
    start = now.timestamp() - 48 * 3600
    sums, counts = [0.] * 48, [0] * 48
    for p in observed:
        i = int((datetime.fromisoformat(p["t"].replace("Z", "+00:00")).timestamp() - start) // 3600)
        if 0 <= i < 48:
            sums[i] += p["v"]
            counts[i] += 1
    values = [s / c if c else None for s, c in zip(sums, counts)]
    present = [v for v in values if v is not None]
    if len(present) < 30 or max(present) - min(present) < 1:
        return False
    lag = lambda n: correlation(values[n:], values[:-n])
    return max(lag(24) if lag(24) is not None else -1,
               lag(25) if lag(25) is not None else -1) >= .6 and (lag(6) if lag(6) is not None else 1) <= 0


def trend(observed, forecast, levels, now):
    cut = now.timestamp() - 2.5 * 3600
    recent = [p for p in observed if datetime.fromisoformat(p["t"].replace("Z", "+00:00")).timestamp() >= cut]
    rate = slope(recent)
    if rate is None:
        return None
    is_tidal = tidal(observed, now)
    future = [p for p in forecast if datetime.fromisoformat(p["t"].replace("Z", "+00:00")).timestamp() >= now.timestamp()]
    crest = None
    if future:
        top = max(future, key=lambda p: p["v"])
        crest = {"stage": top["v"], "time": top["t"], "category": classify(top["v"], levels), "stillRising": top is future[-1]}
    eta = None
    minor = levels.get("minor")
    latest = max(observed, key=lambda p: p["t"]) if observed else None
    if not crest and not is_tidal and latest and minor is not None and rate > .1 and latest["v"] < minor:
        hours = (minor - latest["v"]) / rate
        if hours <= 12:
            stamp = datetime.fromisoformat(latest["t"].replace("Z", "+00:00")).timestamp() + hours * 3600
            eta = datetime.fromtimestamp(stamp, timezone.utc).isoformat().replace("+00:00", "Z")
    return {"direction": "rising" if rate > .05 else "falling" if rate < -.05 else "steady",
            "ratePerHour": round(rate, 2), "crest": crest, "floodStageEta": eta, "tidal": is_tidal}


def enrich(g, now):
    observed = reading(g["status"]["observed"])
    forecast = reading(g["status"].get("forecast"))
    category = worst(observed and observed["category"], forecast and forecast["category"])
    item = {"lid": g["lid"], "name": " ".join(g["name"].split()), "lat": g["latitude"],
            "lon": g["longitude"], "unit": g["status"]["observed"].get("primaryUnit") or "ft",
            "observed": observed, "forecast": forecast, "category": category,
            "thresholds": None, "trend": None}
    if g["status"]["observed"].get("floodCategory") == "not_defined":
        return item
    lid = quote(g["lid"], safe="")
    try:
        item["thresholds"] = thresholds(fetch_json(f"{NWPS}/gauges/{lid}", timeout=25))
    except Exception as exc:
        print(f"WARNING: gauge {lid} thresholds: {exc}", file=sys.stderr)
    if item["thresholds"]:
        try:
            flow = fetch_json(f"{NWPS}/gauges/{lid}/stageflow", timeout=25)
            item["trend"] = trend(series(flow.get("observed")), series(flow.get("forecast")), item["thresholds"], now)
        except Exception as exc:
            print(f"WARNING: gauge {lid} stageflow: {exc}", file=sys.stderr)
    return item


def atomic_json(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
    tmp.replace(path)


def update_index(directory):
    paths = []
    for path in directory.glob("*/*/*/*UTC.json"):
        try:
            stamp = datetime.strptime(path.name, "%Y%m%d-%H%MUTC.json")
        except ValueError:
            continue
        rel = path.relative_to(directory).as_posix()
        if rel == stamp.strftime("%Y/%m/%d/%Y%m%d-%H%MUTC.json"):
            paths.append(rel)
    atomic_json(directory / "index.json", {"schemaVersion": 1, "snapshots": sorted(paths)})


def collect_gauges(root, now, regions):
    from collect_data import REGIONS
    success = True
    for region in regions:
        bbox = REGIONS[region][0]
        params = urlencode({"bbox.xmin": bbox[0], "bbox.ymin": bbox[1], "bbox.xmax": bbox[2],
                            "bbox.ymax": bbox[3], "srid": "EPSG_4326"})
        try:
            response = fetch_json(f"{NWPS}/gauges?{params}")
            if not isinstance(response.get("gauges"), list):
                raise ValueError("NWPS returned no gauge list")
            all_gauges = response["gauges"]
            live = [g for g in all_gauges if valid_number((g.get("status") or {}).get("observed", {}).get("primary"))
                    and (g["status"]["observed"].get("floodCategory") not in ("out_of_service", "obs_not_current"))]
            if all_gauges and not live:
                raise ValueError("All gauge observations missing: refusing empty snapshot")
            with ThreadPoolExecutor(max_workers=8) as pool:
                gauges = list(pool.map(lambda g: enrich(g, now), live))
            out = root / f"region-{region}" / "gauges"
            path = out / now.strftime("%Y/%m/%d/%Y%m%d-%H%MUTC.json")
            payload = {"gauges": gauges, "archive": {"schemaVersion": 1, "dataType": "gauges", "region": region,
                "snapshotHour": now.strftime("%Y-%m-%dT%H:00:00Z"), "collectedAt": now.isoformat(),
                "source": f"{NWPS}/gauges", "bbox": list(bbox), "count": len(gauges)}}
            if not path.exists():
                atomic_json(path, payload)
                print(f"Saved {path} ({len(gauges)} gauges)")
            else:
                print(f"Already archived: {path}")
            update_index(out)
        except Exception as exc:
            success = False
            print(f"ERROR: {region} gauge collection: {exc}", file=sys.stderr)
    return success
