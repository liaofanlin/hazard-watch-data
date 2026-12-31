# Hazard Watch Data - December 2026

Historical data archive for Hazard Watch for December 2026.

## Archive Period

- End: January 3, 2027, 00:00 UTC (exclusive)
- Grace period: January 1-2, 2027 (48 hours)
- Collection frequency: every three hours

## Related Archives

- [January 2027](https://github.com/liaofanlin/hazard-watch-data-2027-01)

## Regions

- Denver/Boulder
- Southern California
- DC/Baltimore
- Bay Area

## Data Collection

The initial focus is on archiving active NOAA/NWS weather
watches, warnings, and advisories for all four regions.

Alerts, river gauges and power outage summaries are collected together by
the existing GitHub Actions workflow (currently every three hours). Manual
runs collect all layers. Actual collection times can differ from the schedule.
All timestamps will use UTC.

Additional hazard data may be included in the future.

## Purpose

This repository supports the development of the Hazard Watch
History View, historical event analysis, and verification.

### NWS alert snapshots

New alert snapshots use the same regional event/coverage filters as the live
Hazard Watch `src/lib/api/nws.ts`. Native alert polygons are kept as provided
by NWS. Zone-based alerts use the NWS zone API first, then the same operational
NWS reference map as `src/lib/api/nwsZoneGis.ts`: public/forecast zones (layer
8), fire-weather zones (layer 9), and exact zone identifiers. Multiple polygon
parts are preserved in affected-zone order without union, simplification, or
topology repair.

The archive retains raw NWS properties and records fallback provenance,
incomplete geometry, state fetch timestamps, and `archive.alertEvaluatedAt`.
Existing snapshots are unchanged. State feeds must all succeed for a region
to be archived; the collector follows pagination rather than silently losing
later pages. Live caching and independent collection times can still change
which alerts and zone versions are observed. Keep the filter and geometry
rules aligned if the live implementation changes.

Run an alert-only collection into a temporary directory:

```bash
python3 scripts/collect_data.py --types alerts --regions dc-baltimore --output-dir /tmp/hazard-watch-alert-test
```

### River gauge snapshots

Each region's `gauges/YYYY/MM/DD/YYYYMMDD-HHMMUTC.json` contains the
NWPS gauge summaries captured during that collection run. New snapshots also
reference archived observed and forecast hydrographs via the optional
`hydrographs` manifest (format 1). Observations are displayed for the 72 hours
before the snapshot; forecasts retain their captured valid and issue times.
A forecast issued after the snapshot time is not substituted for an earlier forecast.

To prevent repeated storage of identical time series, observations are stored
in UTC-day chunks and forecasts in complete-forecast chunks. The manifest uses
SHA-256 content identifiers, resolved at `gauges/series/HH/HASH.json` (HH is
the first two hex characters). Chunks are immutable and shared across snapshots
in the region. Existing summary-only snapshots are not backfilled or overwritten.
An unavailable stageflow request leaves the gauge summary intact, with no
hydrograph reference. Individual gauge requests occur during the run, so their
retrieval times are recorded separately.

Capturing every gauge's stageflow increases NWPS requests, GitHub Actions
runtime, and archive volume. Monitor collection duration and repository growth;
a lower collection frequency may be preferable to the 15-minute trial schedule.

### Power outage summary snapshots

`region-<region>/power-outage-summary/YYYY/MM/DD/YYYYMMDD-HHMMUTC.json`
contains the same independent Power Out Map county summary used by the live
Hazard Watch sites (22 Colorado, 69 DC/Baltimore, 10 Bay Area, 7 SoCal
counties). The California state feed is shared between the two regions.
No incident locations, polygons, PSPS or utility detail data are collected.
The JSON preserves the live summary fields `totalCustomers`, `byCounty`,
`countyMarkers`, source update time, unavailable states and state coverage.
The additional `counties` list includes explicitly reported zero counts.
Missing county reports are never filled with zero; partial snapshots have
`archive.partial` and `archive.missingCountyFips`. If no configured counties
are reported, the snapshot is skipped. State coverage is statewide and not
a guarantee of complete county reporting. Counts represent whole counties,
not just the portion inside the map. Individual state retrieval/update times
are recorded in `archive`; archive paths use collection-run UTC time.
The first saved snapshot for a minute is retained. Each region has an
`index.json` listing the available snapshot paths.

Run just the outage collector locally without writing to the repository:

```bash
python3 scripts/collect_data.py --types power-outage-summary --output-dir /tmp/hazard-watch-outage-test
```
