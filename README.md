# Hazard Watch Data

Historical data archive for Hazard Watch.

## Regions

- Denver/Boulder
- Southern California
- DC/Baltimore
- Bay Area

## Data Collection

The initial focus is on archiving active NOAA/NWS weather
watches, warnings, and advisories for all four regions.

Data will be collected hourly using GitHub Actions.
All timestamps will use UTC.

Additional hazard data may be included in the future.

## Purpose

This repository supports the development of the Hazard Watch
History View, historical event analysis, and verification.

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
