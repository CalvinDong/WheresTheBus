# Where's The Bus

Find where on each Sydney bus route delays build up (stop-to-stop segments) and
show it on a map. It is also a learning project for data lake, PySpark, Databricks,
Delta/medallion architecture and Snowflake.

## Architecture (planned)

```text
TfNSW APIs ──Python──▶ Data lake Bronze (raw .zip/.pb, unchanged)
   ──PySpark/Databricks──▶ Silver Delta (typed GTFS, per-stop observations)
   ──▶ Gold Delta (delay added per segment by route/direction/hour/day type)
   ──▶ Snowflake (serving) ──▶ .NET API (GeoJSON) ──▶ React + TypeScript map
```

| Folder       | Purpose                                   | Status   |
|--------------|-------------------------------------------|----------|
| `ingestion/` | Python collectors writing Bronze snapshots | Built    |
| `pipelines/` | PySpark / Databricks Bronze→Silver→Gold    | Bronze, Silver, Gold built (local) |
| `contracts/` | Serving database schema shared by export and API | Built |
| `warehouse/` | Snowflake DDL and loads                    | Planned  |
| `api/`       | .NET Web API                               | Prototype |
| `web/`       | React + TypeScript map                     | Prototype |

## Documentation

- **Start here:** [Data engineering crash course](docs/data-engineering-crash-course.md): the fundamentals, with SQL exercises on this project's data
- [Architecture](docs/architecture.md): how it works, a real trip traced end to end, data dictionary
- [Data engineering concepts](docs/data-engineering-concepts.md): what this repo teaches, with exercises, and what it doesn't
- [Learning plan](docs/learning-plan.md): known problems in the real data, and what to build next

# Ingestion

Python 3.10+. Commands below run from the repository root.

## Run locally

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r ingestion/requirements.txt

# Try synthetic realtime data first; no API key or network needed.
python ingestion/ingest.py demo

# Set this locally; don't commit or share your key.
export TFNSW_API_KEY='your-key'
python ingestion/ingest.py static       # timetable bundle (~100 MB), daily
python ingestion/ingest.py realtime     # trip updates (stop-level delays)
python ingestion/ingest.py vehiclepos   # vehicle GPS positions

# Optional continuous collection; Ctrl+C stops it.
python ingestion/ingest.py realtime --interval 30

# Tests
(cd ingestion && python -m unittest discover -s tests)
```

Register an application in the [TfNSW Open Data portal](https://opendata.transport.nsw.gov.au/)
and enable access to **Public Transport - Timetables - For Realtime** and
**Public Transport - Realtime Trip Update** and
**Public Transport - Realtime Vehicle Positions**. The client uses `Authorization: apikey <key>`.
Check your application's rate limits before choosing a polling interval.
The static feed should usually run once daily via a scheduler. While collecting history,
poll realtime every 30 seconds if your limits allow: at 60 seconds far more arrivals are
forecasts rather than observations. At 30 seconds, all feeds together write about 12 GB/day.
Each command also works as a one-shot scheduled job.

## Output

```text
data/bronze/
  gtfs_static/date=YYYY-MM-DD/hour=HH/<snapshot_id>/
    feed.zip
    metadata.json
  gtfs_realtime/date=YYYY-MM-DD/hour=HH/<snapshot_id>/
    feed.pb
    feed.json        # only with --json
    metadata.json
  gtfs_vehiclepos/date=YYYY-MM-DD/hour=HH/<snapshot_id>/
    feed.pb
    feed.json        # only with --json
    metadata.json
```

`--output /your/path` changes the destination. Demo data goes under `data/demo/`.
Partitions and collection timestamps use UTC. Raw ZIP/protobuf files are retained
unchanged so future transformations can replay them. The static bundle has so far been
flat GTFS tables (including `shapes.txt`), but may contain operator ZIPs; this step inventories the outer archive without extracting tables.
It checks ZIP structure, not full GTFS table semantics or nested archive integrity.

`--json` adds a readable protobuf decoding. It is off by default because it is
much larger than `feed.pb`; Silver decodes the protobuf directly. The JSON is retaining trip-level cancellations,
deleted entities, stop updates, and optional-field presence. Protobuf JSON represents
64-bit integers (including timestamps) as strings; absent fields remain absent.
A missing delay is different from an explicit zero delay.

Each `metadata.json` contains source, timestamps, byte count, SHA-256, and basic feed
information. **Only consume snapshots with a metadata file**: it is written atomically
last as the completion marker. Downloads stream to disk. HTTP 429/transient server
errors and connection failures get bounded retries and backoff; read failures during
streaming fail the run. An interrupted/invalid snapshot can leave diagnostic payloads
without a manifest. Errors exit nonzero; a scheduler can retry or alert. Polling also
exits on failure, so nothing more is collected until it is restarted.

Every successful poll has its own snapshot ID, even when the source bytes repeat.
This preserves collection history; use the SHA-256 for downstream content deduplication.
Re-running creates another snapshot: there is no exactly-once ingestion guarantee.

## Synthetic data with known hotspots

`synthetic.py` builds realistic trip-update snapshots from a real static bundle,
with extra delay planted on a few stop-to-stop segments, so later layers can be
checked against a known answer.

```sh
python ingestion/synthetic.py data/bronze/gtfs_static/<...>/feed.zip \
  --date 2026-12-16 --route 333 --route 370 --start 06:00 --end 10:00 --seed 42
```

Output goes to `data/synthetic/run=<id>/`: Bronze-format `gtfs_realtime` snapshots
(same layout and metadata as real collection) plus `ground_truth.json` listing the
hotspots (route, from/to stop, extra seconds, and whether they apply only in peak
hours, 07-10 and 16-19 local). The same seed and inputs reproduce identical snapshots.

How the simulation works: each trip gets a random starting delay, small random noise
per segment and the hotspot's extra delay. Stops already passed report the actual
delay; later stops carry the latest delay forward as a prediction, never earlier
than the feed time. Like the real TfNSW feed, a passed stop drops out of the feed
after `--passed-linger` seconds (default 10; `0` drops it at once; `--keep-passed`
keeps every passed stop), and a trip leaves the feed when no stops remain. Bronze partitions use collection time; the simulated time is
the feed header timestamp. Limits: the window must fall within one calendar day,
and only trip updates (not vehicle positions) are generated.

## What comes next

Ingestion only collects raw snapshots. [Pipelines](#pipelines-pyspark--delta-lake)
turn them into typed Silver tables, inferred arrivals and Gold delay statistics.
Scheduling, data quality checks and cloud deployment are not built yet; see the
[learning plan](docs/learning-plan.md) for the order to tackle them in.

Trip updates contain predictions and reported delays. They do **not** establish
actual bus arrivals on their own: arrivals are inferred, and many are last
predictions rather than observations. Do not substitute collection date for a
missing service date. On-time percentages are not calculated.

## Checks

```sh
(cd ingestion && python -m unittest discover -s tests -v)
```

Tests use synthetic protobufs and mocked HTTP responses. Live TfNSW access requires
your own enabled API key and is not verified by these checks.

References: [TfNSW documentation](https://opendata.transport.nsw.gov.au/developers/documentation),
[TfNSW API authentication example](https://opendataforum.transport.nsw.gov.au/t/code-change-for-programmatic-download-of-gtfs-and-txc-files/436),
[GTFS Python bindings](https://gtfs.org/documentation/realtime/language-bindings/python/),
[GTFS realtime reference](https://gtfs.org/documentation/realtime/reference/).

# Pipelines (PySpark + Delta Lake)

Bronze, Silver and Gold run locally with PySpark 4.3 and Delta Lake 4.5. The same code is
meant to run on Databricks later (it reuses an existing Spark session and avoids RDDs).

## Setup

```sh
brew install openjdk@17          # Spark 4 needs Java 17+; used automatically if JAVA_HOME is unset
python -m pip install -r pipelines/requirements.txt
```

The first run downloads Delta's Java libraries from Maven (about 40 s).

## Run

```sh
python pipelines/run.py all                      # data/bronze -> data/lakehouse
python pipelines/run.py bronze                   # or one layer at a time
python pipelines/run.py silver
python pipelines/run.py gold

# Quick look before the API exists: drop the file into https://geojson.io
python pipelines/run.py geojson --route 370 --out route-370.geojson [--day-type weekday] [--hour 8]

# Synthetic run plus the real timetable it was generated from, in its own lake:
python pipelines/run.py all --landing data/bronze/gtfs_static \
  --landing data/synthetic/run=<id>/bronze --lake data/lakehouse_synthetic

(cd pipelines && python -m unittest discover -s tests)   # 6-15 min, starts local Spark
```

Steps skip work they have already finished, so re-running is safe. Some costs still grow
with history: Bronze lists every snapshot, and `segment_delay` is fully re-aggregated.
`all` does not update the app's database; run `export` afterwards.

Known limitations (details in the [learning plan](docs/learning-plan.md#what-the-real-data-revealed)):

- Real backlogs don't fit in the default 4 GB driver. Bronze runs out of memory loading a single
  peak hour, and Silver does on smaller loads. A smaller `chunk_size` alone does not fix this.
- One unsupported static bundle blocks every later run.
- If you rebuild Silver, delete Gold's tables too, or Gold will skip data.
- `geojson` can draw an outdated route shape when there are several timetable versions.

## Tables (`data/lakehouse/<layer>/<table>`, Delta format)

| Table | One row per | Notes |
|---|---|---|
| `bronze/snapshots` | completed snapshot | Only folders with `metadata.json`; inserted once by `snapshot_id` |
| `bronze/realtime_payloads`, `bronze/vehiclepos_payloads` | protobuf snapshot | Raw bytes read with Spark's `binaryFile` source |
| `silver/routes`, `trips`, `stops`, `stop_times`, `shapes`, `calendar`, `calendar_dates`, `agency` | timetable row | Typed; partitioned by `feed_version` (bundle SHA-256), so unchanged daily downloads add nothing. `stop_times` adds `arrival_seconds`/`departure_seconds` since service-day origin (times past 24:00 kept) |
| `silver/feed_versions` | timetable version | Written last; marks a version complete |
| `silver/stop_time_updates` | snapshot × trip × stop | Decoded trip updates; missing delay stays null; cancelled trips kept as one row; identical payloads decoded once |
| `silver/trip_stop_arrivals` | trip × service date × stop | Report count, newest report, and newest report made after the bus passed; maintained with `MERGE` so batches can arrive in any order |
| `silver/vehicle_positions` | snapshot × vehicle | GPS points for later map matching |

`wtb.silver_realtime.inferred_arrivals()` gives the arrival per finished stop.
TfNSW drops a stop from the feed once the bus passes it, so a report made after
passing (`passed_report`) is rare. Otherwise the arrival is the last prediction before
the stop disappeared while the trip was still in the feed (`last_prediction`). Stops
still ahead of the bus, and trips that left the feed entirely, are excluded.

Real-feed quirks handled when inferring arrivals (found in real TfNSW data; the raw
`stop_time_updates` table keeps every report as received):

| Quirk | Rule |
|---|---|
| Stops flagged `NO_DATA` (about 19% of stop updates) | Ignored, like `SKIPPED` |
| A trip whose stops all have delay 0 in a snapshot: a schedule placeholder, mostly before the trip starts (exact 0 is ~60x more common than ±1) | That snapshot's reports for the trip are ignored |
| First stop with arrival time 0 (1970) | Times ≤ 0 are ignored; the departure time and delay are used |
| Many stops vanish at once (a prediction reset), some still predicted far ahead | `last_prediction` only if the last prediction was within 180 s of its report |
| One snapshot puts a stop in the past, later ones predict it again | `passed_report` only if it is the stop's newest report |
| Reaching the next stop before the previous one | Gold marks the observation `implausible` and leaves it out of `segment_delay` |

Because of the placeholder rule, a trip's first stretch is often unmeasured: before
departure every stop is a delay-0 placeholder, and real first stops leave the feed as
soon as the bus departs.

Crash safety: every step can be retried after a crash at any point. Bronze loads
payloads for any registered snapshot that lacks one (not just this run's), Silver
deletes a chunk's partial rows before re-appending, and `trip_stop_arrivals` recounts
`report_count` from `stop_time_updates` instead of adding to it.

A `last_prediction` arrival is as stale as the gap to the next poll, so part of a
stretch's delay can show up on the next stretch (about 30 s on synthetic hotspots with
60 s polling). After a gap in collection, predictions up to 180 s ahead count as arrivals.
Static bundles with nested operator ZIPs are rejected.

## Gold tables

| Table | One row per | Notes |
|---|---|---|
| `gold/segment_observations` | trip × service date × stretch | Consecutive stops from `inferred_arrivals()`: delay at each end, `delay_added`, scheduled vs actual seconds, `hour` (Sydney time of the scheduled departure), `day_type` (from the service date), `quality` (`both_passed`, `predicted`, or `implausible`, which is excluded from `segment_delay`). Partitioned by `start_date` |
| `gold/segment_delay` | route × direction × stretch × day type × hour | `samples`, `trips`, median / p90 / mean `delay_added`, median scheduled and actual seconds, `share_adding_over_60s`, `samples_both_passed`. `GROUPING SETS` add all-hours rows (`hour` null) and all-days rows (`day_type = 'all'`) |
| `gold/segment_geometry` | route × direction × stretch (per timetable version) | Road path cut from the stretch's most common shape between the stops' `shape_dist_traveled`, as `[lon, lat]` pairs; `length_m`; stop names. Straight line if the feed has no distances |

Incremental: `trip_stop_arrivals` has Delta Change Data Feed enabled. Gold reads the
changes since the table version it last processed (kept in `gold/_state`) and rebuilds
only the affected service dates with `replaceWhere`; `segment_delay` is then
re-aggregated. Each service date uses the timetable version in effect on that date.
Shapes are cut with a distance-bucketed range join so each shape point meets only the
stretches near it.

Medians and percentiles use `percentile_approx` (exact on small groups; the lower
middle value for an even count). Expect few samples per stretch until weeks of data
are collected, and note the last-prediction lag described above. Timetables are mostly
rounded to whole minutes, so short stretches scheduled at 0 seconds show all their travel
time as delay and tend to top the hotspot ranking. Public holidays count as weekdays.

# Web app prototype (.NET API + React map)

```text
Gold (Delta) --python pipelines/run.py export--> data/serving/wheresthebus.db (SQLite)
             --> api/  ASP.NET Core minimal API (.NET 10), IDelayStore -> EfDelayStore (EF Core + LINQ)
             --> web/  Vite + React + TypeScript + MapLibre GL (OpenFreeMap basemap, no key)
```

The SQLite file stands in for the serving warehouse (Snowflake later): the API never
reads Delta files. Its schema is `contracts/serving-schema.sql`, used by both the
Python export and the API tests. The export writes to a temporary file and swaps it in.

The API queries it with LINQ through a read-only EF Core `DbContext` (no change tracking,
no migrations, since the export owns the schema), so request values reach SQLite only as
parameters. A test captures the generated SQL to check this, and a missing export
returns a 503 hint without revealing server paths.

## Run

```sh
python pipelines/run.py all && python pipelines/run.py export   # refresh the data

cd api && dotnet run --project WheresTheBus.Api                  # http://localhost:5080
cd web && npm install && npm run dev                             # http://localhost:5173 (proxies /api)
```

## API

| Endpoint | Returns |
|---|---|
| `GET /api/meta` | Export time, data date range, counts |
| `GET /api/routes` | Routes with stretches, samples, worst median delay added (stretches with ≥ 3 samples) |
| `GET /api/routes/{routeId}/segments?dayType=all&hour=8&minSamples=3` | GeoJSON FeatureCollection: every stretch of the route with its delay for the filter; `hasEnoughSamples` marks those to colour |
| `GET /api/hotspots?dayType&hour&minSamples&limit` | GeoJSON of the worst stretches network-wide |

`dayType` is `all`, `weekday`, `saturday` or `sunday`; `hour` is 0-23 Sydney time
(omit for all hours). Bad filters return 400 with the field, an unknown route 404,
and a missing export 503 with a hint.

## Checks

```sh
(cd api && dotnet test)          # HTTP tests against a real SQLite database
(cd web && npm test)             # Vitest + Testing Library
(cd web && npm run build)        # type-check and production build
```

The map component itself (MapLibre needs WebGL) is not covered by the automated tests;
check it in a browser. The feed covers Newcastle and the Central Coast as well as
Sydney, and all regions are listed.
