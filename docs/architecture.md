# Architecture

How Where's The Bus turns a feed of bus *predictions* into a map of where delay builds up.

Read this first, then [data engineering concepts](data-engineering-concepts.md), then the
[learning plan](learning-plan.md).

> Row counts and examples were measured on 17 Dec 2026 at commit `0c0b012`. They will change as you
> collect and process data.

## Contents

1. [The system in one minute](#the-system-in-one-minute)
2. [The stages](#the-stages)
3. [How incremental processing works](#how-incremental-processing-works)
4. [One real trip, end to end](#one-real-trip-end-to-end)
5. [Data model](#data-model)
6. [Data dictionary](#data-dictionary)
7. [Design decisions](#design-decisions)
8. [What happens when things fail](#what-happens-when-things-fail)

## The system in one minute

The source says "I think this bus will reach stop B at 08:05". It never says "this bus reached stop B".
The pipeline's job is to keep every prediction, infer the arrivals from them, and measure how much
later a bus gets between each pair of neighbouring stops.

```mermaid
flowchart TD
    subgraph source["Source: TfNSW API"]
        S1["Timetable (GTFS ZIP)"]
        S2["Trip updates (protobuf)"]
        S3["Vehicle positions (protobuf)"]
    end

    L["Landing: data/bronze/<br/>raw files + metadata.json"]

    subgraph lake["Lakehouse (Delta)"]
        B["Bronze<br/>What did we receive?"]
        SS["Silver static<br/>What was scheduled?"]
        SR["Silver realtime<br/>What was reported, and what does it imply?"]
        G["Gold<br/>Where does delay build up?"]
    end

    DB[("SQLite<br/>data/serving/wheresthebus.db")]
    API[".NET API"]
    WEB["React + MapLibre map"]

    S1 & S2 & S3 -->|ingest.py| L
    L -->|bronze.py| B
    B -->|silver_static.py| SS
    B -->|silver_realtime.py| SR
    SS --> G
    SR -->|gold.py| G
    G -->|serving.py, a separate command| DB
    SS -->|route names| DB
    DB --> API -->|GeoJSON| WEB
```

| | Built | Planned |
|---|---|---|
| Compute | Spark on one laptop (`local[*]`) | Databricks |
| Storage | Local disk | Cloud object storage |
| Serving | SQLite | Snowflake |
| Scheduling | Commands typed by hand | Not chosen |

**A naming trap:** `data/bronze/` is the *landing zone* (files written by ingestion). The Bronze
*tables* are in `data/lakehouse/bronze/`.

## The stages

Two questions explain most of any pipeline stage: *what does one row represent* (its **grain**), and
*how does it avoid redoing work*.

### 1. Ingestion and landing

Code: [ingestion/ingest.py](../ingestion/ingest.py)

- **Grain:** one folder per poll.
- **Does:** downloads a feed, hashes it, checks that it parses, then writes `metadata.json`.
- **Key rule:** a folder without `metadata.json` does not exist as far as the pipeline is concerned.
- **Deliberately does not:** clean, filter or reshape anything.

```text
data/bronze/gtfs_realtime/date=2026-12-15/hour=09/<snapshot_id>/
    feed.pb          exactly the bytes TfNSW sent
    metadata.json    written last: source, times, size, SHA-256
```

The `date=` and `hour=` folders are the UTC *collection* time, which is different from when a bus
event happened.

### 2. Bronze: what did we receive?

Code: [pipelines/wtb/bronze.py](../pipelines/wtb/bronze.py)

- **Grain:** one row per completed snapshot.
- **Does:** registers the metadata and copies protobuf bytes into Delta tables.
- **Avoids rework by:** inserting only unseen `snapshot_id`s. It still lists every landing metadata
  file on every run, so the cost grows with history.

### 3. Silver static: what was scheduled?

Code: [pipelines/wtb/silver_static.py](../pipelines/wtb/silver_static.py)

- **Grain:** one row per GTFS row per timetable version.
- **Does:** unzips the bundle, applies types, and converts times to seconds since the service-day
  origin. `25:10:00` becomes `90600`.
- **Avoids rework by:** using the bundle's SHA-256 as `feed_version`.

### 4. Silver realtime: what was reported, and what does it imply?

Code: [pipelines/wtb/silver_realtime.py](../pipelines/wtb/silver_realtime.py)

There are three steps, and the last one is the intellectual core of the project.

1. **Decode.** Protobuf becomes `stop_time_updates`, one row per snapshot × trip × stop.
2. **Condense.** A `MERGE` keeps, per trip × date × stop, the newest report and the newest report made
   after the bus passed (`trip_stop_arrivals`).
3. **Infer.** `inferred_arrivals()` decides when the bus arrived. It is a function, not a stored table.

```mermaid
flowchart TD
    R["A trip's stop in trip_stop_arrivals"] --> P{"Does its newest report put<br/>the arrival in the past?"}
    P -->|yes| PR["passed_report<br/>(strongest evidence)"]
    P -->|no| D{"Did the stop leave the feed<br/>while the trip stayed in it?"}
    D -->|no| X["Excluded: no arrival known"]
    D -->|yes| C{"Was the last prediction within<br/>180 s of that report?"}
    C -->|yes| LP["last_prediction<br/>(an estimate)"]
    C -->|no| X
```

One consequence is that a trip's final stop needs a `passed_report`, because the trip leaves the feed
along with it. The last stretch of each route is therefore under-measured.

### 5. Gold: what is the answer?

Code: [pipelines/wtb/gold.py](../pipelines/wtb/gold.py)

- `segment_observations`: one bus crossing one stretch on one day.
- `segment_delay`: statistics for a stretch, by day type and hour.
- `segment_geometry`: the line to draw for a stretch.

The central calculation:

```text
delay_added = delay at the next stop - delay at this stop
            = actual travel time - scheduled travel time
```

The second form matters. Any error in the *scheduled* time becomes "delay" one-for-one.

### 6. Serving

Code: [pipelines/wtb/serving.py](../pipelines/wtb/serving.py),
schema: [contracts/serving-schema.sql](../contracts/serving-schema.sql)

Gold and the route names are copied into SQLite, written to a temporary file that is then swapped in.
`python pipelines/run.py all` does **not** do this. Run `export` afterwards or the map stays stale.

### 7. API and web

Code: [Program.cs](../api/WheresTheBus.Api/Program.cs),
[EfDelayStore.cs](../api/WheresTheBus.Api/Data/EfDelayStore.cs),
[App.tsx](../web/src/App.tsx)

The API selects pre-computed rows and shapes them as GeoJSON, and the browser colours them. Delay
statistics are never calculated here: that work belongs in Gold.

## How incremental processing works

Each stage keeps its own record of what it has finished.

```mermaid
flowchart LR
    B["Bronze"] -.- B1["Memory: snapshot_id<br/>already in the table"]
    SS["Silver static"] -.- SS1["Memory: feed_versions"]
    SR["Silver realtime"] -.- SR1["Memory: hashes of payloads<br/>already decoded"]
    G["Gold"] -.- G1["Memory: _state, the last<br/>Delta version it read"]
    B --> SS --> G
    B --> SR --> G
```

| Stage | Finds new work with | Writes with | Records completion |
|---|---|---|---|
| Bronze | Anti-join on `snapshot_id` | `MERGE`, insert only | The row itself |
| Silver static | Hashes not in `feed_versions` | `replaceWhere` on version | `feed_versions`, last |
| Silver decode | Hashes not in `_processed_*` | Delete the chunk's rows, then append | `_processed_*`, last |
| Silver arrivals | Keys in the current chunk | `MERGE` | Same marker as decode |
| Gold observations | Change Data Feed since `_state` | `replaceWhere` on changed dates | `_state`, last |
| Gold delay | Any date changed | Full overwrite | Same marker |
| Serving | None | Whole-file swap | The swap itself |

The recurring pattern is **do the work in a way that is safe to repeat, then record that it is done**.

## One real trip, end to end

This is trip `1881979` on route 993, *Miranda to Woronora Heights (Loop Service)*, on service date
15 Dec 2026. Times are Sydney time.

### Landing

The poll `20261215T090908200330Z_2b011e943b81472d93734c5003fac2a2` has a feed timestamp of
20:09:06 (09:09:06 UTC). It is one protobuf file containing every active bus in the network.

### Bronze

That file is one row in `realtime_payloads`: `snapshot_id`, `sha256`, `feed_timestamp` and the bytes.

### Silver: decoded reports

Four of that trip's rows in `stop_time_updates`, with Unix times converted for readability:

| stop_sequence | Stop | arrival_time | arrival_delay |
|--:|---|---|--:|
| 32 | Warrangarree Dr at Dove Cl | 20:09:02 | 122 |
| 33 | Warrangarree Dr at Oriole St | 20:09:07 | 127 |
| 34 | Warrangarree Dr opp Goshawk Cres | 20:09:41 | 161 |
| 35 | Woronora Heights Shopping Centre | 20:10:00 | 180 |

Stop 32 is 4 seconds in the past at 20:09:06. The other three are still predictions.

### Silver: inferred arrivals

The next poll came 9 minutes 20 seconds later, and by then these stops had left the feed.

| Stop | Inferred arrival | Method | Reports seen |
|--:|---|---|--:|
| 32 | 20:09:02 | `passed_report` | 1 |
| 33 | 20:09:07 | `last_prediction` | 1 |
| 34 | 20:09:41 | `last_prediction` | 1 |
| 35 | 20:10:00 | `last_prediction` | 1 |

### Gold: observations

| Stretch | Scheduled departure | Scheduled s | Actual s | delay_added | quality |
|---|---|--:|--:|--:|---|
| 32 → 33 | 20:07 | 0 | 5 | +5 | predicted |
| 33 → 34 | 20:07 | 0 | 34 | +34 | predicted |
| 34 → 35 | 20:07 | 0 | 19 | +19 | predicted |
| 35 → 36 | 20:07 | 60 | 22 | −38 | predicted |

### Gold: aggregate

Stretch 32 → 33 was crossed by this one bus, and that single observation becomes four
`segment_delay` rows through `GROUPING SETS`:

| day_type | hour | samples | median_delay_added |
|---|--:|--:|--:|
| weekday | 20 | 1 | 5 |
| weekday | null (all hours) | 1 | 5 |
| all | 20 | 1 | 5 |
| all | null (all hours) | 1 | 5 |

### What this trip teaches

Every step ran as designed, and the answer is still misleading:

- **The timetable is rounded to minutes.** Stops 32 to 35 are all scheduled at 20:07, so all the
  driving between them counts as delay. The next stretch then gives 38 seconds back.
- **The "actual" times are mostly forecasts.** All four come from one poll, so the pipeline measured
  what TfNSW *expected* the bus to do, not what it did.

A correct pipeline is not the same as correct data. Both problems are measured across the whole
dataset in the [learning plan](learning-plan.md#what-the-real-data-revealed).

## Data model

These are logical relationships. Delta does not enforce any of them.

```mermaid
erDiagram
    snapshots ||--o| realtime_payloads : "snapshot_id"
    realtime_payloads ||--o{ stop_time_updates : "decoded into"
    stop_time_updates }o--o| trip_stop_arrivals : "condensed into"
    feed_versions ||--o{ trips : "feed_version"
    routes ||--o{ trips : "route_id"
    trips ||--o{ stop_times : "trip_id"
    stops ||--o{ stop_times : "stop_id"
    trip_stop_arrivals }o--o{ segment_observations : "neighbouring pairs"
    trips ||--o{ segment_observations : "trip_id"
    segment_observations }o--o{ segment_delay : "aggregated into"
    segment_geometry ||--o{ segment_delay : "stretch key"
```

A **stretch** is identified by `(route_id, direction_id, from_stop_id, to_stop_id)`.

## Data dictionary

Timestamps are stored as UTC instants, durations are in seconds and distances are in metres.

### Bronze

#### `bronze/snapshots` (45 rows)

Key: `snapshot_id`

| Column | Type | Meaning |
|---|---|---|
| `snapshot_id` | string | Collection time plus a random ID |
| `kind` | string | `static`, `realtime` or `vehiclepos` |
| `source`, `source_url` | string | Where it came from |
| `sha256` | string | Fingerprint of the content |
| `size_bytes` | bigint | Payload size |
| `entity_count` | bigint | Entities in the feed, null for static |
| `requested_at`, `completed_at` | timestamp | When we asked and when we finished |
| `feed_timestamp` | timestamp | When the source built the feed |
| `payload_path`, `metadata_path` | string | Absolute paths to the landing files |
| `registered_at` | timestamp | When Bronze first saw it |

#### `bronze/realtime_payloads` (23 rows), `bronze/vehiclepos_payloads` (21 rows)

Key: `snapshot_id`

| Column | Type | Meaning |
|---|---|---|
| `snapshot_id`, `sha256` | string | Identity of the poll and of its content |
| `feed_timestamp` | timestamp | Source time |
| `content` | binary | Unchanged protobuf bytes |

### Silver: timetable

Every table also has `feed_version` (string), which is part of its key and its partition.

| Table | Rows | Key, besides `feed_version` | Columns that matter here |
|---|--:|---|---|
| `agency` | 33 | `agency_id` | `agency_name`, `agency_timezone` |
| `routes` | 5,836 | `route_id` | `route_short_name` (the number on the bus), `route_long_name` |
| `trips` | 89,538 | `trip_id` | `route_id`, `service_id`, `direction_id`, `shape_id` |
| `stops` | 37,734 | `stop_id` | `stop_name`, `stop_lat`, `stop_lon` |
| `stop_times` | 3,587,721 | `trip_id`, `stop_sequence` | `stop_id`, `arrival_seconds`, `departure_seconds`, `shape_dist_traveled` |
| `shapes` | 5,027,098 | `shape_id`, `shape_pt_sequence` | `shape_pt_lat`, `shape_pt_lon`, `shape_dist_traveled` |
| `calendar` | 261 | `service_id` | Seven weekday flags, `start_date`, `end_date` |
| `calendar_dates` | 5,590 | `service_id`, `date` | `exception_type` (1 added, 2 removed) |

`silver/feed_versions` (1 row) has `feed_version`, `first_seen`, `payload_path` and `tables`.

### Silver: realtime

#### `silver/stop_time_updates` (1,475,542 rows)

Grain: snapshot × trip × stop. Partition: `feed_date`.

| Column | Type | Meaning |
|---|---|---|
| `snapshot_id`, `sha256` | string | Lineage back to Bronze |
| `feed_timestamp`, `feed_date` | timestamp, date | When the report was made |
| `entity_id`, `is_deleted` | string, boolean | Protobuf entity |
| `trip_id`, `route_id`, `vehicle_id` | string | What is being reported on |
| `start_date` | date | Service date, which can differ from the calendar date |
| `start_time` | string | Scheduled trip start |
| `trip_schedule_relationship` | string | Scheduled, added, cancelled and so on |
| `stop_sequence`, `stop_id` | int, string | Which stop |
| `stop_schedule_relationship` | string | `SCHEDULED`, `SKIPPED`, `NO_DATA` |
| `arrival_delay`, `departure_delay` | int | Seconds late. Null means unknown, 0 means on time |
| `arrival_time`, `departure_time` | bigint | Predicted or actual Unix time |

#### `silver/trip_stop_arrivals` (75,019 rows)

Key: `trip_id`, `start_date`, `stop_sequence`. Change Data Feed is enabled.

| Column | Type | Meaning |
|---|---|---|
| `route_id`, `stop_id` | string | Descriptive attributes |
| `report_count` | bigint | Usable reports seen for this stop |
| `first_reported`, `last_reported` | timestamp | Feed time of the first and newest report |
| `last_report_time`, `last_report_delay` | timestamp, int | What the newest report said |
| `observed_in_feed_at` | timestamp | Feed time of the newest after-passing report |
| `observed_time`, `observed_delay` | timestamp, int | What that report said |
| `observed_snapshot_id` | string | Lineage for that report |

#### `silver/vehicle_positions` (21,298 rows)

Grain: snapshot × vehicle. Partition: `feed_date`. **Nothing downstream uses this table yet.**

| Column | Type | Meaning |
|---|---|---|
| `snapshot_id`, `sha256`, `entity_id` | string | Lineage and identity |
| `feed_timestamp`, `feed_date` | timestamp, date | When the report was made |
| `trip_id`, `route_id`, `vehicle_id` | string | Which bus |
| `start_date` | date | Service date |
| `latitude`, `longitude`, `bearing`, `speed` | double | GPS fix |
| `position_timestamp`, `position_time` | bigint, timestamp | When the fix was taken |
| `current_stop_sequence`, `stop_id` | int, string | Current or next stop |
| `congestion_level`, `occupancy_status` | string | Optional enums |

#### `silver/_processed_realtime` (22 rows), `silver/_processed_vehiclepos` (21 rows)

`sha256`, `snapshot_id`, `processed_at`: the payloads already decoded.

### Gold

#### `gold/segment_observations` (18,156 rows)

Key: `trip_id`, `start_date`, `from_stop_sequence`. Partition: `start_date`.

| Column | Type | Meaning |
|---|---|---|
| `feed_version` | string | Timetable used |
| `route_id`, `direction_id`, `shape_id` | string, int, string | Trip attributes |
| `from_stop_id`, `to_stop_id` | string | The stretch |
| `scheduled_departure` | timestamp | Scheduled time at the first stop (built from its arrival time) |
| `hour` | int | Sydney hour of `scheduled_departure` |
| `day_type` | string | `weekday`, `saturday` or `sunday`, from the service date |
| `delay_at_from`, `delay_at_to` | int | Seconds late at each end |
| `delay_added` | int | The difference between them |
| `scheduled_seconds`, `actual_seconds` | int, bigint | Travel times |
| `quality` | string | `both_passed`, `predicted` or `implausible` |

#### `gold/segment_delay` (63,132 rows)

Key: the stretch, `day_type`, `hour`.

| Column | Type | Meaning |
|---|---|---|
| `day_type` | string | Adds `all` for every day |
| `hour` | int | Null means all hours, not unknown |
| `samples`, `trips` | bigint | Amount of evidence |
| `median_delay_added`, `p90_delay_added` | int | Typical and bad-case delay added |
| `mean_delay_added` | double | Average |
| `median_scheduled_seconds`, `median_actual_seconds` | int, bigint | Typical travel times |
| `share_adding_over_60s` | double | Fraction from 0 to 1 |
| `samples_both_passed` | bigint | Samples with strong evidence at both ends |
| `first_service_date`, `last_service_date` | date | Coverage |

`implausible` observations are excluded, and rows at different rollup levels must never be summed
together.

#### `gold/segment_geometry` (216,984 rows)

Key: the stretch, `feed_version`.

| Column | Type | Meaning |
|---|---|---|
| `shape_id` | string | The most common shape for this stretch |
| `from_stop_name`, `to_stop_name` | string | Labels |
| `coordinates` | array of [lon, lat] | The line to draw |
| `length_m` | double | Distance along the shape |
| `geometry_source` | string | `shape` or `straight_line` |

#### `gold/_state` (1 row)

`source`, `version`: the last `trip_stop_arrivals` Delta version Gold processed.

### Serving

| SQLite table | Rows | Comes from |
|---|--:|---|
| `routes` | 5,836 | Silver `routes`, newest version of each |
| `segment_geometry` | 216,984 | Gold, newest version of each stretch |
| `segment_delay` | 63,132 | Gold, unchanged |
| `meta` | key/value | Export time, date range, counts |

## Design decisions

| Decision | Why it is reasonable | What it costs | Reconsider when |
|---|---|---|---|
| Keep raw bytes | Replay whenever the logic improves | About 12 GB/day uncompressed | Now: compress and tier it |
| Medallion layers | Each has one job and can be debugged alone | Data is stored several times | A layer adds no value |
| Micro-batch | Simple, cheap, easy to retry | Not live | You need answers within a minute |
| Spark | Teaches the API used at scale | JVM memory tuning, slow startup | You only care about this volume |
| Delta Lake | Transactions, `MERGE` and change feed on files | Old files build up until `VACUUM` | Your platform standardises on Iceberg |
| Content-hash versions | Unchanged input costs nothing | Hashes have no order, so sort by `first_seen` | Never, but remember the cost |
| Arrivals inferred on read | Change the rule without rewriting Silver | Gold needs a manual rebuild after a rule change | You add logic versioning |
| Full rebuild of `segment_delay` | Percentiles cannot be updated incrementally | Cost grows with history | It becomes slow |
| Separate serving database | Fast, and the app is decoupled from the lake | One more copy to go stale | You move to a warehouse |

## What happens when things fail

| Failure | Result today | Safe? |
|---|---|---|
| Download dies halfway | No `metadata.json`, so it is ignored | Yes |
| A poll still fails after retries | The collection loop exits | No: collection stops until you notice |
| Crash after Bronze registers snapshots | Payloads load on the next run | Yes |
| Crash in the middle of a Silver chunk | The chunk is deleted and redone | Yes |
| Crash during Gold | `_state` is not advanced, so the dates are redone | Yes |
| Crash during export | The old database stays in place | Yes |
| Backlog too large for memory | Bronze or Silver fails, and retrying with the same settings doesn't reliably help. A smaller chunk alone doesn't fix it at peak | No |
| Unsupported static bundle | Every run fails before realtime is processed | No |
| Silver rebuilt but Gold `_state` kept | Gold silently skips data | No |
| Nobody runs the pipeline | The map is quietly out of date | No |

The "No" rows are explained, with evidence, in the
[learning plan](learning-plan.md#what-the-real-data-revealed).
