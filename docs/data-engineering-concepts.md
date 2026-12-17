# Data engineering concepts

What this repo teaches, shown in its own code, and what it does not teach yet.

See [architecture](architecture.md) for how the pieces fit and the [learning plan](learning-plan.md)
for what to do next.
New or rusty on the fundamentals? Start with the [crash course](data-engineering-crash-course.md).

## Contents

- [How to use the exercises](#how-to-use-the-exercises)
- [A. Getting data in safely](#a-getting-data-in-safely)
- [B. Processing reliably](#b-processing-reliably)
- [C. Reasoning about time](#c-reasoning-about-time)
- [D. Transforming and modelling](#d-transforming-and-modelling)
- [E. Trusting the output](#e-trusting-the-output)
- [Technologies](#technologies)
- [What this repo does not cover](#what-this-repo-does-not-cover)
- [Glossary](#glossary)

| Depth | Concepts |
|---|---|
| **Strong**: done properly and tested | 1, 2, 3, 5, 6, 7, 8, 9, 17 |
| **Good**: real use, room to go deeper | 4, 10, 11, 12, 13, 14, 15 |
| **Partial**: the idea is here, the practice is not | 16, 18 |

## How to use the exercises

Every concept has a "try breaking it" exercise: predict what will happen, make the change, run the
test, then open the answer. Each was run against commit `0c0b012`.

Work in a throwaway copy, never in the repo. From the repo root:

```sh
export PY="$PWD/.venv/bin/python"
mkdir ../wtb-lab
git archive HEAD | tar -x -C ../wtb-lab
cd ../wtb-lab

# Helpers used by the exercises
pt() { (cd pipelines/tests && "$PY" -m unittest "$1"); }                # pipeline test, 20-60 s
it() { (cd ingestion && "$PY" -m unittest discover -s tests -k "$1"); } # ingestion test, about 1 s
```

Undo each change before starting the next.

---

## A. Getting data in safely

### 1. Medallion architecture

**In plain words:** refine data in named stages. Bronze is what arrived, Silver is what it means, Gold
answers a question. When Gold is wrong, you can walk backwards to find where it went wrong.

[`pipelines/run.py:70-82`](../pipelines/run.py#L70-L82)

```python
lake = Lake(args.lake)
steps = []
if args.step in ("bronze", "all"):
    steps.append(("bronze", lambda: bronze.run(spark, landing, lake)))
if args.step in ("silver", "all"):
    steps.append(("silver_static", lambda: silver_static.run(spark, lake)))
    steps.append(("silver_realtime", lambda: silver_realtime.run(spark, lake)))
if args.step in ("gold", "all"):
    steps.append(("gold", lambda: gold.run(spark, lake)))
for name, step in steps:
    started = time.monotonic()
    result = step()
    LOG.info("%s done in %.1fs: %s", name, time.monotonic() - started, json.dumps(result))
```

**Watch out:** layers are contracts. Gold depends on column names that Silver promises.

**Try breaking it:** in `TYPES` in `pipelines/wtb/silver_static.py`, delete
`"arrival_time": "seconds", `.

```sh
pt test_gold.GoldTests.test_a_missing_middle_stop_breaks_the_stretch
```

<details><summary>What happens</summary>

Silver succeeds. *Gold* fails with `UNRESOLVED_COLUMN` for `arrival_seconds`. The error appears one
layer after the cause, which is normal in data pipelines.
</details>

### 2. Immutable raw data

**In plain words:** save exactly what the source sent and never edit it. Your parsing will have bugs.
With the raw bytes you can fix the bug and replay, and without them that history is gone.

[`ingestion/ingest.py:76-84`](../ingestion/ingest.py#L76-L84)

```python
    with temporary.open("wb") as output:
        for chunk in response.iter_content(chunk_size=1024 * 1024):
            output.write(chunk)
            digest.update(chunk)
            size += len(chunk)
    headers = {key: response.headers.get(key) for key in ("Content-Type", "ETag", "Last-Modified")}
if size == 0:
    raise ValueError("TfNSW returned an empty payload")
temporary.replace(payload)
```

**Watch out:** "harmless" tidying at ingestion is permanent data loss.

**Try breaking it:** change `output.write(chunk)` to `output.write(chunk.rstrip())`. Then try
`output.write(chunk[:-1])`.

```sh
it test_realtime_preserves_zero_absence_and_cancellation
```

<details><summary>What happens</summary>

`chunk[:-1]` fails with a protobuf `DecodeError`. **`rstrip()` passes**, because that test's payload
does not happen to end in a whitespace byte, although real binary can. You have found a gap in the
tests. What payload would catch it?
</details>

### 3. Atomic publish

**In plain words:** readers see all of a write or none of it. Write somewhere temporary, then rename,
and publish a "complete" marker last.

[`ingestion/ingest.py:101-104`](../ingestion/ingest.py#L101-L104)

```python
def write_json(path, value):
    temporary = path.with_suffix(".partial")
    temporary.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)
```

The same trick publishes the serving database:

[`pipelines/wtb/serving.py:103-105`](../pipelines/wtb/serving.py#L103-L105)

```python
conn.close()
os.replace(temporary, out_path)  # atomic swap: readers see the old or the new file
return counts
```

**Watch out:** object stores such as S3 have no cheap rename, so there you rely on marker files or a
table format like Delta.

**Try breaking it:** in `collect`, add `write_json(folder / "metadata.json", {})` on the line before
`details, decoded = inspect_payload(...)`.

```sh
it test_invalid_payload_never_publishes_manifest
```

<details><summary>What happens</summary>

An HTML error page is now published as a completed snapshot, and every downstream reader would trust it.
</details>

### 4. Explicit schemas

**In plain words:** declare the column types and don't let the engine guess. Inference changes with
whichever files happen to be present.

[`pipelines/wtb/bronze.py:14-27`](../pipelines/wtb/bronze.py#L14-L27)

```python
METADATA_SCHEMA = StructType([
    StructField("schema_version", LongType()),
    StructField("snapshot_id", StringType()),
    StructField("source", StringType()),
    StructField("kind", StringType()),
    StructField("source_url", StringType()),
    StructField("requested_at_utc", StringType()),
    StructField("completed_at_utc", StringType()),
    StructField("payload_file", StringType()),
    StructField("sha256", StringType()),
    StructField("size_bytes", LongType()),
    StructField("entity_count", LongType()),
    StructField("feed_timestamp", LongType()),
])
```

**Watch out:** by default Spark reads JSON in *permissive* mode, so a wrong type becomes null rather
than an error.

**Try breaking it:** change `StructField("sha256", StringType())` to
`StructField("sha256", LongType())`.

```sh
pt test_pipeline.PipelineTests.test_identical_payloads_are_decoded_once
```

<details><summary>What happens</summary>

No schema error at all. The test reports `0 != 2`, because every hash silently became null and nothing
was decoded. Quiet failures like this are why data quality checks exist.
</details>

---

## B. Processing reliably

### 5. Idempotency

**In plain words:** running a step twice leaves the same result as running it once. This is the most
important property in batch data engineering, because everything gets retried.

[`pipelines/wtb/lake.py:38-46`](../pipelines/wtb/lake.py#L38-L46)

```python
if exists(spark, path):
    current = read(spark, path).select(*keys)
    new = source.dropDuplicates(keys).join(current, keys, "left_anti").localCheckpoint(eager=True)
    condition = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
    (DeltaTable.forPath(spark, path).alias("t")
     .merge(new.alias("s"), condition)
     .whenNotMatchedInsertAll()
     .execute())
    return new
```

**Watch out:** `append` is not idempotent. `MERGE` on a key and overwriting a partition are.

**Try breaking it:** delete `.join(current, keys, "left_anti")`.

```sh
pt test_pipeline.PipelineTests.test_bronze_registers_each_completed_snapshot_once
```

<details><summary>What happens</summary>

A re-run claims it added 3 snapshots instead of 0. The `MERGE` still protects the table, but the
function now lies about what is new, and its callers rely on that answer.
</details>

### 6. Crash recovery

**In plain words:** a job can die on any line. Do the work so that it can be repeated, and only then
record it as done.

[`pipelines/wtb/silver_realtime.py:324-327`](../pipelines/wtb/silver_realtime.py#L324-L327)

```python
for i in range(0, len(shas), chunk_size):
    batch = pending.filter(F.col("sha256").isin(shas[i:i + chunk_size])).localCheckpoint(eager=True)
    handle(spark, lake, batch)
    mark_processed(spark, lake, kind, batch)  # last: marks the chunk complete
```

[`pipelines/wtb/silver_realtime.py:312-315`](../pipelines/wtb/silver_realtime.py#L312-L315)

```python
if exists(spark, path):
    shas = [r.sha256 for r in batch.select("sha256").collect()]
    DeltaTable.forPath(spark, path).delete(F.col("sha256").isin(shas))
append(df, path, ["feed_date"])
```

**Watch out:** marking first gives *at-most-once* (you lose data). Marking last gives *at-least-once*
(you repeat work). At-least-once plus idempotency behaves like exactly-once.

**Try breaking it:** replace the `DeltaTable.forPath(spark, path).delete(...)` line in
`replace_append` with `pass`.

```sh
pt test_pipeline.PipelineTests.test_retry_after_a_crash_mid_chunk_does_not_double_count
```

<details><summary>What happens</summary>

`report_count` becomes 6 instead of 3. The retry counted everything twice.
</details>

### 7. Deduplication

**In plain words:** decide what "the same" means. The same *poll* (`snapshot_id`) and the same
*content* (`sha256`) are different questions. This repo keeps every poll and decodes each content once.

[`pipelines/wtb/silver_realtime.py:123-127`](../pipelines/wtb/silver_realtime.py#L123-L127)

```python
log = lake.table("silver", f"_processed_{kind}")
if exists(spark, log):
    df = df.join(read(spark, log).select("sha256"), "sha256", "left_anti")
first = Window.partitionBy("sha256").orderBy("feed_timestamp", "snapshot_id")
return df.withColumn("_n", F.row_number().over(first)).filter("_n = 1").drop("_n")
```

**Watch out:** deduplicate too early and you lose the evidence that the source repeated itself.

**Try breaking it:** change `Window.partitionBy("sha256")` to `Window.partitionBy("snapshot_id")`.

```sh
pt test_pipeline.PipelineTests.test_identical_payloads_are_decoded_once
```

<details><summary>What happens</summary>

`2 != 1`: identical payloads are decoded twice, and every count downstream is inflated.
</details>

---

## C. Reasoning about time

### 8. Event time and processing time

**In plain words:** there are at least four clocks here.

| Clock | Example column |
|---|---|
| When it happened (event time) | `arrival_time` |
| When the source reported it | `feed_timestamp` |
| When we fetched it | `requested_at` |
| When we processed it (processing time) | `registered_at` |

There is also a business calendar, the **service day**: a 25:10 trip on Saturday runs at 01:10 on
Sunday and is still a Saturday trip.

[`pipelines/wtb/gold.py:45-48`](../pipelines/wtb/gold.py#L45-L48)

```python
def service_day_origin(date_col):
    """'Noon minus 12h' in Sydney, as a UTC timestamp: GTFS times count from here."""
    noon = F.to_utc_timestamp(F.concat(F.date_format(date_col, "yyyy-MM-dd"), F.lit(" 12:00:00")), SYDNEY)
    return noon - F.expr("INTERVAL 12 HOURS")
```

**Watch out:** it is "noon minus 12 hours" rather than midnight because on daylight-saving days those
differ by an hour. Store UTC and convert for business logic.

**Try breaking it:** change `F.hour(F.from_utc_timestamp(scheduled_from, SYDNEY))` to
`F.hour(scheduled_from)`.

```sh
pt test_gold.GoldTests.test_observations_measure_delay_added_in_sydney_hours_and_service_day_types
```

<details><summary>What happens</summary>

The 8am bus is filed under hour 21. Every "peak hour" chart would be 11 hours out.
</details>

### 9. Late and out-of-order data

**In plain words:** newer files can hold older facts. "Last one processed wins" is wrong. Compare
event timestamps.

[`pipelines/wtb/silver_realtime.py:237-239`](../pipelines/wtb/silver_realtime.py#L237-L239)

```python
newer = "s.observed_in_feed_at IS NOT NULL AND (t.observed_in_feed_at IS NULL OR s.observed_in_feed_at > t.observed_in_feed_at)"
keep = lambda col: f"CASE WHEN {newer} THEN s.{col} ELSE t.{col} END"
latest = lambda col: f"CASE WHEN s.last_reported > t.last_reported THEN s.{col} ELSE t.{col} END"
```

**Watch out:** recounts only look 2 days either side (`REPORT_WINDOW_DAYS`). Every late-data design
has a limit like this, and you should know yours.

**Try breaking it:** in `latest`, change `CASE WHEN s.last_reported > t.last_reported` to
`CASE WHEN true`.

```sh
pt test_pipeline.PipelineTests.test_arrivals_are_the_same_when_feeds_arrive_over_several_runs_out_of_order
```

<details><summary>What happens</summary>

The same inputs in a different order give a different answer (delay 60 instead of 100).
</details>

### 10. Point-in-time joins

**In plain words:** judge each event against the reference data that was true *then*. Judging
Monday's bus against Friday's timetable invents delay.

[`pipelines/wtb/gold.py:36-40`](../pipelines/wtb/gold.py#L36-L40)

```python
pairs = []
for day in dates:
    usable = [v for seen, v in versions if seen <= day]
    pairs.append((day, usable[-1] if usable else versions[0][1]))
return spark.createDataFrame(pairs, "start_date date, feed_version string")
```

**Watch out:** the same mistake in machine learning is called data leakage.

**Try breaking it:** change `usable[-1] if usable` to `usable[0] if usable`.

```sh
pt test_gold.GoldTests.test_each_service_date_uses_the_timetable_in_effect
```

<details><summary>What happens</summary>

Future dates are matched to the oldest timetable instead of the newest.
</details>

### 11. Change feeds and watermarks

**In plain words:** don't ask "what is in the table?", ask "what changed since I last looked?". Delta
keeps a numbered log of commits. The **watermark** is the last number you handled.

[`pipelines/wtb/gold.py:93-100`](../pipelines/wtb/gold.py#L93-L100)

```python
if since_version is None:  # first run: everything
    rows = read(spark, path).select("start_date").distinct().collect()
else:
    rows = (spark.read.format("delta").option("readChangeFeed", "true")
            .option("startingVersion", since_version + 1).option("endingVersion", current).load(path)
            .filter(F.col("_change_type").isin("insert", "update_postimage"))
            .select("start_date").distinct().collect())
return sorted(r.start_date for r in rows if r.start_date is not None), current
```

**Watch out:** a watermark is only meaningful for the table it was taken from. Rebuild the table and
the numbers restart, which is a [bug in this repo](learning-plan.md#6-confirmed-bugs).

**Try breaking it:** in `run`, change `changed_dates(spark, lake, read_watermark(spark, lake))` to
`changed_dates(spark, lake, None)`.

```sh
pt test_gold.GoldTests.test_only_service_dates_with_changed_arrivals_are_rebuilt
```

<details><summary>What happens</summary>

An unchanged re-run rebuilds 1 date instead of 0. The output is still correct and only the cost is
wrong, which goes unnoticed unless someone tests for it.
</details>

---

## D. Transforming and modelling

### 12. Partition overwrite

**In plain words:** split a table by a column, usually a date, and replace one slice atomically. It is
the simplest idempotent way to fix a day of data.

[`pipelines/wtb/gold.py:106-110`](../pipelines/wtb/gold.py#L106-L110)

```python
if exists(spark, path):
    listed = ", ".join(f"DATE'{d.isoformat()}'" for d in dates)
    df.write.format("delta").mode("overwrite").option("replaceWhere", f"start_date IN ({listed})").save(path)
else:
    df.write.format("delta").partitionBy("start_date").save(path)
```

**Watch out:** partition on low-cardinality columns. Partitioning by `trip_id` would create about
90,000 tiny folders.

**Try breaking it:** remove the `.option("replaceWhere", ...)` call from `write_observations`.

```sh
pt test_gold.GoldTests.test_only_service_dates_with_changed_arrivals_are_rebuilt
```

<details><summary>What happens</summary>

Writing Thursday deletes Wednesday. The job reports success.
</details>

### 13. Window functions

**In plain words:** compute across related rows without collapsing them. `lag` means "the previous
row", here the previous stop on the same trip.

[`pipelines/wtb/gold.py:60-66`](../pipelines/wtb/gold.py#L60-L66)

```python
trip = Window.partitionBy("trip_id", "start_date").orderBy("stop_sequence")
prev = lambda c: F.lag(c).over(trip)
pairs = (stops
         .select("*", prev("stop_sequence").alias("from_seq"), prev("stop_id").alias("from_stop_id"),
                 prev("arrival_delay").alias("from_delay"), prev("arrival_time").alias("from_time"),
                 prev("arrival_seconds").alias("from_seconds"), prev("method").alias("from_method"))
         .filter(F.col("stop_sequence") == F.col("from_seq") + 1))  # a gap means a missing stop
```

The same idea in SQL:

```sql
SELECT *,
       lag(arrival_delay) OVER (PARTITION BY trip_id, start_date
                                ORDER BY stop_sequence) AS from_delay
FROM arrivals;
```

**Watch out:** the previous *row* is not always the previous *stop*, because rows can be missing.

**Try breaking it:** change `.filter(F.col("stop_sequence") == F.col("from_seq") + 1)` in
`build_observations` to `.filter(F.col("from_seq").isNotNull())`.

```sh
pt test_gold.GoldTests.test_a_missing_middle_stop_breaks_the_stretch
```

<details><summary>What happens</summary>

With stop C unmeasured, a stretch B→D appears that does not exist on the route.
</details>

### 14. Multi-level aggregation

**In plain words:** `GROUPING SETS` runs several `GROUP BY`s in one query. Rollups are computed ahead
so that serving is a lookup.

[`pipelines/wtb/gold.py:134-139`](../pipelines/wtb/gold.py#L134-L139)

```python
GROUP BY GROUPING SETS (
    (route_id, direction_id, from_stop_id, to_stop_id, day_type, hour),  -- day type at an hour
    (route_id, direction_id, from_stop_id, to_stop_id, day_type),        -- day type, all hours
    (route_id, direction_id, from_stop_id, to_stop_id, hour),            -- all days at an hour
    (route_id, direction_id, from_stop_id, to_stop_id)                   -- all days, all hours
)""")
```

**Watch out:** medians can't be rolled up, so each level must come from the detail. Summing `samples`
across levels counts each observation four times.

**Try breaking it:** delete the line commented `-- all days at an hour`.

```sh
pt test_gold.GoldTests.test_all_days_at_an_hour_combines_day_types_for_that_hour_only
```

<details><summary>What happens</summary>

`KeyError: ('all', 8)`. In the app, "All days at 8am" would simply be empty.
</details>

### 15. Range-join optimisation

**In plain words:** Spark joins quickly on equality and slowly on "between". Put both sides into
buckets, join on the bucket, then apply the exact condition.

[`pipelines/wtb/gold.py:173-185`](../pipelines/wtb/gold.py#L173-L185)

```python
bucket = lambda c: F.floor(F.col(c) / GEOMETRY_BIN_METRES).cast("long")
spans = (legs.filter(has_dist)
         .select("stretch_key", "shape_id", "from_dist", "to_dist",
                 F.explode(F.sequence(bucket("from_dist"), bucket("to_dist"))).alias("bucket")))
points = (pick("shapes")
          .select("shape_id", F.col("shape_dist_traveled").alias("dist"), "shape_pt_sequence",
                  F.col("shape_pt_lon").alias("lon"), F.col("shape_pt_lat").alias("lat"))
          .filter(F.col("dist").isNotNull())
          .withColumn("bucket", bucket("dist")))
inner = (spans.join(points, ["shape_id", "bucket"])
         .filter(F.col("dist").between(F.col("from_dist"), F.col("to_dist")))
         .groupBy("stretch_key")
         .agg(F.array_sort(F.collect_list(F.struct("dist", "shape_pt_sequence", "lon", "lat"))).alias("pts")))
```

**Watch out:** a range that crosses a bucket edge must appear in every bucket it touches. That is
what `explode(sequence(...))` is for.

**Try breaking it:** replace
`F.explode(F.sequence(bucket("from_dist"), bucket("to_dist"))).alias("bucket")` with
`bucket("from_dist").alias("bucket")`.

```sh
pt test_gold.GoldTests.test_geometry_follows_the_most_common_shape_between_the_two_stops
```

<details><summary>What happens</summary>

The stretch that crosses 500 m loses the shape points past the edge, so lines would cut corners on
the map.
</details>

---

## E. Trusting the output

### 16. Data quality

**In plain words:** tests check *code* against inputs you invented. Quality checks check *today's
data*, on every run. The usual dimensions are freshness, volume, validity, uniqueness, completeness
and consistency.

[`pipelines/wtb/gold.py:81-83`](../pipelines/wtb/gold.py#L81-L83)

```python
F.when(F.unix_timestamp("arrival_time") < F.unix_timestamp("from_time"), "implausible")
.when((F.col("from_method") == "passed_report") & (F.col("method") == "passed_report"), "both_passed")
.otherwise("predicted").alias("quality"),
```

**What's missing:** this is a row-level rule. Nothing checks that data arrived today, that the row
count is normal, or that keys are unique.

**Try breaking it:** in `build_segment_delay`, change `WHERE quality != 'implausible'` to
`WHERE true`.

```sh
pt test_gold.GoldTests.test_arriving_before_the_previous_stop_is_flagged_and_left_out_of_segment_delay
```

<details><summary>What happens</summary>

One impossible row moves the median from +20 s to −600 s.
</details>

### 17. Testing with known answers

**In plain words:** with real data you don't know the right answer, so make data where you do. The
generator plants hotspots, and the pipeline has to find them.

[`ingestion/synthetic.py:131-136`](../ingestion/synthetic.py#L131-L136)

```python
for (_, a, start), (_, b, _) in zip(trip["stops"], trip["stops"][1:]):
    delay += round(rng.gauss(0, noise_seconds))
    hotspot = lookup.get((trip["route_id"], a, b))
    if hotspot and (not hotspot["peak_only"] or is_peak(origin + start)):
        delay += hotspot["extra_seconds"]
    delays.append(delay)
```

**Watch out:** a simulator only tests the assumptions you put into it. This one treats timetable
times as exact, so it could never reveal the minute-rounding problem in the real data.

**Try breaking it:** change `delay += hotspot["extra_seconds"]` to `delay += 0`.

```sh
it test_hotspot_is_the_segment_where_delay_builds_up
```

<details><summary>What happens</summary>

The test expects at least 240 s on B→C and gets random noise (−14 s).
</details>

### 18. Data contracts

**In plain words:** a written agreement on the shape and meaning of data between its producer (the
Python export) and its consumer (the .NET API).

[`contracts/serving-schema.sql:33-36`](../contracts/serving-schema.sql#L33-L36)

```sql
day_type                  TEXT    NOT NULL,  -- weekday | saturday | sunday | all
hour                      INTEGER,           -- 0-23 Sydney time; NULL = all hours
samples                   INTEGER NOT NULL,
trips                     INTEGER NOT NULL,
```

**What's missing:** the contract is not versioned, `segment_delay` has no primary key, and the column
list is repeated by hand in Python and C#.

**Try breaking it:** rename `samples` to `sample_count` in `contracts/serving-schema.sql`.

```sh
pt test_serving.ServingTests.test_export_copies_gold_delay_geometry_routes_and_metadata
```

<details><summary>What happens</summary>

`table segment_delay has no column named samples`. The producer fails before a consumer sees bad
data, which is the point of a contract.
</details>

---

## Technologies

### In the repo

| Technology | Category | Job here | Alternatives you'll meet | Worth learning deeply? |
|---|---|---|---|---|
| Python | Language | Ingestion and orchestration glue | Scala, Java | **Yes** |
| SQL | Language | `GROUPING SETS`, serving schema | None | **Yes, above all else** |
| PySpark | Distributed compute | All transformations | Snowflake, BigQuery, DuckDB, Polars | **Yes** |
| Delta Lake | Table format | ACID, `MERGE`, change feed | Apache Iceberg, Apache Hudi | **Yes** |
| Parquet | Columnar file format | What Delta stores | ORC | **Yes**, the concepts |
| GTFS and GTFS-realtime | Domain standard | Source data | None | Enough for this project |
| Protobuf | Serialisation | Realtime wire format | Avro, JSON | Basics |
| `requests` | Extraction | HTTP with retries | Airbyte, Fivetran, dlt | Basics |
| SQLite | Serving store | What the API reads | Postgres, ClickHouse, Snowflake | Basics |
| ASP.NET Core, EF Core | Application | API | FastAPI | No: software engineering |
| React, MapLibre | Application | Map | Power BI, Tableau, Superset | No: software engineering |

### How Spark runs your code

- **Transformations are lazy.** `select`, `filter` and `join` only build a plan. **Actions** such as
  `count`, `collect` and `write` execute it.
- A plan runs as **jobs**, which split into **stages** at **shuffles** (data moving between
  partitions for joins, groups and windows). Each stage runs one **task** per partition.
- `local[*]` puts the driver and executor in one JVM, which shares `spark.driver.memory` (4 GB here).
- `localCheckpoint(eager=True)` runs the plan now and keeps the result. The repo uses it to freeze
  "what is new" before writing. Keeping results costs memory: two of the three
  [out-of-memory failures on real data](learning-plan.md#1-the-pipeline-cannot-process-your-backlog-with-default-settings)
  surface at a `localCheckpoint` in Silver, and the third at a write in Bronze.
- `collect()` brings data to the driver. It is fine for a list of dates and dangerous for a table.
- A Python UDF, like the protobuf decoder, moves rows out of the JVM and back. Prefer built-in
  functions where they exist.

### What a Delta table is

```text
trip_stop_arrivals/
    part-0000...parquet                  data files, never edited
    _delta_log/
        00000000000000000000.json        commit 0: "add these files"
        00000000000000000001.json        commit 1: "remove that file, add this one"
```

The table *is* the log. That gives atomic commits, time travel and change feeds, and it is why old
files pile up until you run `VACUUM`.

---

## What this repo does not cover

Priority 1 is the next thing to learn, 4 can wait.

### Priority 1: operating a pipeline

**Orchestration.** A tool that runs steps on a schedule in dependency order, with retries, history
and backfills. Here, every step is typed by hand.
*Learn with:* Dagster (gentler, asset-based) or Airflow (more common in job ads).
*First exercise:* schedule `all` then `export` hourly.

**Data quality checks.** Assertions on each run's data that can block publishing.
*Learn with:* plain SQL assertions first, then dbt tests or Great Expectations.
*First exercise:* fail the export if Gold has duplicate keys or no rows for the latest date.

**Observability.** Knowing about a problem before a user does: freshness, volume, duration, failures.
Here, 1,502 unprocessed realtime snapshots went unnoticed.
*Learn with:* a `runs` table and one alert.
*First exercise:* alert when the newest export is more than 2 hours old.

**Storage lifecycle.** Compression, retention, compaction of small files, and cleanup.
*Learn with:* gzip or zstd, Delta `OPTIMIZE` and `VACUUM`.
*First exercise:* work out the cost of 30 days of this data in S3.

### Priority 2: engineering and modelling

**Dimensional modelling.** Facts (measurements) surrounded by dimensions (who, what, where, when).
`segment_observations` is already a fact table in all but name.
*Learn with:* the first three chapters of Kimball's *The Data Warehouse Toolkit*, then dbt.

```text
              dim_date         dim_route
                   \           /
               fact_segment_observation
                   /           \
   dim_stop (from and to)      dim_time_of_day
```

**Slowly changing dimensions.** Tracking attributes that change. The repo copies the whole timetable
per version, while **Type 2** keeps `valid_from` and `valid_to` per changed row.
*First exercise:* build an SCD2 `dim_stop` from two timetable versions.

**CI/CD and packaging.** Every push tested, every environment reproducible. There is no CI, no
container and no Python lockfile.
*Learn with:* GitHub Actions, Docker, uv.

**Backfills.** Deliberate reprocessing after a logic change. Gold only rebuilds when *data* changes,
so a fix to `inferred_arrivals` would not reach old dates.
*First exercise:* a `--from` and `--to` rebuild option.

**Spark performance.** Reading plans and finding shuffles, skew and memory pressure.
*Learn with:* the Spark UI at `localhost:4040` while a job runs, and `df.explain()`.

### Priority 3: platform

**Cloud storage and IAM.** Object storage and least-privilege identities. *Learn with:* S3 or ADLS.

**Infrastructure as code.** Infrastructure reviewed and versioned like code. *Learn with:* Terraform.

**Cloud warehouse.** Managed SQL that separates storage from compute. *Learn with:* Snowflake, as planned.

**Governance.** Catalog, ownership, lineage and permissions. Tables here are just paths.
*Learn with:* Unity Catalog, OpenLineage.

### Priority 4: specialisms

**Streaming.** Continuous processing with windows, state and watermarks. (A streaming watermark means
"how late may data be", which is related to but different from Gold's version watermark.)
*Learn with:* Kafka and Spark Structured Streaming.

**Change data capture from databases.** Reading an application database's transaction log. Delta's
change feed is the same idea inside the lake. *Learn with:* Debezium.

**Privacy.** Classifying, masking and deleting personal data. This dataset has none, so practise
elsewhere.

---

## Glossary

| Term | Meaning |
|---|---|
| ACID | Transactions that are atomic, consistent, isolated and durable |
| Anti-join | Rows on the left with no match on the right, as in "what is new?" |
| At-least-once | Work may repeat but is never lost |
| Backfill | Reprocessing a past range on purpose |
| Batch, micro-batch | Processing data in chunks, or in small frequent chunks |
| Cardinality | Number of distinct values in a column |
| CDC | Change data capture |
| CDF | Delta Change Data Feed, the row-level changes between table versions |
| Compaction | Rewriting many small files as a few large ones |
| Data lake | Files on cheap storage |
| Data warehouse | A managed analytical SQL database |
| Lakehouse | A lake with warehouse-like tables through Delta or Iceberg |
| DAG | Directed acyclic graph: steps and their dependencies |
| Dimension | A table describing the who, what, where or when |
| ELT, ETL | Transform after loading, or before |
| Fact | A table of measurements at a declared grain |
| Grain | What one row represents |
| Idempotent | Safe to repeat |
| Landing zone | Where raw files first arrive |
| Lineage | Where a value came from |
| MERGE, upsert | Update matching rows, insert the others |
| OLAP, OLTP | Databases for analysis, or for transactions |
| p50, p90 | 50% (the median) or 90% of values are at or below this |
| Partition | A physical slice of a table, or of a Spark DataFrame in memory |
| Predicate pushdown | Filtering while reading the files |
| Replay | Rebuilding outputs from raw inputs |
| SCD | Slowly changing dimension |
| Schema evolution | Changing columns over time without breaking readers |
| Service date | The operational day a trip belongs to |
| Shuffle | Moving data between Spark partitions |
| Skew | A few keys holding most of the data |
| Stretch | Two consecutive stops on a route and direction |
| Watermark | A saved "processed up to here" marker |
