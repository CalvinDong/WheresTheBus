# Data engineering crash course

A refresher on the fundamentals, using Where's The Bus as the running example.

It assumes you can program and have used SQL, but are rusty. Allow about 3 hours for Parts 1 to 5,
including the exercises. Each of those modules has the same four parts: **the idea**, **in this
project**, **the classic mistake** and a **quick check**.

[Part 6](#part-6-technologies-in-depth) is optional and goes deeper into specific technologies, with a
project for each.

This course teaches the field. For what this repo's code does, see
[data engineering concepts](data-engineering-concepts.md) and [architecture](architecture.md).

> Project numbers were measured on 17 Dec 2026 and will change as you process more data.
> External prices and limits were checked the same day.

## Contents

| Part | Module | Minutes |
|---|---|--:|
| **Foundations** | [1. The job and the lifecycle](#1-the-job-and-the-lifecycle) | 5 |
| | [2. OLTP, OLAP, rows and columns](#2-oltp-olap-rows-and-columns) | 8 |
| | [3. File and table formats](#3-file-and-table-formats) | 10 |
| | [4. Warehouse, lake and lakehouse](#4-warehouse-lake-and-lakehouse) | 6 |
| **Core skills** | [5. SQL refresher](#5-sql-refresher) | 35 |
| | [6. Data modelling](#6-data-modelling) | 20 |
| | [7. Ingestion](#7-ingestion) | 10 |
| | [8. Transformation](#8-transformation) | 8 |
| **Reliability** | [9. Retries, idempotency and backfills](#9-retries-idempotency-and-backfills) | 12 |
| | [10. Time and late data](#10-time-and-late-data) | 10 |
| | [11. Quality, testing and observability](#11-quality-testing-and-observability) | 10 |
| | [12. Orchestration](#12-orchestration) | 8 |
| **Scale** | [13. Spark](#13-spark) | 15 |
| | [14. Batch and streaming](#14-batch-and-streaming) | 8 |
| | [15. Cloud, cost, security and governance](#15-cloud-cost-security-and-governance) | 10 |
| **Putting it together** | [16. Designing a pipeline](#16-designing-a-pipeline) | 10 |
| **Technologies (optional)** | [17. Local analytics: DuckDB](#17-local-analytics-duckdb) | 15 + project |
| | [18. Warehouses: Snowflake and BigQuery](#18-warehouses-snowflake-and-bigquery) | 30 + projects |
| | [19. Lakehouses: Databricks, Delta and Iceberg](#19-lakehouses-databricks-delta-and-iceberg) | 20 + project |
| | [20. Transformation: dbt](#20-transformation-dbt) | 15 + project |
| | [21. Orchestration and ingestion tools](#21-orchestration-and-ingestion-tools) | 15 + project |
| | [22. Streaming: Kafka](#22-streaming-kafka) | 15 + project |
| | [23. Cloud platform: storage, IAM and Terraform](#23-cloud-platform-storage-iam-and-terraform) | 15 + project |
| | [Which tool would you choose?](#which-tool-would-you-choose) | 10 |
| **Reference** | [Cheat sheet](#cheat-sheet), [interview questions](#interview-questions), [further reading](#further-reading) | |

**Short on time?** Do 5, 6, 9 and 11. They matter in every data engineering job, whatever the tools.

---

# Part 1: Foundations

## 1. The job and the lifecycle

**The idea.** A data engineer turns data produced for one purpose into data that can be *trusted and
used* for another, repeatedly and without supervision.

```mermaid
flowchart LR
    A["Generate"] --> B["Ingest"] --> C["Store"] --> D["Transform"] --> E["Serve"]
    U["Underneath every step:<br/>quality, orchestration, security, cost"]
```

| Neighbouring role | Main question | Main output |
|---|---|---|
| Data engineer | Is the data there, correct and on time? | Pipelines and tables |
| Analytics engineer | Is it modelled so people can use it? | SQL models and metrics |
| Data analyst | What does it tell us? | Reports and decisions |
| Data scientist | What can we predict or infer? | Models and experiments |
| Platform engineer | Can everyone do this safely? | Infrastructure and tools |

Work backwards from the consumer. Who uses the data, for which decision, and how fresh and how right
must it be? Those answers choose the technology.

**In this project.**

| Step | Here |
|---|---|
| Generate | TfNSW publishes timetables, predictions and GPS positions |
| Ingest | [ingest.py](../ingestion/ingest.py) polls the API |
| Store | Landing files, then Delta tables |
| Transform | PySpark: Bronze → Silver → Gold |
| Serve | SQLite → .NET API → map |

**The classic mistake.** Starting from the tools ("we need Kafka") when you should start from the
question ("where do buses lose time, on a typical weekday?").

**Quick check.** Your map's question needs data that is how fresh?

<details><summary>Answer</summary>

Daily is plenty. It describes typical behaviour over weeks. *Collection* must be frequent because
predictions disappear from the feed, but *processing* doesn't have to be. Those are separate
requirements.
</details>

## 2. OLTP, OLAP, rows and columns

**The idea.** There are two very different database workloads.

| | OLTP (transactional) | OLAP (analytical) |
|---|---|---|
| Typical query | Fetch or update one order | Average over 100 million orders |
| Touches | Few rows, all columns | Many rows, few columns |
| Storage | By row | By column |
| Modelling | Normalised, to make writes safe | Denormalised, to make reads simple |
| Examples | Postgres, MySQL, SQL Server | Snowflake, BigQuery, DuckDB, ClickHouse |

```text
Row store                         Column store
[993, stop A, 12] [993, stop B, 40]    route: [993, 993]
                                       stop:  [A, B]
                                       delay: [12, 40]
```

A column store is fast for analytics for three reasons:

1. It reads only the columns you ask for.
2. Similar values sit together, so they compress well (993, 993, 993 becomes "993 × 3").
3. It keeps the minimum and maximum of each block, so whole blocks can be skipped.

**In this project.** Delta stores Parquet, which is columnar and suits scanning 1.5 million stop
updates. The API asks "one route, one filter", which is a lookup, so a row store with an index
(SQLite) suits it. **Transform in OLAP, serve lookups from something built for lookups.**

**The classic mistake.** Running analytics on the production application database, or serving a
website's point lookups straight from a data lake.

**Quick check.** Why is `SELECT *` more expensive in Parquet than in SQLite, relative to selecting
two columns?

<details><summary>Answer</summary>

SQLite reads the whole row either way, so extra columns cost little. Parquet stores each column
separately, so every extra column is more to read and decompress.
</details>

## 3. File and table formats

**The idea.** A **file format** says how bytes are arranged in one file. A **table format** says which
files currently make up a table.

| File format | Layout | Schema | Best for |
|---|---|---|---|
| CSV | Row, text | None | Exchange with humans and old systems |
| JSON | Row, text | Optional, self-describing | APIs, nested data |
| Avro | Row, binary | Travels with the file | Events and streams |
| Protobuf | Message, binary | Separate `.proto` | Service-to-service messages |
| Parquet | Column, binary | In the file | Analytics |

| Table format | What it adds to Parquet files |
|---|---|
| Delta Lake | A transaction log: atomic commits, `MERGE`, time travel, change feed |
| Apache Iceberg | The same goals through snapshots and manifests, with broad engine support |
| Apache Hudi | The same goals, designed around frequent upserts |

Table maintenance you will be asked about:

- **Compaction** (`OPTIMIZE`) rewrites many small files as fewer large ones.
- **Vacuum** deletes files the current table no longer needs, which also ends time travel to them.
- **Schema evolution** changes columns safely. Adding a nullable column is easy, while renaming or
  changing a type breaks readers.

**In this project.** All three stages of the format journey are here:

| Stage | Format | Size for the same ~22 evening polls |
|---|---|--:|
| Landing | Protobuf, uncompressed | about 60 MB |
| Bronze | The same bytes inside compressed Parquet | 28 MB |
| Silver | 1.48 million decoded rows as columns | 12 MB |

Silver is five times smaller than the raw protobuf and far easier to query. The comparison flatters
it, though: gzip alone would shrink the protobuf to about 17 MB, and Silver keeps only some fields.

**The classic mistake.** The small files problem. Every poll here creates its own folder and files,
and there are over 7,600 files under `data/` after about a day and a half. Listing and opening files
can cost more than reading them.

**Quick check.** A job overwrites a 1 TB Delta table and dies at 90%. What do readers see?

<details><summary>Answer</summary>

The old table, intact. The new files exist, but the commit that points to them was never written to
the log. `VACUUM` will remove them later.
</details>

## 4. Warehouse, lake and lakehouse

**The idea.**

| | Warehouse | Lake | Lakehouse |
|---|---|---|---|
| What it is | Managed analytical SQL database | Files on object storage | Table formats on a lake |
| Data | Structured | Anything | Anything, with tables on top |
| Schema applied | On write | On read | On write, for the tables |
| Strength | Simple, fast, governed | Cheap and flexible | One copy for SQL and Spark |
| Weakness | Cost, less suited to raw files | Becomes a "data swamp" | More to operate |
| Example | Snowflake | S3 plus files | Databricks plus Delta |

The lines are blurring: warehouses read Iceberg and lakehouses have fast SQL engines.

**In this project.** You have all three shapes.

- `data/bronze/` is a **lake**: raw files in folders.
- `data/lakehouse/` is a **lakehouse**: Delta tables.
- `data/serving/wheresthebus.db` plays the **warehouse's** serving role, later Snowflake.

**The classic mistake.** "Store everything, work out the schema later", with no catalog, owner or
retention. That is how lakes become swamps.

**Quick check.** Why keep the lake when the lakehouse tables exist?

<details><summary>Answer</summary>

To replay. If the decoder or an inference rule is wrong, you can only rebuild correctly from what
the source originally sent.
</details>

---

# Part 2: Core skills

## 5. SQL refresher

**The idea.** SQL is the most valuable skill in data engineering. Most SQL bugs don't raise errors.
They return plausible wrong numbers.

A query is *evaluated* in a different order from how it is written:

```text
Written:   SELECT  FROM  JOIN  WHERE  GROUP BY  HAVING  ORDER BY  LIMIT
Evaluated: FROM → JOIN → WHERE → GROUP BY → HAVING → window functions → SELECT → ORDER BY → LIMIT
```

That is why you can't filter on a window function in `WHERE` (it hasn't run yet), and why `WHERE`
filters rows while `HAVING` filters groups.

| Join | Keeps | Use for |
|---|---|---|
| `INNER` | Matches only | Both sides are required |
| `LEFT` | All of the left, plus matches | Optional enrichment |
| `FULL` | Everything | Reconciling two datasets |
| `CROSS` | Every combination | Building a grid, such as all dates × routes |
| Semi (`EXISTS`) | Left rows that have a match | "Routes that have data" |
| Anti (`NOT EXISTS`) | Left rows without a match | "What is new?" |

**In this project.** Open your serving database read-only from the repo root, then paste each query:

```sh
sqlite3 -readonly -header -column data/serving/wheresthebus.db
```

The table to know is `segment_delay`. **One row is a stretch × day type × hour**, and `day_type='all'`
or `hour IS NULL` mark pre-computed rollups.

### Exercise 1: NULL is not a value

Predict all four numbers before running it.

```sql
SELECT (SELECT count(*) FROM segment_delay)                    AS all_rows,
       (SELECT count(hour) FROM segment_delay)                 AS count_hour,
       (SELECT count(*) FROM segment_delay WHERE hour = NULL)  AS equals_null,
       (SELECT count(*) FROM segment_delay WHERE hour IS NULL) AS is_null;
```

<details><summary>Result and explanation</summary>

| all_rows | count_hour | equals_null | is_null |
|--:|--:|--:|--:|
| 63132 | 31660 | 0 | 31472 |

`count(column)` skips NULLs. Any comparison with NULL is *unknown*, which `WHERE` treats as false.
For the same reason `hour <> 8` silently drops every NULL row.
</details>

### Exercise 2: know the grain before you SUM

How many observations are there? One of these is wrong.

```sql
SELECT (SELECT sum(samples) FROM segment_delay) AS naive,
       (SELECT sum(samples) FROM segment_delay
         WHERE day_type = 'all' AND hour IS NULL) AS correct;
```

<details><summary>Result and explanation</summary>

| naive | correct |
|--:|--:|
| 71176 | 17794 |

Exactly four times too high, because each observation is in four rollup levels.
</details>

### Exercise 3: join fan-out

Both queries join delay to geometry. What differs?

```sql
SELECT (SELECT sum(d.samples)
          FROM segment_delay d
          JOIN segment_geometry g USING (route_id, from_stop_id)
         WHERE d.day_type = 'all' AND d.hour IS NULL) AS partial_key,
       (SELECT sum(d.samples)
          FROM segment_delay d
          JOIN segment_geometry g USING (route_id, direction_id, from_stop_id, to_stop_id)
         WHERE d.day_type = 'all' AND d.hour IS NULL) AS full_key;
```

<details><summary>Result and explanation</summary>

| partial_key | full_key |
|--:|--:|
| 18777 | 17794 |

With part of the key, some rows match several geometries and are duplicated. The total is only 5.5%
high, which is small enough to ship. Always compare totals before and after a join.
</details>

### Exercise 4: the LEFT JOIN that isn't

You want every route, with delay where it exists.

```sql
SELECT (SELECT count(DISTINCT r.route_id)
          FROM routes r
          LEFT JOIN segment_delay d ON d.route_id = r.route_id
         WHERE d.day_type = 'all') AS filter_in_where,
       (SELECT count(DISTINCT r.route_id)
          FROM routes r
          LEFT JOIN segment_delay d ON d.route_id = r.route_id AND d.day_type = 'all'
       ) AS filter_in_on;
```

<details><summary>Result and explanation</summary>

| filter_in_where | filter_in_on |
|--:|--:|
| 401 | 5836 |

Unmatched routes have `d.day_type` NULL, so filtering on it in `WHERE` removes them and turns the
left join into an inner join. Conditions on the optional side belong in `ON`.
</details>

### Exercise 5: the average of averages

```sql
SELECT round(avg(mean_delay_added), 2) AS naive,
       round(sum(mean_delay_added * samples) / sum(samples), 2) AS weighted
  FROM segment_delay
 WHERE day_type = 'all' AND hour IS NULL;
```

<details><summary>Result and explanation</summary>

| naive | weighted |
|--:|--:|
| -0.94 | -1.22 |

The naive version gives a stretch with 1 sample the same weight as one with 5. Means can be rolled up
if you keep the counts. **Medians and percentiles can't be rolled up at all.**
</details>

### Exercise 6: top one per group

The most common window function pattern. Find each route's worst stretch, then show the worst five.

```sql
WITH measured AS (
  SELECT route_id, from_stop_id, to_stop_id, median_delay_added AS med
    FROM segment_delay
   WHERE day_type = 'all' AND hour IS NULL AND samples >= 3
), ranked AS (
  SELECT *, row_number() OVER (PARTITION BY route_id
                               ORDER BY med DESC, from_stop_id) AS rn
    FROM measured
)
SELECT r.short_name, x.from_stop_id, x.to_stop_id, x.med
  FROM ranked x
  JOIN routes r USING (route_id)
 WHERE x.rn = 1
 ORDER BY x.med DESC, r.route_id
 LIMIT 5;
```

<details><summary>Result and explanation</summary>

| short_name | from_stop_id | to_stop_id | med |
|---|---|---|--:|
| 464 | 213739 | 213740 | 402.0 |
| B1 | 209913 | 209717 | 92.0 |
| 144 | 206747 | 206418 | 66.0 |
| 423 | 220655 | 2206125 | 60.0 |
| 100 | 208861 | 208863 | 59.0 |

The CTEs (`WITH`) name each step. The tie-breaker in `ORDER BY` makes the answer repeatable. Use
`rank()` instead if you want ties to share a place.
</details>

### Exercise 7: running totals and coverage

```sql
WITH by_hour AS (
  SELECT hour, sum(samples) AS samples
    FROM segment_delay
   WHERE day_type = 'all' AND hour IS NOT NULL
   GROUP BY hour
)
SELECT hour, samples,
       sum(samples) OVER (ORDER BY hour) AS running,
       round(100.0 * samples / sum(samples) OVER (), 1) AS pct
  FROM by_hour;
```

<details><summary>Result and explanation</summary>

| hour | samples | running | pct |
|--:|--:|--:|--:|
| 19 | 125 | 125 | 0.7 |
| 20 | 17634 | 17759 | 99.1 |
| 21 | 12 | 17771 | 0.1 |
| 22 | 23 | 17794 | 0.1 |

`OVER (ORDER BY ...)` gives a running total and an empty `OVER ()` gives the grand total. It also
shows that 99% of the map is one hour. **Profile coverage before trusting any metric.**
</details>

### Exercise 8: test a key

`segment_delay` has no primary key. Is its intended key really unique?

```sql
SELECT count(*) AS duplicate_keys
  FROM (SELECT 1
          FROM segment_delay
         GROUP BY route_id, direction_id, from_stop_id, to_stop_id, day_type, hour
        HAVING count(*) > 1);
```

<details><summary>Result and explanation</summary>

| duplicate_keys |
|--:|
| 0 |

It holds today, but nothing enforces it. `GROUP BY ... HAVING count(*) > 1` is the most useful data
test you can write. A `UNIQUE` index wouldn't fully protect this key, because SQLite treats NULL
hours as distinct.
</details>

### Exercise 9: read the plan

```sql
EXPLAIN QUERY PLAN SELECT * FROM segment_delay WHERE route_id = '2510_993';
EXPLAIN QUERY PLAN SELECT * FROM segment_delay WHERE lower(route_id) = '2510_993';
```

<details><summary>Result and explanation</summary>

The first is `SEARCH ... USING INDEX segment_delay_route` and the second is `SCAN segment_delay`.
Wrapping a column in a function usually stops the engine using indexes, partitions and min/max
statistics. Transform the constant, not the column.
</details>

**The classic mistake.** Adding `DISTINCT` to hide duplicates you don't understand. Find the join
that created them.

**Quick check.** Without looking: which of the nine mistakes would raise an error?

<details><summary>Answer</summary>

None. That is the point of the module.
</details>

## 6. Data modelling

**The idea.** Arrange data so that the right query is the easy one.

Design in this order (Kimball's four steps):

1. Pick the **business process**: a bus crossing a stretch.
2. Declare the **grain**: one trip × service date × stretch.
3. Choose the **dimensions**: the who, what, where and when.
4. Choose the **facts**: the measurements at that grain.

```mermaid
erDiagram
    dim_date ||--o{ fact_segment_observation : "service date"
    dim_route ||--o{ fact_segment_observation : "route"
    dim_time_of_day ||--o{ fact_segment_observation : "scheduled hour"
    dim_stop ||--o{ fact_segment_observation : "from stop"
    dim_stop ||--o{ fact_segment_observation : "to stop"
```

| Term | Meaning | Here |
|---|---|---|
| Natural key | Identifier from the source | `stop_id` |
| Surrogate key | Identifier you create | `stop_key`, one per *version* of a stop |
| Composite key | Several columns together | The four-column stretch key |
| Degenerate dimension | An ID kept on the fact | `trip_id` |
| Additive fact | Safe to sum across anything | `actual_seconds` over a trip's stretches |
| Semi-additive fact | Safe across some dimensions | An account balance: across accounts, not days |
| Non-additive fact | Never sum | Medians, ratios, percentages |

Other styles you'll hear about:

- **Third normal form (3NF):** each fact stored once. Normal for OLTP.
- **Star schema:** one fact, flat dimensions. The default for analytics.
- **One big table:** everything joined in advance. Simple and fast, but awkward to change.
- **Data Vault:** hubs, links and satellites for auditable integration of many sources.

### Slowly changing dimensions

When an attribute changes, what happens to history?

| Type | Action | History |
|---|---|---|
| 0 | Never change it | Original only |
| 1 | Overwrite | Lost |
| 2 | Close the old row, add a new one | Complete |
| 3 | Keep a "previous value" column | One step |

**In this project.** Between your two timetables, 7 stops were renamed, 27 added and 2 removed. One
real rename, modelled as Type 2:

| stop_key | stop_id | stop_name | valid_from | valid_to | is_current |
|--:|---|---|---|---|---|
| 1 | 2153486 | Unaipon Ave before Mawson Ave | 2026-12-15 | 2026-12-16 | no |
| 2 | 2153486 | Unaipon Ave at Mawson Ave | 2026-12-16 | 9999-12-31 | yes |

`valid_to` is exclusive. Try the as-of join, which needs no tables:

```sql
WITH dim_stop(stop_id, stop_name, valid_from, valid_to) AS (
  VALUES ('2153486', 'Unaipon Ave before Mawson Ave', '2026-12-15', '2026-12-16'),
         ('2153486', 'Unaipon Ave at Mawson Ave',     '2026-12-16', '9999-12-31')
), fact(service_date, stop_id) AS (
  VALUES ('2026-12-15', '2153486'), ('2026-12-16', '2153486')
)
SELECT f.service_date, s.stop_name
  FROM fact f
  JOIN dim_stop s ON s.stop_id = f.stop_id
                 AND f.service_date >= s.valid_from
                 AND f.service_date <  s.valid_to
 ORDER BY f.service_date;
```

Today the repo copies the whole timetable for each version. That means 37,759 stop rows to record 36
changes, which is simple and wasteful, and often the right first choice.

**The classic mistake.** An undeclared or mixed grain. `segment_delay` mixes four grains in one table.
That suits a serving table and is a trap for an analyst, as exercise 2 showed.

**Quick check.** Why not use `short_name` as the key of `dim_route`?

<details><summary>Answer</summary>

It isn't unique: 5,836 routes share 4,671 short names, and some names appear on 4 routes. Never key
on a display label.
</details>

## 7. Ingestion

**The idea.** Get data in completely, safely and repeatably, and change it as little as possible.

| Pattern | How it works | Catches deletes? | Main risk |
|---|---|---|---|
| Full snapshot | Copy everything each time | Yes, by comparing | Volume |
| Incremental by timestamp | `updated_at > last_seen` | No | Missed late commits |
| Incremental by ID | `id > last_seen` | No | Misses updates |
| Log-based CDC | Read the database's transaction log | Yes | More to operate |
| Events or webhooks | The source pushes to you | If it sends them | Loss while you are down |
| File drop | Files appear in a location | Depends | Reading half-written files |

API habits worth having: timeouts on every call, bounded retries with exponential backoff and jitter,
respect for `429` and `Retry-After`, pagination, and no retrying of `401` or `403`.

**In this project.** Both feeds are **full snapshots**. The timetable is a full copy, deduplicated by
hash. Trip updates are the complete current state of the network on every poll, and a stop
*disappearing* is the signal. The pipeline does its own change detection by comparing snapshots.

The [collector](../ingestion/ingest.py) gets timeouts, retries and the completion marker right. Its
weakness is that one failed poll, after retries, ends collection.

**The classic mistake.** Not knowing whether data is absent because *nothing happened* or because
*you weren't looking*. Here, stops that vanish during a collection gap are
[read as arrivals](learning-plan.md#2-many-arrivals-are-forecasts).

**Quick check.** An incremental job saves `max(updated_at)`. A transaction stamped 10:00 commits at
10:05, after your 10:03 run saved 10:02. What happens?

<details><summary>Answer</summary>

It is never picked up, because 10:00 is below the watermark. Re-read an overlap window and
deduplicate, or use log-based CDC.
</details>

## 8. Transformation

**The idea.** Turn what arrived into what is meant, in layers with one job each.

| | ETL | ELT |
|---|---|---|
| Order | Transform, then load | Load raw, then transform in place |
| Suits | Expensive storage, strict privacy rules | Cheap storage, elastic compute |
| Replay | Often impossible | Easy |

| Layer | Also called | Allowed | Not allowed |
|---|---|---|---|
| Bronze | Raw | Add metadata | Cleaning, filtering |
| Silver | Staging, cleansed | Types, deduplication, standard names, keys | Report-specific logic |
| Gold | Marts, curated | Business rules, aggregates | Parsing source formats |

Common materialisations, meaning how a model is stored:

- **View:** computed on read. Always fresh, possibly slow.
- **Table:** rebuilt each run. Simple and reliable.
- **Incremental:** only new or changed data. Fast, with more ways to be wrong.
- **Snapshot:** Type 2 history of a changing table.

**dbt** has become the standard for SQL transformation. Each model is a `SELECT` in a file, and dbt
works out the order, builds the tables, runs tests and draws the lineage. It doesn't ingest data.

**In this project.** It is ELT in PySpark. `inferred_arrivals()` behaves like a view,
`segment_delay` like a table and `segment_observations` like an incremental model.
[Phase 5](learning-plan.md#phase-5-model-it-2-weeks) rebuilds part of it in dbt.

**The classic mistake.** Business logic in the serving layer or dashboard, where it can't be tested
and gets copied. The colour thresholds here already exist in both Python and TypeScript.

**Quick check.** The source sends delay in seconds as text. Where do you cast it, and where do you
decide that over 60 means "late"?

<details><summary>Answer</summary>

Cast in Silver, because that is meaning. Decide "late" in Gold, because that is a business rule.
</details>

---

# Part 3: Reliability

## 9. Retries, idempotency and backfills

**The idea.** Every job will fail halfway, run twice and need re-running for last month. Design for
all three from the start.

| Guarantee | Order of work | On a crash |
|---|---|---|
| At-most-once | Mark done, then work | Lose data |
| At-least-once | Work, then mark done | Repeat work |
| Effectively exactly-once | At-least-once plus idempotent writes | Same result |

| Write pattern | Idempotent? | Use when |
|---|---|---|
| Append | No | Only with deduplication afterwards |
| Full overwrite | Yes | Small tables |
| Overwrite a partition | Yes | Data arrives or is recomputed by date |
| `MERGE` on a key | Yes, if the key is unique and the update is deterministic | Upserts |
| Delete, then insert by batch ID | Yes, if atomic or retried | No natural key |

Sort failures by what should happen next:

| Failure | Example | Response |
|---|---|---|
| Transient | Timeout, 503 | Retry with backoff |
| Permanent | Malformed file | Quarantine (dead-letter) and alert |
| Resource | Out of memory | Change the size, because retrying won't help |
| Logic | Wrong rule | Fix, then backfill |

A **backfill** reprocesses history deliberately. It needs retained raw data, parameters such as dates
(never "today" inside the logic), idempotent writes, and a plan for everything downstream.

**In this project.** The happy retry path is excellent: see
[idempotency](data-engineering-concepts.md#5-idempotency) and
[crash recovery](data-engineering-concepts.md#6-crash-recovery). The other rows are the gaps. A bad
bundle is retried forever, the out-of-memory chunk fails identically every time, and there is no
backfill command.

**The classic mistake.** Saved state that outlives the thing it describes. Rebuild Silver here and
Gold's saved version number makes it [skip data](learning-plan.md#6-confirmed-bugs).

**Quick check.** You improve `inferred_arrivals()` and run `all`. Which dates get the new logic?

<details><summary>Answer</summary>

Only dates whose arrivals change afterwards. Gold reacts to changed *data*, not changed *code*, so
old dates keep the old logic until you backfill.
</details>

## 10. Time and late data

**The idea.** "When" is several different questions, and mixing them up is a top source of bugs.

| Time | Question | Use for |
|---|---|---|
| Event | When did it happen? | Business metrics |
| Reported | When did the source say so? | Choosing the newest version |
| Ingestion | When did we receive it? | Freshness, debugging |
| Processing | When did we transform it? | Operations |
| Business date | Which day does it count towards? | Reporting, partitions |

Five rules:

1. Store instants in UTC, and keep the timezone name (`Australia/Sydney`) for business logic.
2. Never hard-code an offset. Sydney is +10 or +11, and two days a year aren't 24 hours long.
3. Use half-open ranges, `>= start AND < end`.
4. Order by event or report time, never by arrival order.
5. Decide how late you will accept data, and what happens after that.

The word **watermark** has two meanings:

- In batch, "I have processed up to here".
- In streaming, "I don't expect events older than this any more".

**In this project.** A bus scheduled at 25:10 on Saturday runs at 01:10 Sunday in Sydney, which is
14:10 Saturday in UTC, and it counts as a Saturday trip. The collection folders are in UTC, so an 8am
Sydney bus lands under the previous date's `hour=21`.

**The classic mistake.** Using the ingestion date as the event date. It works until the first late
file or timezone boundary. See
[event time](data-engineering-concepts.md#8-event-time-and-processing-time).

**Quick check.** Why is `BETWEEN '2026-12-16' AND '2026-12-17'` wrong for one day of timestamps?

<details><summary>Answer</summary>

It includes midnight at the start of the 17th, and consecutive days then count that instant twice.
Use `>= '2026-12-16' AND < '2026-12-17'`.
</details>

## 11. Quality, testing and observability

**The idea.** These are three different questions.

- **Testing:** is the code right? It runs when code changes.
- **Data quality:** is this data right? It runs when data changes.
- **Observability:** is the system healthy? It runs all the time.

| Quality dimension | Question | A check for this project |
|---|---|---|
| Freshness | Is it recent? | Newest export under 24 hours old |
| Volume | Is the amount normal? | Polls per hour close to 120 |
| Completeness | Is anything missing? | No collection gaps over 2 minutes |
| Uniqueness | Are there duplicates? | Exercise 8 returns 0 |
| Validity | Are values possible? | `actual_seconds >= 0` for usable rows |
| Consistency | Do the layers agree? | Serving row count equals Gold's |
| Accuracy | Is it true? | Inferred arrivals compared with GPS |

Give each check a severity: **block** publishing, **quarantine** the bad rows, or **warn**.

| Term | Meaning | Example |
|---|---|---|
| SLI | What you measure | Age of the export |
| SLO | Your target | Under 24 hours on 99% of days |
| SLA | A promise with consequences | Agreed with a customer |
| Data contract | Agreed schema and meaning | [serving-schema.sql](../contracts/serving-schema.sql) |
| Lineage | What feeds what | The architecture diagram |

**In this project.** All 79 tests pass, and the map was stale, covered one hour, counted forecasts as
arrivals and ranked timetable rounding. Every one of those is a data problem that code tests can't
see.

**The classic mistake.** Checking that the job succeeded instead of checking what it produced. A job
that processes zero rows usually succeeds.

**Quick check.** Which single check would have caught the most problems here for the least effort?

<details><summary>Answer</summary>

Freshness and coverage of the export: its age, and how many dates and hours it contains. It catches
the stale pipeline, the one-hour map and, indirectly, the out-of-memory failure.
</details>

## 12. Orchestration

**The idea.** An orchestrator answers four questions: what runs, when, in what order, and what
happens when it fails. The work is a **DAG**, a directed acyclic graph.

```mermaid
flowchart LR
    B["bronze"] --> SS["silver static"] --> G["gold"]
    B --> SR["silver realtime"] --> G
    G --> Q{"quality checks"}
    Q -->|pass| E["export"]
    Q -->|fail| A["alert, keep last good export"]
```

Holding the export back until checks pass is called **write-audit-publish**.

| Tool | Character |
|---|---|
| cron | A timer, with no dependencies or history. Fine for one job |
| Airflow | Task-based, very widely used, more to operate |
| Dagster | Asset-based ("keep this table fresh"), pleasant locally |
| Prefect | Python functions with retries and scheduling |
| Databricks Workflows | Built in, if you are on Databricks |

Vocabulary: a **task** is a step, a **run** is one execution, a **sensor** waits for something,
**catch-up** runs missed intervals, and a **concurrency limit** stops runs overlapping.

**In this project.** You are the orchestrator, and `export` is the step that gets forgotten. The
collector is different: it is a long-running service and should be supervised as one. It isn't a
scheduled batch step.

**The classic mistake.** Business logic inside the orchestrator. It should call code that also runs
and tests without it.

**Quick check.** The hourly run takes 70 minutes one day. What should happen?

<details><summary>Answer</summary>

The next run waits or is skipped (a concurrency limit of 1), and you are alerted about the duration.
Two runs writing the same Delta tables would conflict or race.
</details>

---

# Part 4: Scale

## 13. Spark

**The idea.** Spark splits data into partitions and work into tasks, and runs them in parallel.

```text
Driver                 plans the work and coordinates
Executors              hold partitions and run tasks

Application
  └─ Job               started by an action (write, count, collect)
      └─ Stage         ends where data must be shuffled
          └─ Task      one partition's worth of one stage
```

| Kind | Operations | Cost |
|---|---|---|
| Narrow | `select`, `filter`, `withColumn` | Cheap: each partition on its own |
| Wide (shuffle) | `join`, `groupBy`, windows, `distinct` | Expensive: data moves |

| Join strategy | When | Note |
|---|---|---|
| Broadcast hash | One side is small | No shuffle of the big side |
| Sort-merge | Both sides are large | Shuffles and sorts both |
| Nested loop | No equality condition | Avoid, for example by bucketing a range join |

When a job is slow or dies, look in this order:

1. **Input:** are you reading more columns, files or partitions than needed?
2. **Rows:** does a join or `explode` multiply them?
3. **Skew:** is one task far slower than the median task?
4. **Shuffle and spill:** are partitions too large for each task's memory?
5. **Driver:** is something calling `collect()` on big data?
6. **Only then** add memory or machines.

**In this project.** The out-of-memory failure is a textbook case of step 2:

- A payload is one row in Bronze and about 67,000 rows once decoded, on a quiet evening.
- A default chunk of 120 payloads is therefore at least 8 million rows, and more at peak.
- `localCheckpoint` materialises them inside a 4 GB JVM.

Cutting the cores to 2 didn't help on the first test sample. Cutting the chunk to 10 did, but that
wasn't the whole fix: on the peak hour Bronze runs out of memory before Silver starts, and with
Bronze batched, chunks of 10 still failed in Silver. **Make the unit of work smaller before making
the machine bigger, and test it on peak data.**

There is mild skew too: the busiest route has 260 samples against an average of 44.

To watch it, open `http://localhost:4040` during a run, and use `df.explain()` to see a plan. Look
for `Exchange`, which is a shuffle.

**The classic mistake.** Using Spark for data that fits on one machine. DuckDB or Polars would handle
much of this project's volume with less tuning. Spark is here so you learn it, which is a valid
reason if you can say so.

**Quick check.** 199 of 200 tasks finish in 10 seconds and one takes 20 minutes. What is it, and
would more executors help?

<details><summary>Answer</summary>

Skew. More executors won't help, because one task can only use one of them. Split the hot key
(salting), broadcast the other side of the join, or let adaptive query execution split the skewed
partition.
</details>

## 14. Batch and streaming

**The idea.** It is a spectrum of latency, and cost and complexity rise as you move right.

```text
daily batch ── hourly ── micro-batch (minutes) ── streaming (seconds or less)
simpler, cheaper                                   harder, always running
```

A log such as Kafka has a few core concepts:

- A **topic** is a named, append-only log, split into **partitions**.
- Order is guaranteed only within a partition, so choose the **key** carefully.
- An **offset** is a consumer's position, the streaming version of a watermark table.
- A **consumer group** shares out the partitions between its members.
- **Retention** lets consumers replay.

Stream processing adds **windows** (tumbling, sliding, session), **state** (what must be remembered),
**watermarks** (when state can be dropped) and **checkpoints** (how to recover).

**In this project.** Would Kafka help? Not for the current question.

| Consideration | Verdict |
|---|---|
| The source is polled about every 30 s | Streaming can't be fresher than the source |
| The question is about weeks of history | Batch |
| One consumer | No need for a log to decouple consumers |
| A future "which buses are stuck right now?" view | Streaming starts to make sense |

It is still a good learning exercise, as
[phase 7](learning-plan.md#phase-7-stretch-2-weeks), on vehicle positions.

**The classic mistake.** Hearing "real-time" and not asking "what do you do differently if it's 5
minutes old?"

**Quick check.** For vehicle positions in Kafka, what is the message key?

<details><summary>Answer</summary>

`vehicle_id`, so each bus's positions stay in order. Keying by route would also overload the
partitions holding busy routes.
</details>

## 15. Cloud, cost, security and governance

**The idea.** In the cloud you rent storage, compute and data movement separately, and every design
decision has a price.

| Need | AWS | Azure | Google Cloud |
|---|---|---|---|
| Object storage | S3 | ADLS Gen2 | Cloud Storage |
| Managed Spark | EMR, Glue | Fabric, HDInsight | Dataproc |
| Warehouse | Redshift | Fabric Warehouse | BigQuery |
| Streaming | Kinesis, MSK | Event Hubs | Pub/Sub |
| Secrets | Secrets Manager | Key Vault | Secret Manager |
| Identity | IAM | Entra ID and RBAC | IAM |

Databricks and Snowflake run on all three.

**In this project: what would the landing zone cost?** S3 in Sydney, in US dollars, using
[AWS's published prices](https://aws.amazon.com/s3/pricing/): Standard is $0.025 and Glacier Instant
Retrieval is $0.005 per GB-month.

| Scenario, collecting every ~30 s | Stored | Storage per month at that size |
|---|--:|--:|
| 30 days, uncompressed, Standard | 340 GB | about $8.50 |
| 30 days, gzipped, Standard | 100 GB | about $2.50 |
| 1 year, uncompressed, Standard | 4,150 GB | about $104 |
| 1 year, gzipped, Standard | 1,220 GB | about $30 |
| 1 year, gzipped, Glacier Instant Retrieval | 1,220 GB | about $6 |

(AWS bills binary gigabytes, so these differ slightly from the learning plan's decimal ones.)

The surprise is requests. Two files per poll on two feeds is about 11,000 writes a day, or about $1.80
a month at $0.0055 per 1,000. That approaches the cost of storing 30 compressed days, so small files
cost money as well as time.

Two rules for your roadmap:

- **Snowflake** bills compute per second with a
  [60-second minimum each time a warehouse starts](https://docs.snowflake.com/en/user-guide/cost-understanding-compute).
  Waking it every 5 minutes for a 2-second query bills at least 288 minutes a day.
- **Databricks Free Edition** is serverless-only, with size quotas and
  [restricted outbound internet](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).
  It may not be able to call TfNSW, so keep collection outside it. You also can't set driver memory,
  which makes the chunk-size fix more important.

| Security and governance | Minimum standard |
|---|---|
| Secrets | Never in Git. An environment variable locally, a secret manager in the cloud |
| Access | Least privilege, with a separate identity per job |
| Encryption | In transit and at rest |
| Personal data | Classify it, minimise it, mask it, be able to delete it |
| Catalog | Every table has an owner, a description and a grain |
| Licensing | Know what the source's terms allow you to republish |
| Retention | A written rule per layer, enforced automatically |

**The classic mistake.** No budget alert, and a cluster left running over the weekend. Set the alert
before creating anything.

**Quick check.** Which layers could you delete to save money, and which never?

<details><summary>Answer</summary>

Silver, Gold and serving can be rebuilt, and so can the Bronze tables here, from landing. Landing
can't, because the API won't replay the past. Compress and archive it. Yours currently has no backup.
</details>

---

# Part 5: Putting it together

## 16. Designing a pipeline

**The idea.** Use the same questions for a real design or an interview, in this order.

**In this project.** A worked answer:

| # | Question | This project |
|--:|---|---|
| 1 | Who uses it, for what decision? | Someone asking where buses lose time |
| 2 | How do we define the metric? | Delay added per stretch, which needs revising because of rounding |
| 3 | How fresh and how correct? | Daily. Coverage matters more than latency |
| 4 | What are the sources and their traps? | Predictions rather than arrivals, vanishing stops, no history |
| 5 | How big? | About 12 GB/day raw, at least 180 million decoded rows/day if every feed were evening-sized |
| 6 | What is the grain and key of each table? | Poll → report → arrival → observation → statistic |
| 7 | How is it ingested? | Full snapshots by polling, stored unchanged |
| 8 | How is it transformed? | Micro-batch ELT through three layers |
| 9 | How is it safe to re-run? | Keys, `MERGE`, partition overwrite, markers written last |
| 10 | How do we handle late data and backfills? | Out-of-order `MERGE`. Backfill is still missing |
| 11 | How do we know it's right? | Synthetic known answers. Data checks and GPS validation are missing |
| 12 | How is it run and watched? | By hand. Needs an orchestrator and alerts |
| 13 | How is it served? | Pre-aggregated rows behind an API |
| 14 | What does it cost, and who has access? | See module 15 |
| 15 | What would change at 10 times the size? | Compaction, smaller chunks, a cluster, incremental aggregates |

Trade-offs to say out loud:

| You can have more | If you accept more |
|---|---|
| Freshness | Cost and complexity |
| Read speed | Storage and work on write |
| Incremental efficiency | State, and the bugs that come with it |
| Flexibility (raw, schema on read) | Work and risk for every consumer |
| Managed services | Spend and lock-in |

**The classic mistake.** Presenting an architecture without the failure cases. "And when this step
fails..." is what separates experienced answers.

**Quick check.** Explain this project in 60 seconds to an interviewer, including one thing that went
wrong.

<details><summary>Example answer</summary>

"I'm learning data engineering through a lakehouse project on where Sydney buses lose time, built
with an AI coding assistant. It polls GTFS-realtime feeds and keeps the raw protobuf, then PySpark
and Delta turn predictions into inferred arrivals and delay per stop-to-stop stretch, served through
an API to a map. The batch layers are designed for safe retries and tested on synthetic data with
planted hotspots. An AI-assisted review on real data showed that the ranking is skewed by
minute-rounded timetables and that many arrivals are really forecasts, so passing tests didn't mean
trustworthy data. Next are quality gates and orchestration."

Say which parts you did yourself, and only describe findings as yours once you have reproduced them.
</details>

---

# Part 6: Technologies in depth

Parts 1 to 5 are the ideas, and they outlast any product. This part is about the products: how they
work inside, what they cost, when to use them, and a project to get your hands on each.

| Project | Module | Hours | Cost | Status of the steps here |
|---|---|--:|---|---|
| A. Reconcile Spark with DuckDB | 17 | 3-4 | Free | Starter and expected result tested |
| B. A small Snowflake warehouse | 18 | 8-10 | 30-day trial | Not run: needs an account |
| C. Bytes scanned in BigQuery | 18 | 3-4 | Free sandbox | Not run: needs an account |
| D. One hour through Databricks | 19 | 6-8 | Free Edition | Not run: needs an account |
| E. Star schema and history in dbt | 20 | 8-10 | Free | Starter and history step tested |
| F. Guard an export with Dagster | 21 | 6-8 | Free | Starter and blocking check tested |
| G. Replay GPS through Kafka | 22 | 6-8 | Free | Duplicate counts measured, Kafka not run |
| H. A bucket as code | 23 | 4-6 | Free plan, or a few dollars | Not run: needs an account |

**Suggested order: A → E → B → F**, about 25-32 hours. A and E teach the SQL and modelling that make
the 30-day Snowflake trial worth starting. After those four, follow the job ads you're interested in.

Each project gives you a starting point, steps, something to break, and a finish line. The middle is
left for you. **What you can claim** assumes you did it yourself.

Product limits were checked against official pages on 17 Dec 2026. Check again before you sign up.
Descriptions of how products compare are general guidance, not benchmarks.

### Set up the lab

The projects share a folder next to the repo, so nothing here touches the repo, its `.venv` or your
lake. The extracts are small (about 20 MB), so none of this needs the memory bugs fixed.

From the repo root:

```sh
export REPO="$PWD"
mkdir -p ../wtb-tech-lab
cd ../wtb-tech-lab
uv venv --no-project --python 3.11 .venv
uv pip install --python .venv/bin/python "duckdb==2.0.1"
```

Save this as `make_extracts.py` in the lab folder:

```python
import sys
import zipfile
from pathlib import Path

import duckdb

lake, landing = Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve()
out = Path("extracts")
out.mkdir(exist_ok=True)

db = duckdb.connect()
db.execute("INSTALL delta")
db.execute("LOAD delta")
tables = {
    "observations": "gold/segment_observations",
    "spark_delay": "gold/segment_delay",
    "routes": "silver/routes",
    "stop_updates": "silver/stop_time_updates",
}
for name, table in tables.items():
    db.execute(f"COPY (SELECT * FROM delta_scan('{lake / table}')) TO '{out / name}.parquet' (FORMAT parquet)")

bundles = sorted((landing / "gtfs_static").glob("*/*/*/feed.zip"))[:2]
for version, bundle in enumerate(bundles, 1):
    with zipfile.ZipFile(bundle) as archive:
        (out / f"stops_v{version}.csv").write_bytes(archive.read("stops.txt"))

for file in sorted(out.iterdir()):
    print(file.name, f"{file.stat().st_size / 1e6:.1f} MB")
```

```sh
.venv/bin/python make_extracts.py "$REPO/data/lakehouse" "$REPO/data/bronze"
```

It only reads your lake and landing files. The expected numbers below come from the 17 Dec 2026 data.

dbt and Dagster collect anonymous usage statistics by default. Project F's setup turns Dagster's off.
For dbt, run this in each terminal before using it:

```sh
export DBT_SEND_ANONYMOUS_USAGE_STATS=false DO_NOT_TRACK=1
```

## 17. Local analytics: DuckDB

**What it is.** An analytical database that runs inside your process, like SQLite for OLAP. There is
no server: you import it and query files.

**How it works inside.**

- **Columnar:** it reads only the columns a query needs.
- **Vectorised:** it processes batches of about 2,000 values at a time, which keeps the CPU efficient.
- **Parallel on one machine:** it uses all your cores, without a driver, executors or JVM.
- **Larger than memory:** many operations spill to disk when they outgrow RAM.
- **Pushdown:** filters and columns are pushed into Parquet, so row groups whose min/max can't match
  are skipped.

Layout decides how well that last point works. On this project's 1.48 million stop updates, filtering
to one route scanned **29 of 29 row groups** in a shuffled copy and **1 of 29** in a copy sorted by
route. It is the same idea as Snowflake's pruning and Delta's data skipping.

**What drives cost.** The software is free, so the limits are one machine's memory, disk and cores.

| Use it when | Avoid it when |
|---|---|
| The data fits on one machine | Many processes must write at once |
| Developing and testing SQL | You need a shared, governed server |
| A pipeline step over Parquet | The work needs a cluster |
| Reconciling another system's output | An app needs high-concurrency point lookups |

**How it compares.**

| Tool | Shape | Pick it for |
|---|---|---|
| DuckDB | In-process SQL, OLAP | SQL over files on one machine |
| Polars | In-process DataFrame library | Python pipelines written as expressions |
| pandas | In-process DataFrame library | Small data and a huge ecosystem |
| Postgres | Server, OLTP | Applications, serving, many small reads and writes |
| Spark | Distributed engine | Work too big or too slow for one machine |

**What interviewers ask.**

<details><summary>When would you choose DuckDB over Spark?</summary>

When it fits on one machine, which is more often than people assume. It starts faster, costs less and
is simpler to debug. Spark earns its complexity with scale or an existing platform.
</details>

<details><summary>Can you query a Delta table by globbing its Parquet files?</summary>

Not safely. The folder can hold files that the log has removed, so you'd read deleted or duplicate
rows. Use a reader that understands the log, such as `delta_scan`.
</details>

### Project A: Reconcile Spark with DuckDB

**Goal:** rebuild `gold/segment_delay` in SQL and prove that it matches Spark's, row for row. Checking
one engine against another is how real migrations are signed off.

**Start:** open a SQL session with Python.

```python
import duckdb

db = duckdb.connect("lab.duckdb")
print(db.execute("SELECT quality, count(*) FROM 'extracts/observations.parquet' GROUP BY ALL").fetchall())
```

**Steps.**

1. Write the aggregate from scratch: samples, median, p90 and mean at the four rollup levels.
2. Full-join it to `extracts/spark_delay.parquet` on the whole key.
3. Count rows only on the left, only on the right, and different for each measure.
4. Write two copies of `stop_updates`, one shuffled and one sorted by `route_id`, with
   `ROW_GROUP_SIZE 50000`. Compare `EXPLAIN ANALYZE` for a one-route filter.

<details><summary>Hint: the medians don't match</summary>

Which median is it? Interpolating (`quantile_cont`) and picking an actual value (`quantile_disc`) are
different definitions. The first disagrees with Spark on 5,448 rows here.
</details>

<details><summary>Hint: half the rows are missing from the join</summary>

`hour` is NULL on rollup rows. Compare it with `IS NOT DISTINCT FROM`. A plain `=` matches only 31,660.
</details>

**Break it:** remove the `implausible` filter and see which check notices first.

**Done when:** all 63,132 rows match on samples, median and p90, with the mean equal to within rounding.

**What you can claim:** "I reimplemented a Spark aggregate in DuckDB and reconciled it exactly,
including percentile definitions and null keys."

## 18. Warehouses: Snowflake and BigQuery

**What a warehouse is.** A managed SQL database built for analytics. You bring tables and queries. It
handles files, statistics, concurrency, security and recovery. Modern ones **separate storage from
compute**, so you can keep a lot of data cheaply and pay for compute only while you use it.

### Snowflake in depth

```mermaid
flowchart TD
    CS["Cloud services<br/>login, optimiser, metadata"]
    CS --> W1["Load warehouse<br/>X-Small"]
    CS --> W2["Transform warehouse<br/>Medium"]
    CS --> W3["BI warehouse<br/>Small"]
    W1 --> S[("Shared storage<br/>micro-partitions")]
    W2 --> S
    W3 --> S
```

**The three layers.**

- **Storage:** compressed, columnar data on cloud object storage, managed by Snowflake.
- **Virtual warehouses:** the compute. A "warehouse" is a cluster you can start, stop and resize, and
  it holds no data. Several can read the same table without slowing each other down.
- **Cloud services:** the brain, which handles metadata, optimisation, transactions and access control.

**Micro-partitions and pruning.** Tables are split automatically into
[micro-partitions of 50-500 MB uncompressed](https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions),
each with the range of values per column. A filter lets Snowflake skip partitions that can't match.
Three consequences:

- Load order matters, because data loaded by date prunes well on date.
- A table of a few megabytes is one partition, so there's nothing to prune.
- A clustering key re-sorts in the background **and costs credits**, so it suits very large tables
  with a consistent filter.

**Scaling up or out.**

| Problem | Action |
|---|---|
| One query is slow and spills to disk | Scale **up** to a larger size |
| Many queries are queued | Scale **out** with a multi-cluster or separate warehouse |
| One query scans everything | Neither. Fix the filter or the layout |

Each size up doubles the rate. On
[Gen1](https://docs.snowflake.com/en/user-guide/warehouses-overview), X-Small is 1 credit an hour,
Small 2 and Medium 4. New warehouses default to
[Gen2 where it's available](https://docs.snowflake.com/en/user-guide/warehouses-gen2), which has
different rates and turns on Query Acceleration, a feature billed separately.

**Three kinds of caching.**

| Cache | What it reuses | Lasts |
|---|---|---|
| [Query result](https://docs.snowflake.com/en/user-guide/querying-persisted-results) | The exact result, with no warehouse compute | 24 hours, extended on reuse up to 31 days |
| Warehouse | Table data on the cluster's local disk | Until it suspends |
| Metadata | Counts, minimums and maximums | Always maintained |

**Features to know by name.**

| Feature | What it does | The catch |
|---|---|---|
| Stage and `COPY INTO` | Bulk load from files, remembering what it loaded | Load history expires, so it isn't permanent deduplication |
| Snowpipe | Loads files as they arrive | Billed separately |
| [Stream](https://docs.snowflake.com/en/user-guide/streams-intro) | An offset into a table's changes, like Gold's `_state` | Goes stale if not consumed within retention |
| Task | Scheduled or triggered SQL | Keeps spending until you suspend it |
| Dynamic table | You declare a query and a target lag, and it refreshes | Less control, and refresh costs |
| [Time Travel](https://docs.snowflake.com/en/user-guide/data-time-travel) | Query or restore the past | 1 day by default, up to 90 on Enterprise |
| Zero-copy clone | An instant copy that shares storage | Costs storage as it diverges |
| VARIANT | Semi-structured values such as JSON | Type the important fields |
| Roles | Privileges go to roles, and roles to users | Don't work as ACCOUNTADMIN |

Keys are a trap: on standard tables, primary, unique and foreign keys are **not enforced**. Only
`NOT NULL` is. You still need the uniqueness test from exercise 8.

**What drives cost.** Warehouse running time × size, then storage including Time Travel, then
serverless features. Each start bills
[at least 60 seconds](https://docs.snowflake.com/en/user-guide/cost-understanding-compute). The big
levers are auto-suspend, separate warehouses by workload, resource monitors and reading less.

| Use it when | Avoid it when |
|---|---|
| Analysts and engineers share SQL tables | An app needs millisecond single-row transactions |
| Workloads need isolating from each other | The data is small and one person uses it |
| You want very little infrastructure work | The work is mostly custom code over raw files |

### BigQuery in depth

**The big difference: there is no warehouse to start.** You submit SQL and Google assigns *slots*
(units of compute). On-demand pricing charges for **bytes processed**, and capacity pricing for slots.

- `SELECT *` costs money, because it reads every column.
- On a table that isn't clustered,
  [`LIMIT` doesn't reduce what you pay](https://docs.cloud.google.com/bigquery/docs/best-practices-costs).
- A dry run shows the bytes before you spend them.
- **Partition** on the main date or range filter, then **cluster** on the next most common filters.
- On-demand queries bill a [minimum of 10 MB per table referenced](https://cloud.google.com/bigquery/pricing).
- Nested and repeated fields are normal, and can avoid joins.

### How warehouses compare

| | Snowflake | BigQuery | Redshift | Microsoft Fabric Warehouse |
|---|---|---|---|---|
| You manage | Warehouse sizes | Almost nothing, or slots | A cluster, or serverless limits | A shared capacity |
| You pay for | Credits while running | Bytes or slots | Nodes or serverless capacity | Capacity units |
| Layout levers | Load order, clustering | Partitioning, clustering | Sort and distribution keys | Largely automatic |
| Natural home | Any of the three clouds | Google Cloud | AWS | Azure and Power BI |
| Classic surprise | A warehouse left running | One huge scan | Skew from a poor distribution key | One workload starving the capacity |

Fabric has no project here because its
[60-day trial isn't guaranteed](https://learn.microsoft.com/en-us/fabric/fundamentals/fabric-trial)
and normally needs a work or school account. Take it on if the ads you read ask for it. The ideas
transfer.

**What interviewers ask.**

<details><summary>Explain Snowflake's architecture.</summary>

Shared storage, independent compute clusters and a services layer. Then say why it matters: workloads
are isolated, compute can stop, and there is one copy of the data.
</details>

<details><summary>A Snowflake query is slow. What do you check?</summary>

The query profile: partitions scanned against the total, exploding joins, spill, then queueing. Only
spill argues for a bigger size, and only queueing for more clusters.
</details>

<details><summary>The bill doubled. Where do you look?</summary>

Credits by warehouse and by day, then queries by time and user, idle time, new tasks and serverless
features. In BigQuery, bytes processed by query and user.
</details>

<details><summary>How would you load changes incrementally in Snowflake?</summary>

A stream with a task that MERGEs, or a dynamic table if a target lag is enough. Mention staleness and
idempotency.
</details>

### Project B: A small Snowflake warehouse

**Not run:** this needs an account. The [trial](https://docs.snowflake.com/en/user-guide/admin-trial-account)
is 30 days or US$400 of credits, whichever ends first, with no card required. Do projects A and E
before you sign up.

**Goal:** load Gold, model it, and explain what each query cost.

**Start:** create a budget limit before anything else.

```sql
-- Snowflake
USE ROLE ACCOUNTADMIN;
CREATE RESOURCE MONITOR wtb_limit WITH CREDIT_QUOTA = 20
  TRIGGERS ON 80 PERCENT DO NOTIFY
           ON 100 PERCENT DO SUSPEND;
CREATE WAREHOUSE wtb_wh WITH WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE ENABLE_QUERY_ACCELERATION = FALSE
  RESOURCE_MONITOR = wtb_limit;
CREATE DATABASE wtb;
```

**Steps.**

1. Create a `wtb_engineer` role with only what it needs, and work as that from here on.
2. Upload `observations.parquet` and `routes.parquet` through Snowsight or a stage with `COPY INTO`.
   Reconcile to 18,156 and 5,836 rows.
3. Build `fact_segment_observation` with date, route and time-of-day dimensions, and test every key.
4. Add a stream on the raw table and a `MERGE` that consumes it. Insert one row, run it twice and
   explain the second result.
5. Your tables are too small to show pruning, so use `SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.ORDERS`. Run
   `ALTER SESSION SET USE_CACHED_RESULT = FALSE`, then compare partitions scanned for a date range, the
   same month written with `TO_CHAR(...)`, and no filter.
6. Delete some rows, recover them with Time Travel, and find the credits you used in cost management.

**Break it:** insert a duplicate key into a column declared `PRIMARY KEY`. Then suspend every task.

<details><summary>Hint: the columns can't be found after loading Parquet</summary>

Check the case. Snowflake upper-cases unquoted names and Parquet's are lower case. Look at
`MATCH_BY_COLUMN_NAME`.
</details>

**Done when:** the totals reconcile, you have a table of query → partitions scanned → time, and you
can state your credit use.

**What you can claim:** "I built a small dimensional warehouse in a Snowflake trial, with roles,
incremental merge and cost controls." Say *trial*. It isn't production experience.

### Project C: Bytes scanned in BigQuery

**Not run:** this needs a Google account. The
[sandbox](https://docs.cloud.google.com/bigquery/docs/sandbox) is free and has sharp edges: **10 GiB
of storage for the lifetime of the account, no DML (so no `MERGE`), and tables and partitions expire
after 60 days.**

**Goal:** predict what a query will scan before running it.

**Start:** create a dataset `wtb`, upload `stop_updates.parquet` as `stop_updates`, then:

```sql
-- BigQuery
CREATE TABLE wtb.stop_updates_partitioned
PARTITION BY RANGE_BUCKET(stop_sequence, GENERATE_ARRAY(0, 150, 5))
CLUSTER BY route_id
AS SELECT * FROM wtb.stop_updates;
```

**Steps.**

1. For each of these, write down your guess and then the validator's bytes: `SELECT *`, two columns,
   `LIMIT 10`, and a `stop_sequence` filter on each table.
2. Run them and compare bytes processed with bytes billed.
3. Wrap the partition column in a function and see what happens to pruning.

**Break it:** think through partitioning by `feed_date`, then doing this project in March 2027. What
happens to December's partitions in a sandbox?

<details><summary>Answer</summary>

They are older than 60 days, so they expire. The table can load successfully and be empty. That's why
the starter partitions on an integer.
</details>

**Done when:** you have a table of query → guessed → processed → billed, and can explain each gap.

**What you can claim:** "I've used partitioning, clustering and dry runs to control BigQuery scan
cost on a small dataset."

## 19. Lakehouses: Databricks, Delta and Iceberg

**What it is.** Warehouse behaviour (transactions, SQL, governance) over open files that several
engines can read.

```text
Catalog        names, permissions, lineage      Unity Catalog, Glue, Polaris
Table format   which files are the table        Delta, Iceberg
File format    bytes                            Parquet
Storage        objects                          S3, ADLS, Cloud Storage
Engines        compute, interchangeable         Spark, Databricks SQL, Trino, DuckDB
```

**Delta inside.**

- **The log:** each commit lists files added and removed. Readers replay it from the last checkpoint.
- **Optimistic concurrency:** writers commit and fail or retry on a conflict. There is no table lock.
- **Deletes and updates:** rewrite whole files (copy-on-write), or mark rows in **deletion vectors**
  and tidy up later (merge-on-read).
- **Data skipping:** file-level min/max values, improved by compaction, Z-order or liquid clustering.
- **Maintenance:** `OPTIMIZE` compacts and `VACUUM` reclaims, which also limits how far back change
  feeds and time travel reach.

**Databricks is more than Spark.**

| Piece | What it is | Roughly equivalent here |
|---|---|---|
| Unity Catalog | `catalog.schema.table`, permissions, lineage | Your path-based tables |
| Volumes | Governed folders for files | `data/bronze/` |
| Serverless or classic compute | Spark you don't, or do, configure | `local[*]` with 4 GB |
| Lakeflow Jobs (formerly Workflows) | Scheduling and dependencies | You, typing `run.py all` |
| Auto Loader | Incremental file ingestion | `register_snapshots` |
| Lakeflow pipelines | Declarative tables with quality rules | Your Silver and Gold code |
| SQL warehouse | Compute for SQL and BI | SQLite export, partly |
| Photon | A faster native engine | The JVM engine |

**What drives cost.** DBUs (a compute unit, priced by workload type), plus the cloud machines on
classic compute, plus storage. Scheduled jobs are much cheaper on job compute than on an interactive
cluster left running.

| Use it when | Avoid it when |
|---|---|
| Heavy Python or Spark transformation | The team only writes SQL at modest scale |
| Files, streaming and ML sit beside tables | Nobody can own a platform |
| Open formats and several engines matter | One machine would do |

**How it compares.**

| Tool | What it is | Pick it for |
|---|---|---|
| Delta | Table format | Databricks and Spark-centred platforms |
| Iceberg | Table format | Many engines and vendors. It tracks snapshots through manifests and can change partitioning without rewriting |
| Trino | Query engine, with no storage | Interactive SQL across lakes and databases |
| Athena | Managed Trino-style service on AWS | Occasional SQL over S3 |

**What interviewers ask.**

<details><summary>Databricks or Snowflake?</summary>

They overlap heavily now. Decide by the team (code or SQL), the workloads, the existing platform and
the operating effort. Then give your pick for the scenario.
</details>

<details><summary>How does Delta give ACID on object storage?</summary>

Immutable data files, plus an ordered log whose commits are atomic, with conflict detection.
</details>

<details><summary>Delta or Iceberg?</summary>

The same problem. Choose by which engines and catalog must write to it, not by feature lists.
</details>

### Project D: One hour through Databricks

**Not run:** this needs an account. [Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
is serverless only, with quotas and restricted internet access, so upload files rather than calling
TfNSW from it.

**Goal:** a small Bronze → Silver → Gold that you write yourself, as governed tables. **Don't port the
repo.** It assumes local paths and a configurable driver, and
[serverless](https://docs.databricks.com/aws/en/compute/serverless/limitations) uses Spark Connect,
without RDDs and several caching APIs.

**Start:** create a volume and upload the `feed.pb` and `metadata.json` files from
`data/bronze/gtfs_realtime/date=2026-12-16/hour=14/`. It's 41 snapshots and 6.5 MB. Keep each
snapshot's folder, as the file names repeat. Then, in a notebook:

```text
%pip install gtfs-realtime-bindings
```

**Steps.**

1. Bronze: read the files with `binaryFile` into a managed table.
2. Silver: write a decoder UDF for `trip_id`, `stop_sequence` and `arrival_delay` only.
3. Gold: the average delay by route. Don't infer arrivals, because this is about the platform.
4. Make the second run add nothing.
5. Schedule it as a job, then read `DESCRIBE HISTORY`, query an older version and open the lineage view.

**Break it:** append twice, find it in the history, and restore the earlier version.

**Done when:** a re-run adds 0 rows and you can show lineage from Gold back to Bronze.

**What you can claim:** "I built a small medallion pipeline on Databricks Free Edition with Unity
Catalog tables and a scheduled job."

## 20. Transformation: dbt

**What it is.** Software engineering for SQL. You write `SELECT` statements. dbt works out their
order, creates the tables, tests them and documents them, all inside your warehouse or DuckDB.

**How it works inside.**

1. It reads every model and finds the `ref()` and `source()` calls.
2. Those references form the DAG.
3. It renders the Jinja templates into plain SQL.
4. It wraps each `SELECT` in the DDL or DML for that model's materialisation.
5. It runs them in order and records the results as artifacts.

**What to know.**

| Piece | Use |
|---|---|
| Layers | `staging` (one per source, rename and cast), `intermediate`, `marts` (facts and dimensions) |
| Materialisations | View, table, incremental, ephemeral, snapshot |
| Incremental strategies | Append, merge, delete+insert, insert overwrite, microbatch |
| Data tests | A query that returns failing rows: unique, not null, relationships, your own |
| Unit tests | Fixed input rows and expected output, for logic |
| Contracts | Enforce a model's columns and types |
| `dbt build` | Runs and tests in DAG order, skipping what's downstream of a failure |
| State selection | Build only what changed, in CI |

**Versions.** [dbt v2](https://docs.getdbt.com/blog/dbt-core-v2-is-here) is built on the newer Fusion
foundations. `pip install dbt` gave 2.0.20 when tested, while `pip install dbt-duckdb` gave the older
dbt Core 1.12. Many tutorials and workplaces are still on 1.x. The concepts are the same.

**What drives cost.** The warehouse compute its SQL uses. Full rebuilds of big tables are the usual
culprit.

| Use it when | Avoid it when |
|---|---|
| Transformations are SQL in a warehouse | You need to extract from APIs |
| Several people share models | The logic is naturally code, like decoding protobuf |
| You want tests and lineage cheaply | You need low-latency event processing |

**How it compares.** SQLMesh covers similar ground, with more built-in understanding of state and
virtual environments. Databricks and Snowflake have native declarative options (Lakeflow pipelines,
dynamic tables) that are simpler if you're committed to that platform.

**What interviewers ask.**

<details><summary>Why use ref() instead of the table name?</summary>

It creates the dependency and resolves to the right schema in each environment.
</details>

<details><summary>When would you make a model incremental?</summary>

When a full build is too slow or costly, and not before. Then define the unique key, the lookback for
late data and how to full-refresh.
</details>

<details><summary>How does a dbt snapshot relate to SCD Type 2?</summary>

It produces Type 2 rows by comparing the source at each run. It only sees changes that exist at run
time, so it misses any between runs.
</details>

### Project E: Star schema and history in dbt

**Goal:** tested marts from your observations, and a stop dimension with real history.

**Start:** in the lab folder, give dbt its own environment.

```sh
uv venv --no-project --python 3.11 .venv-dbt
uv pip install --python .venv-dbt/bin/python "dbt==2.0.20"
mkdir -p wtb_dbt/models
```

Create these five files.

`wtb_dbt/dbt_project.yml`

```yaml
name: wtb_lab
config-version: 2
profile: wtb_lab
```

`wtb_dbt/profiles.yml`

```yaml
wtb_lab:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: wtb.duckdb
```

`wtb_dbt/models/stg_observations.sql`

```jinja
select *
from read_parquet('../extracts/observations.parquet')
where quality <> 'implausible'
```

`wtb_dbt/models/stg_stops.sql`

```jinja
select stop_id, stop_name, stop_lat, stop_lon
from read_csv('../extracts/stops_v{{ var("version", 1) }}.csv', header = true, all_varchar = true)
```

`wtb_dbt/models/schema.yml`

```yaml
models:
  - name: stg_stops
    columns:
      - name: stop_id
        data_tests: [not_null, unique]

snapshots:
  - name: dim_stop_history
    relation: ref('stg_stops')
    config:
      unique_key: stop_id
      strategy: check
      check_cols: [stop_name, stop_lat, stop_lon]
      hard_deletes: invalidate
```

Load the first timetable, then the second:

```sh
cd wtb_dbt
../.venv-dbt/bin/dbt run --profiles-dir .
../.venv-dbt/bin/dbt snapshot --profiles-dir .
../.venv-dbt/bin/dbt run --profiles-dir . --select stg_stops --vars '{version: 2}'
../.venv-dbt/bin/dbt snapshot --profiles-dir . --vars '{version: 2}'
../.venv-dbt/bin/dbt test --profiles-dir . --vars '{version: 2}'
cd ..
```

`dim_stop_history` should have **37,768 rows, 9 of them closed**: 7 renames and 2 removals.

**Steps.**

1. Predict those two numbers from module 6 before you query them.
2. Build `dim_date`, `dim_route`, `dim_time_of_day` and `fact_segment_observation`.
3. Test the fact's composite key and every relationship to a dimension.
4. Build `mart_segment_delay` and reconcile it with Spark, as in project A.
5. Make the fact incremental, and show that two runs equal one full refresh.

**Break it:** join the fact to `dim_stop_history` as of each service date. Why does nothing match?

<details><summary>Answer</summary>

`dbt_valid_from` is when you *ran* the snapshot, not when the timetable changed, so every fact is
earlier than every version. Snapshots can't recreate history they didn't witness. Build this
dimension from the known version dates, or use a source timestamp.
</details>

**Done when:** `dbt build` passes, the mart reconciles, and your as-of join loses no facts.

**What you can claim:** "I built and tested a star schema in dbt on DuckDB, including Type 2 history
and an incremental model."

## 21. Orchestration and ingestion tools

### Orchestrators

**How they work inside.** A scheduler decides what is due, an executor starts it somewhere, a metadata
database records every state change, and a UI reads that database. Retries, history and backfills all
come from that record.

| | Airflow | Dagster |
|---|---|---|
| Centre of the model | Tasks: "run this" | Assets: "this table should exist" |
| Dependencies | Between tasks | Between pieces of data |
| Quality checks | Usually another task | Attached to the asset, and can block |
| Backfills | By logical date and data interval | By asset partition |
| Strength | Very widely used, many integrations | Lineage, testing, local development |
| Typical trap | Heavy code at DAG parse time | Modelling every tiny step as an asset |

Airflow words you'll be asked about: **DAG, operator, sensor, hook, XCom** (small messages between
tasks, never datasets), **pool** and **catch-up**. A run's **logical date** identifies it and is not
necessarily when it executes, so use it, and not "now", in your logic.

**What drives cost.** Always-on scheduler, database and workers, and your time operating them. Managed
versions trade that for a fee.

| Use one when | Avoid one when |
|---|---|
| Several steps depend on each other | It is one job, and cron with an alert will do |
| You need backfills and history | The process is a long-running service, like the collector |
| People need to see what failed | You need sub-second reactions |

Try Airflow if the ads name it. Its
[quick start](https://airflow.apache.org/docs/apache-airflow/stable/start.html) runs without Docker.
The Docker Compose version wants
[at least 4 GB for Docker](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html),
which is a lot on a 16 GB laptop that also runs Spark.

### Ingestion tools

| Tool | Shape | Pick it for | Catch |
|---|---|---|---|
| Fivetran | Managed connectors | Standard SaaS and databases, little effort | Usage-based price grows with changed rows |
| Airbyte | Connectors, self-hosted or cloud | Breadth, control | You operate it, and connector quality varies |
| dlt | Python library | Custom APIs, schema evolution, state in code | You own the code |
| Debezium | Log-based CDC | Database changes as events | Operating it, usually with Kafka |
| Your own code | `ingest.py` | Unusual feeds, raw bytes | You build every retry and alert |

Your collector is a fair case for custom code: the binary payload must be kept exactly as sent.

**What interviewers ask.**

<details><summary>Airflow or Dagster?</summary>

Airflow for ubiquity and existing skills, Dagster for asset lineage and checks. The concepts carry
across.
</details>

<details><summary>How do you stop bad data being published?</summary>

Write, audit, publish: build somewhere unpublished, run blocking checks, then swap.
</details>

<details><summary>Build or buy a connector?</summary>

Buy the commodity ones. Build when it's unusual, the price is wrong or fidelity matters. Count the
maintenance.
</details>

### Project F: Guard an export with Dagster

**Goal:** an export that can't publish bad data, and that you'd notice failing.

**Start:**

```sh
uv venv --no-project --python 3.11 .venv-dagster
uv pip install --python .venv-dagster/bin/python "dagster==1.13.34" "dagster-webserver==1.13.34" "duckdb==2.0.1"
mkdir -p dagster-home
printf 'telemetry:\n  enabled: false\n' > dagster-home/dagster.yaml
export DAGSTER_HOME="$PWD/dagster-home"
```

`DAGSTER_HOME` is where run history and settings live, so repeat that `export` in each new terminal.

Save as `lab_assets.py` in the lab folder:

```python
import os

import dagster as dg
import duckdb

SOURCE = os.environ.get("SOURCE", "extracts/observations.parquet")


@dg.asset
def observations() -> dg.MaterializeResult:
    rows = duckdb.execute(f"SELECT count(*) FROM '{SOURCE}'").fetchall()[0][0]
    return dg.MaterializeResult(metadata={"rows": rows})


@dg.asset_check(asset=observations, blocking=True)
def covers_enough_hours() -> dg.AssetCheckResult:
    hours = duckdb.execute(f"SELECT count(DISTINCT hour) FROM '{SOURCE}'").fetchall()[0][0]
    needed = int(os.environ.get("MIN_HOURS", "3"))
    return dg.AssetCheckResult(passed=hours >= needed, metadata={"hours": hours})


@dg.asset(deps=[observations])
def export() -> None:
    duckdb.execute(f"COPY (SELECT * FROM '{SOURCE}') TO 'extracts/published.parquet' (FORMAT parquet)")


defs = dg.Definitions(assets=[observations, export], asset_checks=[covers_enough_hours])
```

Run it, then make it fail:

```sh
.venv-dagster/bin/dagster asset materialize -f lab_assets.py --select '*'
MIN_HOURS=24 .venv-dagster/bin/dagster asset materialize -f lab_assets.py --select '*'
```

The first succeeds. The second fails at the check and leaves `published.parquet` untouched. (This
command prints a "superseded" warning and still works.) For the UI, run
`.venv-dagster/bin/dagster dev -f lab_assets.py`.

**Steps.**

1. Split export into write, audit and publish, with an atomic rename.
2. Add checks for unique keys, volume and freshness.
3. Add a schedule, a concurrency limit of 1 and a failure alert.
4. Partition by service date and backfill one day.
5. Only then wrap the real `run.py export`, pointed at a test output with `--out`.

**Break it:** the starter's check passes with 99% of the data in one hour, because it counts distinct
hours. Write one that catches that.

**Done when:** a bad input leaves the last good export in place and you get told about it.

**What you can claim:** "I orchestrated an export in Dagster with blocking quality checks, scheduling
and backfills."

## 22. Streaming: Kafka

**What it is.** A distributed, durable, append-only log. Producers append, and consumers read at
their own pace and remember how far they got.

```mermaid
flowchart LR
    P["Producer<br/>key = vehicle_id"] --> T0["Partition 0"]
    P --> T1["Partition 1"]
    P --> T2["Partition 2"]
    T0 --> A["Consumer A"]
    T1 --> A
    T2 --> B["Consumer B"]
```

A and B are one consumer group, so each partition has one reader among them. A second group would
independently read all three.

**How it works inside.**

- **Order** holds within a partition. The key chooses the partition.
- **Parallelism** is capped by the partition count. A fourth consumer in a group of three partitions
  sits idle. Adding partitions later changes where keys land.
- **Durability** comes from replication. A leader takes writes and in-sync replicas copy them.
  `acks=all` with `min.insync.replicas` is the usual safe setting.
- **Offsets** record progress. Committing before processing can lose data, and committing after can
  repeat it. It's `mark_processed` again.
- **Retention** deletes by age or size, or **compaction** keeps the latest value per key.
- **Transactions** give exactly-once within Kafka. An external sink still needs idempotent writes.
- **A schema registry** stops a producer breaking consumers.
- **Lag**, how far consumers are behind, is the number to alert on.

**What drives cost.** Always-on brokers, partitions, replicated storage and, often largest in the
cloud, network traffic between zones.

| Use it when | Avoid it when |
|---|---|
| Several consumers need the same events | One batch job reads one source |
| Seconds matter | Hourly is fine |
| Producers and consumers must be decoupled | You need a job queue and nothing more |
| Replayable events | Nobody can operate it |

**How it compares.**

| Tool | Role | Pick it for |
|---|---|---|
| Kafka | Transport and storage | The log |
| Kinesis, Event Hubs, Pub/Sub | Managed transport | Staying inside one cloud |
| Flink | Processing | Low latency, large state, complex event time |
| Spark Structured Streaming | Processing | Micro-batch, if you already know Spark |
| Kafka Streams | Processing library | JVM apps that only touch Kafka |

Kafka moves and stores events, and Flink or Spark computes on them. Interviewers check that you know
the difference.

**What interviewers ask.**

<details><summary>How do you guarantee order?</summary>

Key by the entity, so it stays in one partition, with an idempotent producer so retries don't
reorder. There is no useful global order without giving up parallelism.
</details>

<details><summary>Consumers are falling behind. What now?</summary>

Is it input, slow processing or one hot partition? Batch the sink writes, add consumers up to the
partition count, and fix the key if it's skewed.
</details>

<details><summary>How do you handle a message that can't be processed?</summary>

Bounded retries, then a dead-letter topic with the error and an alert, then replay after the fix.
</details>

### Project G: Replay GPS through Kafka

**Not run:** the image wasn't downloaded for this guide. The commands follow the
[official quick start](https://kafka.apache.org/quickstart). The expected counts were measured from
your files.

**Goal:** lose nothing and double-count nothing when a consumer dies.

**Start:** with Docker running, from the lab folder:

```sh
docker run -d --name wtb-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.4.0
docker exec wtb-kafka /opt/kafka/bin/kafka-topics.sh --create --topic positions \
  --partitions 3 --bootstrap-server localhost:9092
uv venv --no-project --python 3.11 .venv-kafka
uv pip install --python .venv-kafka/bin/python confluent-kafka gtfs-realtime-bindings duckdb
```

**Steps.**

1. Producer: decode the first 20 snapshots (sorted by name) in
   `data/bronze/gtfs_vehiclepos/date=2026-12-16/hour=14/` and send one message per vehicle, keyed by
   vehicle ID. Expect **2,142 messages**.
2. Consumer: write to DuckDB, committing offsets after the write.
3. Make `(vehicle_id, timestamp)` unique in the sink. Expect **2,025 rows**, because the feed repeats
   positions that haven't changed.
4. Kill the consumer halfway and restart it. Then replay from the earliest offset.
5. Run two consumers and watch the partitions move. Find the lag with `kafka-consumer-groups.sh`.

**Break it:** commit before writing, kill it, and count what you lost. When you finish, run
`docker stop wtb-kafka`.

**Done when:** it's 2,025 rows after a crash, a restart and a full replay.

**What you can claim:** "I built a keyed Kafka replay with an idempotent consumer and tested crash
recovery, on a single local broker."

## 23. Cloud platform: storage, IAM and Terraform

**Object storage inside.** A key-value store of immutable objects with very high durability.

- A "folder" is only a shared key prefix.
- There's no append and, on standard buckets, no cheap rename. That is one reason table formats have
  logs.
- You pay for storage, requests, retrieval and data leaving the region.
- Colder tiers trade cheaper storage for retrieval fees and minimum durations.

**IAM.** Every request is *who* (a principal) does *what* (an action) to *which* (a resource), under
*which conditions*. The default is deny, and an explicit deny wins. Give jobs roles with temporary
credentials rather than long-lived keys, and separate readers from writers.

**Terraform.** You declare the end state. `plan` shows the difference and `apply` makes it.

- **State** maps your code to real resources. It can contain secrets, so never commit it. Teams keep
  it remote and locked.
- **Drift** is reality changed by hand. The next plan shows it.
- **Read every plan**, especially "destroy" and "replace".

**What drives cost.** Forgotten always-on compute, NAT gateways, cross-zone and outbound traffic,
logs kept forever, and lots of small-object requests.

| Use Terraform when | Avoid it when |
|---|---|
| Resources must be reviewed and repeatable | A one-off experiment you'll delete today |
| There are several environments | For the tables and data inside the warehouse (use dbt) |

**The clouds, by the words in job ads.**

| Idea | AWS | Azure | Google Cloud |
|---|---|---|---|
| Bucket | S3 bucket | Storage account and container | Cloud Storage bucket |
| Identity for a job | IAM role | Managed identity | Service account |
| Grouping | Account | Subscription and resource group | Project |
| Serverless SQL on files | Athena | Fabric, Synapse serverless | BigQuery external tables |
| Managed Airflow | MWAA | In Fabric | Cloud Composer |
| Monitoring | CloudWatch | Azure Monitor | Cloud Monitoring |

Learn one properly and translate.

**What interviewers ask.**

<details><summary>How should a pipeline authenticate to storage?</summary>

A workload identity or role with temporary credentials, scoped to the prefix and actions it needs.
</details>

<details><summary>What is Terraform state and why does it matter?</summary>

The map from code to real resources. Keep it remote, locked, encrypted and out of Git.
</details>

<details><summary>How would you reduce a storage bill?</summary>

Measure by prefix and class, then compress, compact, expire, tier, and watch request and egress
charges.
</details>

### Project H: A bucket as code

**Not run:** this needs an account. AWS's [Free plan](https://aws.amazon.com/free/) gives new
customers up to US$200 in credits. The account closes after 6 months or when credits run out,
whichever is first.

**Goal:** a landing bucket that is private, cheap and reproducible.

**Start:** protect the root user with MFA and create a budget alert. Then
[install Terraform](https://developer.hashicorp.com/terraform/install) and save this as
`infra/main.tf` in the lab folder, outside the repo:

```hcl
terraform {
  required_providers {
    aws = { source = "hashicorp/aws" }
  }
}

provider "aws" {
  region = "ap-southeast-2"
}

resource "aws_s3_bucket" "landing" {
  bucket_prefix = "wtb-lab-"
}

resource "aws_s3_bucket_public_access_block" "landing" {
  bucket                  = aws_s3_bucket.landing.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
```

**Steps.**

1. Read the plan line by line before applying it.
2. Add a lifecycle rule to a colder class after 30 days.
3. Add a writer role that can put objects only under `gtfs_realtime/`, and prove that it can't read.
4. Upload one quiet hour and reconcile hashes against `metadata.json`.
5. Change a setting in the console, then find the drift with `plan`.
6. Review a destroy plan, confirm it names only lab resources, then tear it down.

**Break it:** your `metadata.json` files are about 1 KB. Will the lifecycle rule move them?

<details><summary>Answer</summary>

Not by default. Objects
[under 128 KB don't transition](https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-transition-general-considerations.html),
and the request fees would outweigh the savings. Bundle small files instead.
</details>

**Done when:** it can be created from nothing and torn down, and the writer fails every action it
shouldn't have.

**What you can claim:** "I provisioned private object storage with least-privilege access in
Terraform, in a personal account."

## Which tool would you choose?

Give a pick, a reason and what would change your mind. Then open the answer.

<details><summary>1. A startup has Postgres, Stripe and two analysts who know SQL, and wants daily dashboards.</summary>

A warehouse (Snowflake or BigQuery), managed connectors and dbt, scheduled simply. No Spark, no Kafka.
*Changes it:* a tiny budget or tiny data, where DuckDB or plain Postgres may do.
</details>

<details><summary>2. A team lands 5 TB of sensor files a day and needs heavy Python processing and model training.</summary>

A lakehouse: object storage, Delta or Iceberg, Spark on Databricks or similar, and an orchestrator.
*Changes it:* if it aggregates down to little after the first step, a warehouse could serve the rest.
</details>

<details><summary>3. Card payments must be scored for fraud within 2 seconds, and analysts also study the history.</summary>

Kafka or a managed log, a stream processor and a low-latency store for scoring. Land the same events
in a warehouse or lakehouse for history. *Changes it:* if scoring can be a synchronous API call,
streaming may only be needed for the features.
</details>

<details><summary>4. A 20 GB daily file needs cleaning and aggregating, and one engineer owns it.</summary>

DuckDB or Polars on one machine, Parquet out, with cron or a small orchestrator and an alert.
*Changes it:* many consumers, governance needs or 50 times the volume.
</details>

<details><summary>5. This project, for real: an always-fresh public map on a small budget.</summary>

A small supervised collector, object storage, DuckDB or single-node transforms, an orchestrator with
checks, and a small serving database. Not Snowflake or a cluster. *Changes it:* the goal of learning
Spark and Snowflake, which is a valid reason here, as long as you can say that it's the reason.
</details>

---

# Reference

## Cheat sheet

**Before writing a table**

- What is one row?
- What is the key, and is it tested?
- What happens if this runs twice?
- What happens if the data is late?
- How do I rebuild it?

**Before trusting a number**

- How fresh is it, and what does it cover?
- How many samples?
- Did a join change the totals?
- Are NULLs or rollup rows included?
- Is it measured or inferred?

**Choosing a tool**

| Situation | Start with |
|---|---|
| Fits on one machine | DuckDB or Polars |
| SQL transformations in a warehouse | dbt |
| Too big for one machine | Spark, or the warehouse |
| Analytical files | Parquet |
| Tables on object storage | Delta or Iceberg |
| Fast lookups for an app | Postgres or another indexed store |
| Several steps on a schedule | Dagster or Airflow |
| Changes from a production database | Log-based CDC |
| Many consumers needing events in seconds | Kafka |

Definitions are in the [glossary](data-engineering-concepts.md#glossary).

## Interview questions

Answer aloud first. The answers use this repo as an example. Much of it was built and reviewed with an
AI assistant, so reproduce a result before presenting it as your own work.

<details><summary>1. OLTP or OLAP: what's the difference?</summary>

Few rows and many writes, or large scans of few columns. Here, Delta does the scans and SQLite the
lookups.
</details>

<details><summary>2. Why Parquet?</summary>

Columnar reads, compression and skipping by statistics. The main win is reading less per query.
(Silver is about 1.5 times smaller than gzipped protobuf, with fewer fields.)
</details>

<details><summary>3. What does Delta add to Parquet?</summary>

A transaction log, and with it atomic commits, MERGE, time travel and change feeds. Gold uses the
change feed.
</details>

<details><summary>4. Explain the medallion architecture.</summary>

Raw, then meaning, then answers. Payloads, then decoded reports and arrivals, then delay per stretch.
</details>

<details><summary>5. What is grain and why does it matter?</summary>

What one row represents. Summing across the rollups in `segment_delay` gives exactly 4 times the truth.
</details>

<details><summary>6. Fact or dimension?</summary>

Measurements, or their context. A stretch crossing is a fact, and routes and stops are dimensions.
</details>

<details><summary>7. Explain SCD Type 2.</summary>

A new row per change, with a validity range, joined as of the event's date. The renamed Unaipon Ave
stop is an example.
</details>

<details><summary>8. WHERE or HAVING?</summary>

Before grouping, or after it. `HAVING count(*) > 1` finds duplicate keys.
</details>

<details><summary>9. How do you find the top row per group?</summary>

`row_number()` partitioned by the group with a deterministic order, then filter to 1 in an outer query.
</details>

<details><summary>10. A total rose after adding a join. Why?</summary>

Fan-out from a non-unique join key. Joining on part of the stretch key added 5.5% here.
</details>

<details><summary>11. How do you make a pipeline idempotent?</summary>

Deterministic keys, MERGE or partition overwrite, and completion recorded last. The batch layers here
do this for retries. Ingestion isn't idempotent, and Gold's saved state breaks if Silver is rebuilt.
</details>

<details><summary>12. Can you get exactly-once?</summary>

Effectively, through at-least-once processing plus idempotent writes. Delivery itself may repeat.
</details>

<details><summary>13. How do you handle late data?</summary>

Compare event times, merge by key, reprocess affected partitions and state a lateness limit (2 days
for recounts here).
</details>

<details><summary>14. How would you backfill a month?</summary>

Parameterise by date, replay from raw, overwrite partitions idempotently, rebuild downstream and
reconcile totals before publishing.
</details>

<details><summary>15. What is a shuffle?</summary>

Redistributing data by key between partitions for joins, groups and windows. It is usually the
expensive part.
</details>

<details><summary>16. A Spark job runs out of memory. What do you do?</summary>

Find the stage, check row multiplication, skew and collects, shrink the unit of work, and only then
add memory. Then test at peak: chunks of 10 worked on this project's evening data and still failed
on its busiest hour, where Bronze needs batching too.
</details>

<details><summary>17. How do you know a pipeline is healthy?</summary>

Freshness, volume, completeness and duration, with SLOs and alerts. A success exit code isn't enough.
</details>

<details><summary>18. Batch or streaming?</summary>

Start from the decision's latency need and the source's update rate. A map of weeks of history is batch.
</details>

<details><summary>19. How would you cut this pipeline's cost?</summary>

Compress landing, tier old data, reduce small files, and avoid reprocessing. Don't poll less often
without measuring, because here that damages quality.
</details>

<details><summary>20. Tell me about a data quality problem you found.</summary>

An AI-assisted review of this project found that 11 of the top 20 "worst stretches" were scheduled
at 0 seconds, because timetables round to the minute. All the tests passed. Reproduce it with SQL
before telling it as your story, and credit how it was found.
</details>

## Further reading

If you only pick three: the Kimball techniques, *Designing Data-Intensive Applications*, and the
Spark performance guide.

**Books**

- [*Designing Data-Intensive Applications*](https://dataintensive.net/), Martin Kleppmann: the theory under all of this
- *Fundamentals of Data Engineering*, Joe Reis and Matt Housley: the lifecycle in module 1
- *The Data Warehouse Toolkit*, Ralph Kimball and Margy Ross: dimensional modelling

**By module**

| Module | Resource |
|---|---|
| 3 | [Parquet overview](https://parquet.apache.org/docs/overview/), [Delta Lake](https://docs.delta.io/), [Apache Iceberg](https://iceberg.apache.org/) |
| 4 | [Medallion architecture](https://docs.databricks.com/aws/en/lakehouse/medallion), [Snowflake key concepts](https://docs.snowflake.com/en/user-guide/intro-key-concepts) |
| 5 | [SQLite window functions](https://www.sqlite.org/windowfunctions.html) |
| 6 | [Kimball techniques](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/), [dbt snapshots](https://docs.getdbt.com/docs/build/snapshots) |
| 7 | [GTFS reference](https://gtfs.org/documentation/schedule/reference/), [Delta change data feed](https://docs.delta.io/delta-change-data-feed/) |
| 8 | [How to structure dbt projects](https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview) |
| 9 | [Delta table utilities](https://docs.delta.io/delta-utility/) |
| 11 | [dbt data tests](https://docs.getdbt.com/docs/build/data-tests) |
| 12 | [Dagster](https://docs.dagster.io/), [Airflow core concepts](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/index.html) |
| 13 | [Spark performance guide](https://spark.apache.org/docs/latest/sql-performance-tuning.html), [Spark web UI](https://spark.apache.org/docs/latest/web-ui.html) |
| 14 | [Structured Streaming](https://spark.apache.org/docs/latest/streaming/index.html), [Kafka](https://kafka.apache.org/documentation/) |

**Free practical courses**

- [Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp)
- [Start Data Engineering](https://www.startdataengineering.com/)

When you're ready to build, continue with the [learning plan](learning-plan.md).
