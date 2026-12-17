# Data engineering crash course

A refresher on the fundamentals, using Where's The Bus as the running example.

It assumes you can program and have used SQL, but are rusty. Allow about 3 hours including the
exercises. Each module has the same four parts: **the idea**, **in this project**, **the classic
mistake** and a **quick check**.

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
