# Learning plan

What your real data revealed, and a route from here to a credible data engineering project.

Background: [architecture](architecture.md) and
[data engineering concepts](data-engineering-concepts.md).

> Measured on 17 Dec 2026 at commit `0c0b012`. Experiments ran on scratch copies.

## Start here

1. **Back up `data/bronze/`.** It isn't in Git and the API can't replay the past.
2. **Work through the [crash course](data-engineering-crash-course.md).** Do its
   [SQL exercises](data-engineering-crash-course.md#5-sql-refresher) before reprocessing any data,
   because the answers match the current database.
3. **Understand the code:** [architecture](architecture.md), then the
   [break-it exercises](data-engineering-concepts.md#how-to-use-the-exercises).
4. **Then write code,** starting with the memory fixes under
   [to pick up in a future session](#to-pick-up-in-a-future-session).

## Contents

- [Start here](#start-here)
- [Where you are](#where-you-are)
- [To pick up in a future session](#to-pick-up-in-a-future-session)
- [What the real data revealed](#what-the-real-data-revealed)
- [The plan](#the-plan)
- [Check your understanding](#check-your-understanding)
- [Re-measure it yourself](#re-measure-it-yourself)

## Where you are

**Strong:** layering, idempotency, crash safety, time handling, testing with known answers.

**Weak:** operating the pipeline, handling real volume, checking that the answer is true.

All 79 tests pass (20 ingestion, 28 pipeline, 15 web, 16 API), and every problem below exists anyway.
That gap between correct code and correct data is much of what data engineering is.

## To pick up in a future session

Noted on 17 Dec 2026 and deliberately not fixed yet. The numbers refer to the findings in the next
section.

**Memory**

Memory comes first, because little else can be checked on real data until the backlog runs (1, 4).
It takes three steps, and the first alone is not enough:

- [ ] Expose `chunk_size` on the command line, validated, with a measured default
- [ ] Load Bronze payloads in batches
- [ ] Find out why Silver still runs out of memory at peak, and fix it
- [ ] Then process the backlog and export

**Collection**

- [ ] Keep polling after a failed request (5)
- [ ] Compress landing files and teach Bronze to read them (5)
- [ ] Choose storage for 30 days of data (5)

**Correctness**

- [ ] Stop inferring arrivals across collection gaps (2)
- [ ] Fix or replace the delay metric for zero-second stretches (3)
- [ ] Gold's stale watermark after a Silver rebuild (6)
- [ ] `geojson` picks geometry by hash (6)
- [ ] One bad static bundle blocks every run (6)
- [ ] Public holidays count as weekdays, which first matters on 25 Dec 2026 (6)

**Tests**

- [ ] The raw-bytes test doesn't notice `rstrip()`
      ([exercise 2](data-engineering-concepts.md#2-immutable-raw-data))
- [ ] The synthetic generator doesn't round timetables, so tests can't see finding 3

**Git**

- [ ] Merge `ingestion-vehiclepos` into `main`, resolving the README conflict (7)

## What the real data revealed

Ordered by how much each one matters.

### 1. The pipeline cannot process your backlog with default settings

About 1,500 payloads are waiting, and there are at least three places where they run out of memory
(`java.lang.OutOfMemoryError: Java heap space`). Tested one real hour at a time, with 4 GB:

| Failure | Where | Seen with | What helped in a scratch copy |
|---|---|---|---|
| Decoded chunk too big | [decode_trip_update_batch](../pipelines/wtb/silver_realtime.py#L295) | An evening hour: 116 payloads of 2.7 MB | Chunks of 10: the hour completed |
| All pending payloads written at once | [load_payloads](../pipelines/wtb/bronze.py#L80) | The peak hour: 109 payloads of 8.8 MB, failing before Silver starts | Batches of 20: Bronze completed |
| Materialising a chunk, before decoding | [process](../pipelines/wtb/silver_realtime.py#L325) | The peak hour, with both changes above | **Not solved.** The third chunk of 10 failed. Chunks of 1 ran 19 times without failing, about 5x slower, before the test was stopped |

The full backlog has never been processed, so there may be further limits. An earlier, smaller test
on 44 afternoon snapshots compared settings for the first failure:

| Settings, same 44 snapshots | Result | Silver realtime |
|---|---|--:|
| Default: 4 GB, all cores, chunk 120 | Out of memory | n/a |
| 4 GB, `WTB_SPARK_MASTER='local[2]'` | Out of memory | n/a |
| `WTB_DRIVER_MEMORY=8g` | Works | 112 s |
| 4 GB, `chunk_size=10` | Works | 150 s |

That test alone made smaller chunks look like the whole fix, and the peak hour showed they are not.
8 GB was only tested on those 44 payloads. `chunk_size` is an argument of `silver_realtime.run`, but
the command line does not expose it yet.

*Lesson:* "bounded memory" is a claim to test with peak-sized real data.

### 2. Many "arrivals" are forecasts

When two neighbouring stops are last seen in the same poll, `delay_added` is usually the difference
between two TfNSW predictions and not something that was observed.

- In the processed data, **8,140 of 17,794** usable observations (46%) have both ends from one poll.
- 1,987 of those come from a poll followed by a gap of more than 3 minutes. The collector was off, and
  the pipeline read the silence as buses passing stops.
- Only 632 (3.6%) saw the bus pass both ends.

Polling rate drives this. The same 22 minutes of real afternoon data, processed both ways:

| | Every ~30 s | Every ~60 s |
|---|--:|--:|
| Observations | 38,549 | 37,049 |
| Both ends from one poll | **13.8%** | **34.9%** |
| Bus seen passing both ends | **12.1%** | **3.7%** |

*Lesson:* keep polling at 30 seconds and save storage another way. Treat collection gaps as missing
data, not as evidence.

### 3. The metric mostly ranks timetable rounding

93% of scheduled times are whole minutes, and 22% of neighbouring stops share the same scheduled
time. `delay_added` is actual minus scheduled time, so on those stretches all the driving counts as
delay.

| Scheduled time for the stretch | Stretches | Average of median delay added |
|---|--:|--:|
| 0 s | 4,653 | **+29.8 s** |
| 1 to 60 s | 9,243 | −11.9 s |
| over 60 s | 1,840 | −31.6 s |

The errors roughly cancel along a trip (the mean over all observations is −1.2 s) and dominate per
stretch. **11 of the top 20 "worst stretches" have a scheduled time of 0.**

Possible fixes, to compare in phase 2:

- Merge neighbouring stops that share a scheduled minute into one stretch.
- Spread scheduled time across those stops by distance.
- Compare actual travel time with the same stretch's quiet-hour travel time, without the timetable.

*Lesson:* check what a metric does on real inputs before optimising how it is computed.

### 4. The map shows a small, unrepresentative slice

- The lake holds **23 of 1,525** realtime snapshots (1.5%) and 1 of 2 timetables.
- The export is from 15 Dec 14:20 UTC. About 13 hours of later collection was never processed.
- 17,994 of 18,156 observations are in the 8pm hour of one day.
- No stretch has more than 5 samples and 1.8% have 3 or more, so p90 means nothing yet.
- Even the unprocessed data has no morning peak (07:00 to 10:00).

*Lesson:* show coverage next to every statistic, and alert on freshness.

### 5. Storage and collection won't last

At the observed interval of about 30 seconds:

| | Per day |
|---|--:|
| Trip updates | 11.3 GB |
| Vehicle positions | 0.8 GB |
| One timetable | 0.1 GB |
| **Landing total** | **about 12 GB** |
| With Bronze and Silver copies | about 20 GB (estimate) |
| Landing, gzipped (3.5x and 4x on sampled files) | about 3.6 GB |

- With 32.9 GB free when measured, that is **under 3 days** of collection, or under 2 if you also
  process it.
- 30 days gzipped is about 107 GB, so it needs an external disk or object storage.
- **Don't gzip existing files by hand.** Bronze reads `feed.pb` as raw protobuf, so it needs a code
  change first.
- Collection had gaps of up to 13.1 hours (trip updates) and 15.4 hours (positions). One failed poll,
  after retries, [ends the loop](../ingestion/ingest.py#L159). No collector was running when measured.

### 6. Confirmed bugs

Each was reproduced in a scratch lake.

| Bug | Where | Effect | Fix direction |
|---|---|---|---|
| Stale watermark | [gold.py:91](../pipelines/wtb/gold.py#L91) | Rebuild Silver but keep Gold, and Gold rebuilds 0 dates while missing one | Store the source table's ID with the version |
| "Newest" by hash | [gold.py:270](../pipelines/wtb/gold.py#L270) | `geojson` draws an old route shape when its hash sorts higher | Order by `first_seen`, as `serving.py` does |
| Poison bundle | [silver_static.py:65](../pipelines/wtb/silver_static.py#L65) | One nested ZIP fails every run, so good timetables and all realtime wait behind it | Quarantine it and continue |

Found by reading, not reproduced: public holidays
[count as weekdays](../pipelines/wtb/gold.py#L73), which matters from 25 Dec.

### 7. The work is not merged to `main`

- `ingestion-vehiclepos` was pushed on 17 Dec 2026. Before that, 12 commits existed only on the laptop.
- The raw data in `data/` is not in Git and still has no backup.
- GitHub's `main` has a commit this branch doesn't, `e7d2026` "Update README", which deletes the
  "What comes next" section. Merging conflicts in `README.md`, so decide then whether to keep the
  corrected section or the deletion.

## The plan

Effort assumes evenings and weekends. Do the phases in order, and don't start on cloud before phase 4
is done.

### Phase 0: Protect what you have (1–2 evenings)

*You'll learn:* storage economics.

- [x] Push the branch
- [ ] Choose where 30 days of raw data will live
- [ ] Compress landing files, and teach Bronze to read them
- [ ] Keep the 30-second interval
- [ ] Make the collector log a failed poll and carry on
- [ ] Download the timetable once a day

**Done when:** the work is on GitHub and you can afford 30 days of collection.

### Phase 1: Understand it (1–2 weeks)

*You'll learn:* jobs, stages, shuffles, the Delta log.

- [ ] Read [architecture](architecture.md) with the code open
- [ ] Do all 18 [exercises](data-engineering-concepts.md#how-to-use-the-exercises)
- [ ] Work through the [three memory failures](#1-the-pipeline-cannot-process-your-backlog-with-default-settings),
      testing each fix on the peak hour
- [ ] Process the backlog with the Spark UI open at `localhost:4040`, then export
- [ ] Open a `_delta_log` JSON file and explain every entry
- [ ] Answer the [questions below](#check-your-understanding) without looking

**Done when:** you can state every table's grain and explain which stage is slowest and why.

### Phase 2: Make it trustworthy (1–2 weeks)

*You'll learn:* data quality, metric design.

- [ ] Write checks for freshness, volume, unique keys and null rates
- [ ] Block export when a critical check fails
- [ ] Stop inferring arrivals across collection gaps
- [ ] Fix or replace the delay metric, and write down why
- [ ] Teach the synthetic generator to round timetables, so a test covers it
- [ ] Fix the three confirmed bugs, each with a regression test
- [ ] Handle public holidays

**Done when:** a bad batch fails loudly and zero-second stretches don't dominate the ranking.

### Phase 3: Operate it (2 weeks)

*You'll learn:* orchestration, observability, backfills.

- [ ] Run bronze → silver → gold → checks → export in Dagster or Airflow
- [ ] Record each run's rows, duration and status
- [ ] Alert on failure and on staleness
- [ ] Add a backfill command and rebuild one day with it
- [ ] Schedule `OPTIMIZE` and `VACUUM`, keeping change-feed retention in mind

**Done when:** it runs for 7 days untouched, and you hear about it when you break it on purpose.

### Phase 4: Engineer it (1 week)

*You'll learn:* reproducibility.

- [ ] Add a Python lockfile
- [ ] Add a Dockerfile with Java 17
- [ ] Run all four test suites in GitHub Actions
- [ ] Add linting and formatting

**Done when:** a fresh clone passes the tests with one command.

### Phase 5: Model it (2 weeks)

*You'll learn:* SQL, dimensional modelling, dbt.

- [ ] Write down the grain of `fact_segment_observation`
- [ ] Build date, route, stop and time-of-day dimensions
- [ ] Make `dim_stop` SCD Type 2
- [ ] Rebuild `segment_delay` in dbt and reconcile it with the Spark version
- [ ] Generate the dbt docs and lineage graph

**Done when:** you can answer five new business questions in plain SQL.

### Phase 6: Deploy it (3–4 weeks)

*You'll learn:* cloud, IAM, cost.

- [ ] Set a budget alert **first**
- [ ] Create storage and identities with Terraform
- [ ] Move landing to object storage (`zipfile` and local paths in Silver static will need work)
- [ ] Run the pipeline on Databricks with catalog tables
- [ ] Replace SQLite with Snowflake
- [ ] Put the API key in a secret manager

**Done when:** it runs with your laptop closed and you know what it costs per day.

### Phase 7: Stretch (2 weeks)

*You'll learn:* streaming, and when not to use it.

- [ ] Publish vehicle positions to Kafka
- [ ] Consume them with Structured Streaming and a watermark
- [ ] Detect arrivals from GPS and compare them with the inferred ones
- [ ] Write one page comparing the batch and streaming versions

**Done when:** you can argue against streaming for this project as well as for it.

## Check your understanding

Answer out loud before opening each one.

<details><summary>1. Why is <code>metadata.json</code> written last?</summary>

It is the commit marker. Bronze only reads folders that have one, so a crash at any earlier point
leaves something that is ignored.
</details>

<details><summary>2. What breaks if <code>mark_processed</code> runs before <code>handle</code>?</summary>

A crash between the two leaves payloads marked done but never decoded. Every later run skips them, so
data is lost silently. The guarantee drops from at-least-once to at-most-once.
</details>

<details><summary>3. Why recount <code>report_count</code> instead of adding to it?</summary>

Adding is not idempotent: a retried chunk would be counted twice. Counting from `stop_time_updates`,
which holds each payload once, gives the same answer however often it runs.
</details>

<details><summary>4. Why is a missing delay different from a delay of 0?</summary>

Null means "we don't know" and 0 means "on time". Turning null into 0 makes the network look more
punctual exactly where the data is worst. The feed also uses all-zero delays as schedule
placeholders, which is why `arrival_reports` ignores those trips.
</details>

<details><summary>5. Why does a 25:10 departure belong to the previous service day?</summary>

It is part of that day's operations and timetable. A Saturday-night bus at 01:10 on Sunday follows
Saturday's schedule. Storing 90,600 seconds from the service-day origin keeps it there.
</details>

<details><summary>6. All the tests pass. Why can the map still be wrong?</summary>

The tests prove that the code does what was intended on invented inputs. They say nothing about stale
data, collection gaps, forecasts treated as arrivals, or a rounded timetable.
</details>

## Re-measure it yourself

Run these from the repo root. All are read-only.

```sh
# Snapshots collected, by kind
for k in static realtime vehiclepos; do
  echo "$k: $(find data/bronze/gtfs_$k -name metadata.json | wc -l)"
done

# What the map is showing
sqlite3 -readonly data/serving/wheresthebus.db "SELECT * FROM meta;"

# How much evidence there is per stretch
sqlite3 -readonly data/serving/wheresthebus.db "
  SELECT count(*), sum(samples >= 3), max(samples)
  FROM segment_delay WHERE day_type = 'all' AND hour IS NULL;"

# The rounding effect
sqlite3 -readonly data/serving/wheresthebus.db "
  SELECT CASE WHEN median_scheduled_seconds = 0 THEN '0'
              WHEN median_scheduled_seconds <= 60 THEN '1-60'
              ELSE 'over 60' END AS scheduled,
         count(*), round(avg(median_delay_added), 1)
  FROM segment_delay WHERE day_type = 'all' AND hour IS NULL GROUP BY 1;"

# Free disk, and commits not yet merged to main (as of your last fetch)
df -h .
git rev-list --count origin/main..HEAD
```
