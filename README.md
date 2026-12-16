# airflow-ingestion-stats

Standard ingestion statistics for Apache Airflow 3 transfers: rows read and committed, bytes, files, duration,
status and cursor, per stream. Any value a transfer does not know stays empty. Nothing is estimated.

Status: the contract, the three publishers, the transfers below, the "Ingestion" view and the overhead
benchmark work. See [docs/design.md](docs/design.md) for the design, "Overhead" below for the measured numbers, and
[Walkthrough](#walkthrough) for screenshots.

| Transfer | Operator | Rows read | Rows written | Bytes read | Bytes written | Files | Cursor |
|---|---|---|---|---|---|---|---|
| Database to database | `GenericTransferWithStats` | yes | yes | no | no | no | yes |
| S3 to database | `S3ToSqlWithStats` | yes | yes | yes | no | read | no |
| HTTP to S3 | `HttpToS3WithStats` | with `count_rows` | with `count_rows` | yes | yes | written | no |

Tested with Postgres only. Other databases report no written rows by default: see "What the numbers mean".

## Run it from a clean clone

Needs Docker, [just](https://just.systems) and uv 0.12.13 (pinned in `pyproject.toml`). uv installs Python 3.12
if it is missing.

```bash
cp .env.example .env
```

```bash
just test
```

```bash
just e2e
```

`just test` runs the unit tests without services. `just e2e` starts Postgres, RustFS (S3-compatible storage) and a
small paginated API, migrates the Airflow database and runs real Dags, comparing the stats with the target.

To see the view, start Airflow:

```bash
just airflow
```

Open <http://localhost:27080>. The user is `admin`, and Airflow writes the password it generated to
`.airflow/simple_auth_manager_passwords.json.generated`. The view is under Browse, Ingestion, and on each Dag's
Ingestion tab. It already shows the runs from `just e2e`. To run the Dags by hand, add source data first:

```bash
just seed 10000
```

To stop the services and delete their data:

```bash
just down
```

## Use it

Change the import of the operator. Every stock argument still works.

```python
from airflow_ingestion_stats.operators.generic_transfer import GenericTransferWithStats

GenericTransferWithStats(
    task_id="copy_orders",
    sql="SELECT id, amount, updated_at FROM public.orders",
    source_conn_id="source_pg",
    destination_conn_id="target_pg",
    destination_table="public.orders",
    stream="orders",
    cursor_field="updated_at",
)
```

| Argument | Effect |
|---|---|
| `stream` | Stream name in the stats. Defaults to the destination table |
| `cursor_field` | `GenericTransferWithStats` only. Reports the highest value of this source column, on success only. Saving it is up to the Dag: see [dags/postgres_to_postgres.py](dags/postgres_to_postgres.py) |
| `collect_stats=False` | Runs the stock operator untouched |
| `requery_counts=True` | Allows extra `count(*)` queries when the driver gives no exact count. The field is then listed in `requeried_fields` |
| `progress_interval` | Seconds between progress snapshots. Unset follows `AIRFLOW_INGESTION_STATS_PROGRESS_INTERVAL`. `0` turns them off. Use `30` when you want them |

`S3ToSqlWithStats` ([example](dags/s3_to_postgres.py)) and `HttpToS3WithStats` ([example](dags/http_to_s3.py))
work the same way. `HttpToS3WithStats` adds one argument, `count_rows`: a function that takes the response and
returns its number of rows. It is optional because it usually means parsing a body the operator only copies.

Custom code can publish the same stats to XCom and metrics:

```python
from airflow_ingestion_stats.recorder import StreamRecorder, record_transfer

recorder = StreamRecorder("orders")
with record_transfer(context, recorder, progress_interval=30):
    for batch in batches:
        load(batch)
        recorder.add("rows_written", batch.num_rows)
```

## Where the stats go

- **XCom**, key `transfer_stats`: `{"schema_version": 1, "streams": [{...}]}`.
- **Airflow metrics**: counters `transfer.rows_read`, `transfer.rows_written`, `transfer.bytes_*`,
  `transfer.files_*` and the timing `transfer.duration`, tagged with `dag_id`, `task_id`, `stream` and `status`.
  Plain StatsD drops tags. Use InfluxDB-style tags, Datadog or OpenTelemetry to split by stream.
- **OpenLineage**: `inputStatistics` and `outputStatistics` facets on the task event. When a query reads several
  tables, the input count is left out, because it belongs to none of them.

## Progress

A long transfer can log a snapshot of the same record while it is still running. The snapshot uses
`status: "running"`, the counts measured so far, `started_at` and `duration_s` as elapsed time. The final
record is unchanged: one XCom push, `success` or `failed`, same metrics as before.

The snapshot is taken on a timer. Rows and bytes are fields of that snapshot, not the trigger. Row size
varies, and a route often does not know the byte count until a call returns, so an interval in rows or
bytes would not mean the same thing on every transfer. The recommended interval is 30 seconds.

`record_transfer` owns the timer. Routes only feed counters, the same way they already do. The clock is
not read on every row: updates stay a single addition, and a snapshot is still taken while a hook call is
blocked in a read or an insert. The S3 parser keeps its row count beside the recorder and flushes it when
a snapshot is taken, so a file is not counted once per row. `rows_written` is still only rows whose
transaction has committed, so a snapshot can show more rows read than rows written. The cursor is still
set only on success.

Progress is off unless an interval is set. A transfer that finishes before the first tick logs nothing,
and existing tasks keep today's logs and metrics.

| Knob | Effect |
|---|---|
| `progress_interval=30` on an operator or on `record_transfer` | Snapshot every 30 seconds. This wins over the environment variable |
| `progress_interval=0` | No snapshots, even when the variable is set |
| `AIRFLOW_INGESTION_STATS_PROGRESS_INTERVAL` | Used when the argument is left unset. Unset or `0` means off |

Snapshots go to two places:

- **Task log**, one JSON object per stream, the same fields as the record.
- **Gauges** `transfer.progress.rows_*`, `transfer.progress.bytes_*`, `transfer.progress.files_*` and
  `transfer.progress.duration_s` (seconds). Tags match the final metrics, with `status=running`. These are
  not counters, so they are not added to `transfer.rows_*`.

They are not written to the `transfer_stats` XCom. That key stays the finished record. A snapshot pushed
there would replace what the Ingestion view reads, and a task that stopped between snapshots could leave
`status: running` as its result. The view is unchanged: a run that is still going shows the parts that
have finished.

OpenLineage does not get snapshots. Its statistics facets are sent on the complete or fail event and are
the final counts. A partial `rowCount` on that event would be indistinguishable from the finished one.

HTTP to S3 counts the response once the body has been read, and the object once it has been stored. A
snapshot during the download can still have empty byte counts, because that route does not measure them
earlier.

This line was logged while the Postgres to Postgres end-to-end Dag copied 40 rows, with each insert delayed so
the copy outlasted a 0.4 second interval. `rows_written` is 0 because that batch had not committed yet:

```
transfer progress {"stream": "orders", "source_uri": "postgres://127.0.0.1:27432/source", "destination_uri": "postgres://127.0.0.1:27432/target/public.orders", "rows_read": 40, "rows_written": 0, "started_at": "2026-12-16T14:19:28.450516+00:00", "duration_s": 1.2020240929999773, "status": "running"}
```

The task log then prints the finished record on one line that starts with `transfer stats`. That payload is
the one pushed to XCom. Snapshots stay out of XCom.

The shots below are from Airflow 3.4.0 running locally. Dag `postgres_to_postgres`, task `copy_orders`,
copied 600 orders, 150 rows per page, committing every 50. Each insert was delayed, and
`AIRFLOW_INGESTION_STATS_PROGRESS_INTERVAL` was 1 second, so several batches committed while snapshots
fired. The log shows both counts moving (150 read and 50 written, then 300 and 150, then 600 and 550)
and then the finished record (`status` success, 600 read and 600 written):

![The task log: transfer progress lines, then the finished record](docs/screenshots/07-progress-log.png)

The gauges `transfer.progress.*` are not in a screenshot. This stack leaves `statsd_on` and `otel_on` off,
and `compose.yaml` has no StatsD, Prometheus, or Grafana service, so there is no metrics view to open.

The Ingestion tab for that Dag still has one finished record for the run: 600 rows in and 600 out.
The snapshots were not stored beside it.

![The Ingestion tab with one success record](docs/screenshots/08-ingestion-one-record.png)

## The Ingestion view

One card per Dag, task and stream, with a trend and one line per run: rows, bytes, duration, status, mapped parts
and cursor. It reads only the `transfer_stats` XCom and knows nothing about operators, so anything that publishes
the contract shows up.

- Mapped tasks are summed per run. If one part does not know a value, the sum is unknown too.
- A run that is still going shows the parts that have finished.
- Users see only the Dags they can read, and need access to XComs.
- It shows the current attempt of each task, not earlier retries.
- It cannot show stats stored by a custom XCom backend that keeps only a reference in the database.
- It queries Airflow's internal XCom model, because the public list endpoint leaves the values out. That code is
  in one module, [store.py](src/airflow_ingestion_stats/plugin/store.py), and may need changes on an upgrade.

### Walkthrough

Captured on Airflow 3.4.0 after five rounds of `just seed` and the four demo Dags. The object store was stopped
during the fourth `http_to_s3` run, to show a failure.

**1. Open the view.** It is under Browse, Ingestion.

![The Browse menu with the Ingestion entry](docs/screenshots/01-menu.png)

**2. Every stream at a glance.** One card per Dag, task and stream, newest run first. The trend shows rows out
per run. `events` comes from a mapped task, so each run adds up its 3 pages.

![All streams](docs/screenshots/02-overview.png)

**3. One Dag.** Each Dag page gets an Ingestion tab with only its own streams. The incremental Dag reports the
cursor it reached in each run, which it saves for the next one.

![The Ingestion tab of the incremental Dag](docs/screenshots/03-dag-tab.png)

**4. A failed run.** The red cross in the trend marks it, and hovering a bar shows the run. With the object store
down, 2,350 rows were read and 6.5 KiB downloaded, but nothing was stored. "Rows out" stays empty rather than
showing a guess.

![A failed HTTP to S3 run](docs/screenshots/04-failed-run.png)

**5. The raw contract.** The view only reads this XCom, `transfer_stats`, which any task can publish.

![The transfer_stats XCom of a task](docs/screenshots/05-xcom.png)

**6. Dark theme.** The view follows Airflow's theme.

![The Ingestion tab in dark theme](docs/screenshots/06-dark.png)

## Overhead

Measured on 4 December 2026, 12:15:45–12:40:01 IST (Asia/Jerusalem, UTC+2). Raw runs:
[bench/results/2026-12-04-m4.json](bench/results/2026-12-04-m4.json) and
[bench/results/2026-12-04-m4.csv](bench/results/2026-12-04-m4.csv).

The command was `just bench --runs 5 --sizes 100000 1000000 --out 2026-12-04-m4.json`, after `docker pause` on
the 28 unrelated containers that were running on this machine. Those
containers were unpaused when the run finished. The project's own three compose services stayed up.

Each case compares the stock operator, the wrapper with `collect_stats=False` (off) and the wrapper with stats
on. HTTP to S3 also has `on_count_rows`, which parses the JSON body to count rows. Every measured run is a
fresh `airflow dags test` process. One discarded warmup precedes the five measured runs of each case, size and
mode. Task wall time is `end_date - start_date` of the `transfer` task in the Airflow database. Peak RSS is
`ru_maxrss` of that whole process (bytes on macOS), so it includes Airflow startup, not only the transfer.
The table shows medians of those five runs. Nothing below is estimated.

OpenLineage (written to a local file) and StatsD metrics (sent to a local UDP socket) were on in every mode,
stock included. The differences are therefore what this package adds to an Airflow that already publishes both,
not the cost of turning them on. The published runs discarded Airflow's console output. `just bench` now writes
it to `.airflow/bench_last_run.log`, so that a failed run shows its cause.

HTTP uses one request of 100,000 or 1,000,000 events, not the paginated demo Dag. The objects stored were
3,288,935 and 33,888,935 bytes. Bytes on the wire (gzip) were 268,710 and 2,649,047. The S3 to Postgres files
were 4,866,895 and 49,668,896 bytes. The incremental Postgres case copies the last 100,000 or 1,000,000 rows
of a 1,000,000-row source table and, when wrapped, reports a cursor on `updated_at`.

| Transfer | Rows | Mode | Runs | Task wall time, median (s) | vs stock | Process wall time, median (s) | Peak RSS, median (MiB) | vs stock |
|---|---|---|---|---|---|---|---|---|
| Postgres → Postgres, full | 100000 | stock | 5 | 2.422 | baseline | 6.414 | 326.8 | baseline |
| Postgres → Postgres, full | 100000 | off | 5 | 2.353 | -0.069 (-2.8%) | 6.565 | 321.5 | -5.297 (-1.6%) |
| Postgres → Postgres, full | 100000 | on | 5 | 2.437 | +0.015 (+0.6%) | 6.409 | 326.0 | -0.828 (-0.3%) |
| Postgres → Postgres, full | 1000000 | stock | 5 | 10.345 | baseline | 14.785 | 725.1 | baseline |
| Postgres → Postgres, full | 1000000 | off | 5 | 10.331 | -0.014 (-0.1%) | 15.020 | 723.8 | -1.219 (-0.2%) |
| Postgres → Postgres, full | 1000000 | on | 5 | 10.366 | +0.021 (+0.2%) | 14.820 | 726.6 | +1.516 (+0.2%) |
| Postgres → Postgres, incremental | 100000 | stock | 5 | 2.466 | baseline | 6.356 | 325.5 | baseline |
| Postgres → Postgres, incremental | 100000 | off | 5 | 2.576 | +0.110 (+4.5%) | 6.465 | 330.1 | +4.594 (+1.4%) |
| Postgres → Postgres, incremental | 100000 | on | 5 | 2.481 | +0.016 (+0.6%) | 6.515 | 324.7 | -0.828 (-0.3%) |
| Postgres → Postgres, incremental | 1000000 | stock | 5 | 10.856 | baseline | 14.988 | 723.8 | baseline |
| Postgres → Postgres, incremental | 1000000 | off | 5 | 10.904 | +0.048 (+0.4%) | 15.367 | 725.4 | +1.609 (+0.2%) |
| Postgres → Postgres, incremental | 1000000 | on | 5 | 10.809 | -0.047 (-0.4%) | 15.237 | 725.3 | +1.453 (+0.2%) |
| S3 → Postgres | 100000 | stock | 5 | 2.527 | baseline | 6.566 | 298.7 | baseline |
| S3 → Postgres | 100000 | off | 5 | 2.503 | -0.023 (-0.9%) | 6.546 | 303.6 | +4.922 (+1.6%) |
| S3 → Postgres | 100000 | on | 5 | 2.562 | +0.036 (+1.4%) | 6.474 | 297.5 | -1.141 (-0.4%) |
| S3 → Postgres | 1000000 | stock | 5 | 10.366 | baseline | 14.644 | 300.7 | baseline |
| S3 → Postgres | 1000000 | off | 5 | 10.012 | -0.354 (-3.4%) | 14.538 | 303.9 | +3.250 (+1.1%) |
| S3 → Postgres | 1000000 | on | 5 | 10.089 | -0.277 (-2.7%) | 14.496 | 300.6 | -0.062 (-0.0%) |
| HTTP → S3 | 100000 | stock | 5 | 1.740 | baseline | 5.784 | 308.9 | baseline |
| HTTP → S3 | 100000 | off | 5 | 1.734 | -0.005 (-0.3%) | 5.859 | 309.8 | +0.938 (+0.3%) |
| HTTP → S3 | 100000 | on | 5 | 1.716 | -0.023 (-1.3%) | 5.729 | 305.5 | -3.391 (-1.1%) |
| HTTP → S3 | 100000 | on_count_rows | 5 | 1.657 | -0.082 (-4.7%) | 5.783 | 321.2 | +12.359 (+4.0%) |
| HTTP → S3 | 1000000 | stock | 5 | 1.939 | baseline | 5.957 | 412.1 | baseline |
| HTTP → S3 | 1000000 | off | 5 | 1.887 | -0.053 (-2.7%) | 5.868 | 413.5 | +1.484 (+0.4%) |
| HTTP → S3 | 1000000 | on | 5 | 1.865 | -0.074 (-3.8%) | 5.870 | 414.2 | +2.094 (+0.5%) |
| HTTP → S3 | 1000000 | on_count_rows | 5 | 2.097 | +0.158 (+8.1%) | 6.078 | 654.7 | +242.609 (+58.9%) |

Enabling stats, without parsing an HTTP body, stayed inside the run-to-run spread of this benchmark. Against the
stock operator, the median task time moved by at most 0.277 s (S3 → Postgres, 1,000,000 rows, −2.7%), and
median peak RSS moved by at most 3.391 MiB. Several "on" medians were slightly below stock. The same is true of
stats off, so the wrapper itself is not a measurable cost here.

The only clear cost is `count_rows` on HTTP → S3 at 1,000,000 events: median task time 2.097 s against 1.939 s
stock (+0.158 s, +8.1%), and median peak RSS 654.7 MiB against 412.1 MiB (+242.609 MiB, +58.9%). That path
parses the JSON body. At 100,000 events the task-time median was still inside the spread; peak RSS was 12.359
MiB above stock (+4.0%).

Machine: Mac16,1, Apple M4, 10 cores, 25,769,803,776 bytes of RAM (24 GiB), macOS 27.2.1. Docker client 28.5.1,
server 29.9.2, Docker Desktop with 10 CPUs and 14,636,097,536 bytes of memory. Python 3.12.12, Apache Airflow
3.4.0, providers common-sql 2.4.0, amazon 9.39.0, http 6.3.0, postgres 7.1.1, openlineage 2.21.0, psycopg
3.3.6, airflow-ingestion-stats 0.1.0. Local services: `postgres:17.6` and `rustfs/rustfs:1.0.7`.

Load averages: 5.14, 9.74, 16.04 after the 240 s pause wait, before `just bench`. At the start of the measured
runs (after seeding): 5.2890625, 9.689453125, 15.98291015625. During the 130 measured runs, load 1 ranged from
5.255859375 to 11.908203125, median 7.993408203125. At the end: 11.0693359375, 8.81689453125, 9.767578125.

To run it again:

```bash
just bench --runs 5 --sizes 100000 1000000 --out 2026-12-04-m4.json
```

```bash
uv run python scripts/bench.py report bench/results/2026-12-04-m4.json
```

`just bench` starts the local services first. Pause other containers on the machine if you can; this run did.

### Progress on and off

Measured on 16 December 2026 on one Linux VM. Two runs, five measured runs per cell after one discarded
warmup, same harness as above. `on` is stats on and progress off. `on_progress` is stats on and progress on.
OpenLineage and StatsD were on in both. These tables do not compare against the stock operator. Nothing below
is estimated, and the numbers are this machine only.

Peak RSS is `ru_maxrss` stored as bytes. On Linux that value is KiB, so the benchmark multiplies it by 1024
before the table divides by 2^20. The 4 December table was already in bytes (macOS).

**Interval 30 seconds** (the recommended interval). Raw runs:
[bench/results/2026-12-16-progress-30s.json](bench/results/2026-12-16-progress-30s.json) and
[bench/results/2026-12-16-progress-30s.csv](bench/results/2026-12-16-progress-30s.csv).

```bash
just bench --runs 5 --sizes 100000 1000000 --modes on on_progress --out 2026-12-16-progress-30s.json
```

```bash
uv run python scripts/bench.py report bench/results/2026-12-16-progress-30s.json --baseline on
```

The command recorded in the file is `scripts/bench.py run --runs 5 --sizes 100000 1000000 --modes on on_progress --out 2026-12-16-progress-30s.json`.
Measured runs started at 2026-12-16T14:20:59.750796+00:00 and ended at 2026-12-16T14:44:18.795253+00:00.
Task wall time in the 80 measured runs ranged from 3.483994 s to 19.612183 s, all below 30 s, so the
reporter's first snapshot did not fire. The difference is the cost of arming it.

| Transfer | Rows | Mode | Runs | Task wall time, median (s) | vs on | Process wall time, median (s) | Peak RSS, median (MiB) | vs on |
|---|---|---|---|---|---|---|---|---|
| Postgres → Postgres, full | 100000 | on | 5 | 4.972 | baseline | 9.491 | 326.4 | baseline |
| Postgres → Postgres, full | 100000 | on_progress | 5 | 5.074 | +0.102 (+2.1%) | 9.647 | 326.4 | +0.055 (+0.0%) |
| Postgres → Postgres, full | 1000000 | on | 5 | 18.826 | baseline | 23.538 | 733.8 | baseline |
| Postgres → Postgres, full | 1000000 | on_progress | 5 | 18.534 | -0.292 (-1.5%) | 23.197 | 733.8 | +0.008 (+0.0%) |
| Postgres → Postgres, incremental | 100000 | on | 5 | 5.180 | baseline | 9.855 | 326.4 | baseline |
| Postgres → Postgres, incremental | 100000 | on_progress | 5 | 5.131 | -0.048 (-0.9%) | 10.091 | 326.5 | +0.121 (+0.0%) |
| Postgres → Postgres, incremental | 1000000 | on | 5 | 18.828 | baseline | 23.469 | 733.7 | baseline |
| Postgres → Postgres, incremental | 1000000 | on_progress | 5 | 19.113 | +0.285 (+1.5%) | 24.072 | 733.7 | +0.020 (+0.0%) |
| S3 → Postgres | 100000 | on | 5 | 5.549 | baseline | 10.729 | 297.0 | baseline |
| S3 → Postgres | 100000 | on_progress | 5 | 5.461 | -0.088 (-1.6%) | 10.527 | 297.2 | +0.129 (+0.0%) |
| S3 → Postgres | 1000000 | on | 5 | 17.394 | baseline | 22.004 | 328.8 | baseline |
| S3 → Postgres | 1000000 | on_progress | 5 | 16.777 | -0.618 (-3.6%) | 21.446 | 329.8 | +0.988 (+0.3%) |
| HTTP → S3 | 100000 | on | 5 | 3.584 | baseline | 8.395 | 301.6 | baseline |
| HTTP → S3 | 100000 | on_progress | 5 | 3.629 | +0.046 (+1.3%) | 8.511 | 301.7 | +0.074 (+0.0%) |
| HTTP → S3 | 1000000 | on | 5 | 3.865 | baseline | 8.494 | 369.7 | baseline |
| HTTP → S3 | 1000000 | on_progress | 5 | 3.827 | -0.038 (-1.0%) | 8.339 | 369.7 | -0.020 (-0.0%) |

Against progress off, the median task time moved by at most 0.618 s (S3 → Postgres, 1,000,000 rows, −3.6%,
and that median was lower with progress armed). The largest increase was 0.285 s (Postgres → Postgres,
incremental, 1,000,000 rows, +1.5%). Median peak RSS moved by at most 0.988 MiB (S3 → Postgres, 1,000,000
rows, +0.3%). Several `on_progress` medians were below `on`.

**Interval 1 second**, so a snapshot can be taken during these transfers. Raw runs:
[bench/results/2026-12-16-progress-1s.json](bench/results/2026-12-16-progress-1s.json) and
[bench/results/2026-12-16-progress-1s.csv](bench/results/2026-12-16-progress-1s.csv).

```bash
BENCH_PROGRESS_INTERVAL=1 just bench --runs 5 --sizes 100000 1000000 --modes on on_progress --out 2026-12-16-progress-1s.json
```

Measured runs started at 2026-12-16T14:44:26.152866+00:00 and ended at 2026-12-16T15:08:47.368726+00:00.
Task wall time in the 80 measured runs ranged from 3.715852 s to 20.247193 s. This line was taken from the
log of a Postgres → Postgres full copy of 100,000 rows while that run was still going:

```
transfer progress {"stream": "public.orders", "source_uri": "postgres://127.0.0.1:27432/source", "destination_uri": "postgres://127.0.0.1:27432/target/public.orders", "rows_read": 100000, "rows_written": 61000, "started_at": "2026-12-16T14:46:21.414400+00:00", "duration_s": 1.0002626860000419, "status": "running"}
```

| Transfer | Rows | Mode | Runs | Task wall time, median (s) | vs on | Process wall time, median (s) | Peak RSS, median (MiB) | vs on |
|---|---|---|---|---|---|---|---|---|
| Postgres → Postgres, full | 100000 | on | 5 | 5.062 | baseline | 9.739 | 326.4 | baseline |
| Postgres → Postgres, full | 100000 | on_progress | 5 | 5.038 | -0.024 (-0.5%) | 9.554 | 326.4 | +0.078 (+0.0%) |
| Postgres → Postgres, full | 1000000 | on | 5 | 18.894 | baseline | 23.667 | 733.8 | baseline |
| Postgres → Postgres, full | 1000000 | on_progress | 5 | 18.709 | -0.185 (-1.0%) | 23.369 | 733.8 | -0.059 (-0.0%) |
| Postgres → Postgres, incremental | 100000 | on | 5 | 4.984 | baseline | 9.289 | 326.3 | baseline |
| Postgres → Postgres, incremental | 100000 | on_progress | 5 | 5.064 | +0.080 (+1.6%) | 9.606 | 326.5 | +0.199 (+0.1%) |
| Postgres → Postgres, incremental | 1000000 | on | 5 | 18.589 | baseline | 23.006 | 733.8 | baseline |
| Postgres → Postgres, incremental | 1000000 | on_progress | 5 | 18.848 | +0.260 (+1.4%) | 23.304 | 733.8 | +0.020 (+0.0%) |
| S3 → Postgres | 100000 | on | 5 | 5.346 | baseline | 9.923 | 297.1 | baseline |
| S3 → Postgres | 100000 | on_progress | 5 | 5.476 | +0.130 (+2.4%) | 10.348 | 297.1 | +0.027 (+0.0%) |
| S3 → Postgres | 1000000 | on | 5 | 17.255 | baseline | 22.516 | 330.0 | baseline |
| S3 → Postgres | 1000000 | on_progress | 5 | 17.753 | +0.499 (+2.9%) | 22.758 | 327.6 | -2.465 (-0.7%) |
| HTTP → S3 | 100000 | on | 5 | 3.995 | baseline | 9.192 | 301.6 | baseline |
| HTTP → S3 | 100000 | on_progress | 5 | 3.762 | -0.232 (-5.8%) | 8.960 | 301.7 | +0.109 (+0.0%) |
| HTTP → S3 | 1000000 | on | 5 | 3.880 | baseline | 8.382 | 369.8 | baseline |
| HTTP → S3 | 1000000 | on_progress | 5 | 3.860 | -0.020 (-0.5%) | 8.336 | 369.8 | +0.008 (+0.0%) |

Against progress off, the median task time moved by at most 0.499 s (S3 → Postgres, 1,000,000 rows, +2.9%).
The largest drop was 0.232 s (HTTP → S3, 100,000 rows, −5.8%). Median peak RSS moved by at most 2.465 MiB
(S3 → Postgres, 1,000,000 rows, −0.7%). The largest RSS increase was 0.199 MiB.

Machine, both runs: hostname `cursor`, `Intel(R) Xeon(R) Processor` as reported by `/proc/cpuinfo`, 4 cores,
16,780,607,488 bytes of RAM, Linux 6.12.115+, glibc 2.39. Docker client and server 29.1.3, `ncpu=4`,
`mem=16780607488`. Python 3.12.3, Apache Airflow 3.4.0, providers common-sql 2.4.0, amazon 9.39.0, http 6.3.0,
postgres 7.1.1, openlineage 2.21.0, psycopg 3.3.6, airflow-ingestion-stats 0.1.0. Local services:
`postgres:17.6` and `rustfs/rustfs:1.0.7`. Three containers were running, the project's own.

Load average at the start of the 30 s measured runs: 0.69140625, 0.4501953125, 0.1943359375. During those
80 runs, load 1 ranged from 0.95556640625 to 2.4609375, median 1.748291015625. At the end: 1.2333984375,
1.60791015625, 1.42333984375. At the start of the 1 s measured runs: 2.078125, 1.7705078125, 1.47802734375.
During those 80 runs, load 1 ranged from 1.07763671875 to 2.6259765625, median 1.72021484375. At the end:
1.07763671875, 1.533203125, 1.67626953125.

## Why a mixin

| Option | For | Against |
|---|---|---|
| Mixin or wrapper alone | Explicit. Has the task context and gives OpenLineage its methods | Stock `execute` methods return no counts |
| Patching hook classes | No Dag changes | Affects every task in the process and cannot tell a transfer from another query |
| Listener | Decoupled. Knows the final task state | Measures nothing. Runs after the final state is sent, and OpenLineage would not see its facets |
| Airflow's hook lineage collector | `DbApiHook` already reports `row_count` there | No bytes, no record of a failed load, 200 entries per task by default, and needs a lineage reader |

This package uses a mixin, and counts only on the hook objects that belong to that operator. Nothing is patched
globally. The cost is one changed import per task, and a small class for each operator you want to support. It
also depends on how those operators call their hooks, so a provider upgrade can break a count. The e2e tests
compare the counts with the target to catch that.

The hook lineage collector looks like the best route for doing this inside Airflow itself.

## What the numbers mean

- `rows_written` is what the driver reported as affected, counted when the transaction commits. If a load fails
  halfway, the rows already committed are reported with `status: failed`. An upsert counts inserts and updates.
- Exact write counts need psycopg 3, which is what the Postgres provider uses with SQLAlchemy 2. With another
  driver, `rows_written` stays empty unless `requery_counts` is on.
- Database drivers do not expose bytes, so transfers report none for a database side.
- `bytes_read` over HTTP counts bytes on the wire, so a compressed response counts at its compressed size.
- `S3ToSqlOperator` ignores its `schema` argument when it inserts (amazon provider 9.39.0). Put the schema in
  `table`. The stats report the table it really writes to.
- `HttpToS3Operator` makes one request. The example Dag maps it over the pages.
- Deferrable `GenericTransfer` runs publish nothing. Their rows arrive across several processes.

## License

[Apache License 2.0](LICENSE)
