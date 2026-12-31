# Design: ingestion stats for Airflow 3 transfers

Package: `airflow-ingestion-stats`. Standalone, with no dependency on other projects. The contract, the
three publishers, the transfer wrappers, opt-in progress reporting, the Ingestion view and the overhead
benchmark all ship today.

Target versions, from the official 3.4.0 constraints file: Airflow 3.4.0, Task SDK 1.4.0, common-sql 2.4.0,
postgres 7.1.1, amazon 9.39.0, http 6.3.0, openlineage 2.21.0. Newer provider releases exist on PyPI;
the constraint set is the tested combination, so `uv.lock` follows it.

"Probed" below means it was checked against these versions in a throwaway environment. "Read" means the
installed source was inspected. The sections below describe that shipped design.

## 1. Contract

`TransferStats` is a frozen dataclass, one instance per stream. Every field defaults to `None`, which means
"not known". Zero means a measured zero.

| Field | Meaning |
|---|---|
| `stream` | Logical stream name |
| `source_uri`, `destination_uri` | No credentials, ever |
| `rows_read` | Rows handed over by the source |
| `rows_written` | Rows the target reported as affected, in committed transactions only |
| `bytes_read`, `bytes_written` | Bytes through the data path |
| `files_read`, `files_written` | Objects or files |
| `started_at`, `ended_at`, `duration_s` | UTC ISO 8601 timestamps; duration from a monotonic clock |
| `cursor_field`, `cursor_value` | Incremental only; the value is a string and is set only on success |
| `status` | `running` while a transfer is in progress, otherwise `success` or `failed` |
| `requeried_fields` | Names of fields obtained by an opt-in re-query |

`cursor_field` and `requeried_fields` are package-specific fields on top of the shared contract.

Serialized form: `{"schema_version": 1, "streams": [{...}]}`. Unknown fields are omitted.

`rows_written` counts affected rows. An upsert that updates 100 rows and inserts 2,400 reports 2,500.

## 2. Publishing

Stats are published when `execute` ends, on success and on failure. A publishing error is logged and never
fails the transfer.

| Channel | How | Limits |
|---|---|---|
| XCom | `ti.xcom_push("transfer_stats", ...)`. `return_value` is untouched | Lives as long as the XCom |
| Metrics | `airflow.sdk.observability.stats`, which routes to StatsD, Datadog or OpenTelemetry. Counters `transfer.rows_read`, `rows_written`, `bytes_*`, `files_*`; timing `transfer.duration`. Tags: dag_id, task_id, stream, status | Plain StatsD drops tags (read), so per-stream metrics need InfluxDB-style tags, Datadog or OTel |
| OpenLineage | `get_openlineage_facets_on_complete` and `_on_failure` return datasets with `inputStatistics` and `outputStatistics` (`rowCount`, `size`, `fileCount`) | Needs the openlineage provider, an optional extra |

OpenLineage details:

- Stock `GenericTransfer` emits a task event with no datasets. The source appears only in child query events,
  and the target never appears, because the parser finds no table in `INSERT ... VALUES (%s,%s)` (probed).
- We build the output dataset from `destination_table` and parse the input from the SQL.
- If a query reads several tables, the row count belongs to none of them, so input statistics are omitted.
- Once an operator returns datasets, the provider skips its hook-level fallback (read), so those child query
  events disappear for wrapped tasks.

## 2a. Progress

A progress snapshot is the same `TransferStats` with `status: running`, the counts known so far and
`duration_s` as elapsed time. `ended_at` and `cursor_value` stay empty. `running` is not a finished
status: `finish` still publishes only `success` or `failed`.

The interval is time, configurable, and off unless set. Thirty seconds is the interval to use when
turning it on. Rows and bytes are snapshot fields. A row interval would mean a different amount of work
for every route, and several routes do not know bytes until a call returns.

The timer is a thread inside `record_transfer`, one place for every route. `add` does not read the clock,
so a counter update stays one dict write when progress is off and one locked add when it is on. The
thread is what produces a line during a blocked `get_records` or `insert_rows`. Routes keep feeding
counters. The S3 parser flushes a local row count on each snapshot instead of calling `add` per row.

Each snapshot is logged as JSON and sent as gauges `transfer.progress.*` (including `duration_s` in
seconds). It is not pushed to XCom and not given to OpenLineage. The XCom key `transfer_stats` remains
one finished record, which is what the view and current consumers read. That finished record is also
logged, as `transfer stats`, after the last snapshot. OpenLineage statistics facets
are completion facts on the complete or fail event; a partial count there would look final.

`rows_written` in a snapshot counts only committed transactions, same as the finished record.

## 3. Getting stats from existing operators

| Option | For | Against |
|---|---|---|
| A. Subclass or mixin alone | Explicit, has the task context, gives OpenLineage its methods | Upstream `execute` returns no counts, so it has nothing to report by itself |
| B. Patch hook classes globally | No Dag changes | Affects every task in the process; cannot tell a transfer from any other query |
| C. Listener that reads pushed stats | Decoupled; knows the final task state | Measures nothing; runs after the terminal state is sent (read); OpenLineage has its own listener and would not see our facets |
| D. Airflow's hook lineage collector | `DbApiHook` already reports `row_count` there (read) | No bytes; no insert record when a load fails; capped at 200 entries per task by default; active only with a lineage reader installed |

**Choice: A for lifecycle, plus B narrowed to the hook instances of one operator.** A mixin wraps `execute`,
opens a recorder, instruments only that operator's own objects, then publishes. Nothing is patched globally.
Dag authors change one import, for example `GenericTransfer` to `GenericTransferWithStats`. Custom code can use
the same recorder as a context manager, for XCom and metrics only.

D is the most interesting upstream path, since part of the data is already there. The README says so.

### Where each number comes from

| Transfer | Read side | Write side |
|---|---|---|
| `GenericTransfer` (Postgres to Postgres) | `len()` of each `get_records` batch; bytes unknown | Driver `rowcount`, added to the total on `commit()`; bytes unknown |
| `S3ToSqlOperator` (S3 to Postgres) | Size of the downloaded file; rows yielded by `parser` | Same as above |
| `HttpToS3Operator` (HTTP to S3) | Bytes over the wire from `response.raw.tell()`; rows only with an opt-in `count_rows` callable, because it must parse the body | Length of the bytes given to `load_bytes`; one file |

Probe results for the write side, 2,500 source rows on Postgres 17 with psycopg 3:

| Case | Read | Written | Rows in target |
|---|---|---|---|
| Plain insert | 2,500 | 2,500 | 2,500 |
| `executemany=True` | 2,500 | 2,500 | 2,500 |
| Upsert over 100 existing rows | 2,500 | 2,500 | 2,500 |
| Constraint failure in the third batch | 2,500 | 2,000 | 2,000 |

A gzip response reported 2,206 wire bytes for a 12,900-byte body, so `bytes_read` means wire bytes.

`rowcount` after `executemany` is not dependable across drivers. For drivers other than psycopg 3,
`rows_written` stays `None` unless the user opts into a re-query, which is listed in `requeried_fields`.

### Incremental case

`cursor_field="updated_at"` takes the maximum of that column from the rows already in memory. The package
reports the cursor and does not manage it. The demo Dag stores it in Airflow's asset state store.

### HTTP pagination

`HttpToS3Operator` makes one request and has no pagination (read). The demo maps it over pages, so each page is
a mapped task instance with its own stats, and the view sums them per stream and run.

### Not in version 1

Deferrable `GenericTransfer`: rows arrive across several processes. The wrapper will log a warning and publish
nothing rather than a partial count.

## 4. Plugin

- `AirflowPlugin` with one `fastapi_apps` entry (JSON API plus one static page) and `external_views` entries for
  the navigation menu and the Dag page. Airflow shows these in an iframe.
- Plain HTML, JavaScript and inline SVG trends. No Node build.
- It reads only XComs with key `transfer_stats` and knows nothing about operators.
- Airflow does not authorize mounted plugin apps (read), and core's Dag-filter dependencies fail inside them
  because they look up the parent app's state (probed). The API therefore checks the user, XCom access and
  readable Dags itself. An unauthenticated call returned 401 and a viewer token returned data (probed).
- Each `url_route` must be unique, or Airflow drops the second view (probed).
- The public XCom list endpoint omits values (read), which would mean one request per entry. The API queries
  Airflow's XCom model instead. That is internal and changed in 3.4, so it stays in one small module.
- With a custom XCom backend that stores references, the view cannot show those values.

## 5. Tests and benchmark

- Unit tests: contract, XCom, metrics, OpenLineage, and the commit-aware counter, including rollback.
- e2e: one Dag per transfer, asserting stats against real counts in the target.
- Benchmark: stock operator against wrapped operator, 100k and 1M rows, at least 5 runs each, a fresh process
  per run, median wall time and peak RSS. Mode `on_progress` is the same comparison with progress on.
  Measured results are in the README and in `bench/results/`.
- Docker Compose uses non-default ports, because 5432, 8080 and 9000 are already taken on this machine.

## 6. Object store

MinIO was the first choice, but `minio/minio` could not be pulled without a login from Docker Hub or Quay on
2026-12-04, so a clean clone would fail. The local stack uses `rustfs/rustfs:1.0.7`, which is S3-compatible.
The package only talks to the S3 API, so this affects the compose file and nothing else.
