# airflow-ingestion-stats

Standard ingestion statistics for Apache Airflow 3 transfers: rows read and committed, bytes, files, duration,
status and cursor, per stream. Any value a transfer does not know stays empty. Nothing is estimated.

Status: the contract, the three publishers, the transfers below and the "Ingestion" view work. The benchmark is
not built yet, so the overhead is not measured. See [docs/design.md](docs/design.md) for the design.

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

`S3ToSqlWithStats` ([example](dags/s3_to_postgres.py)) and `HttpToS3WithStats` ([example](dags/http_to_s3.py))
work the same way. `HttpToS3WithStats` adds one argument, `count_rows`: a function that takes the response and
returns its number of rows. It is optional because it usually means parsing a body the operator only copies.

Custom code can publish the same stats to XCom and metrics:

```python
from airflow_ingestion_stats.recorder import StreamRecorder, record_transfer

recorder = StreamRecorder("orders")
with record_transfer(context, recorder):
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
