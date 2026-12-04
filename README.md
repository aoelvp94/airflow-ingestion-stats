# airflow-ingestion-stats

Standard ingestion statistics for Apache Airflow 3 transfers: rows read and committed, bytes, files, duration,
status and cursor, per stream. Any value a transfer does not know stays empty. Nothing is estimated.

Status: the contract, the three publishers and the Postgres to Postgres transfer work. The S3 and HTTP
transfers, the "Ingestion" view and the benchmark are not built yet. See [docs/design.md](docs/design.md).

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

`just test` runs the unit tests without services. `just e2e` starts Postgres, migrates the Airflow database and
runs real Dags, comparing the stats with the rows in the target. `just down` stops everything and deletes the
data.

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
| `cursor_field` | Reports the highest value of this source column, on success only. Saving it is up to the Dag: see [dags/postgres_to_postgres.py](dags/postgres_to_postgres.py) |
| `collect_stats=False` | Runs the stock operator untouched |
| `requery_counts=True` | Allows extra `count(*)` queries when the driver gives no exact count. The field is then listed in `requeried_fields` |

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

## What the numbers mean

- `rows_written` is what the driver reported as affected, counted when the transaction commits. If a load fails
  halfway, the rows already committed are reported with `status: failed`. An upsert counts inserts and updates.
- Exact write counts need psycopg 3, which is what the Postgres provider uses with SQLAlchemy 2. With another
  driver, `rows_written` stays empty unless `requery_counts` is on.
- Database drivers do not expose bytes, so database to database transfers report none.
- Deferrable `GenericTransfer` runs publish nothing. Their rows arrive across several processes.
