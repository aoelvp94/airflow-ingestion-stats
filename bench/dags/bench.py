from __future__ import annotations

import csv
import os
from datetime import datetime

from airflow.providers.amazon.aws.transfers.http_to_s3 import HttpToS3Operator
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.generic_transfer import GenericTransfer
from airflow.sdk import DAG

from airflow_ingestion_stats.operators.generic_transfer import GenericTransferWithStats
from airflow_ingestion_stats.operators.http_to_s3 import HttpToS3WithStats
from airflow_ingestion_stats.operators.s3_to_sql import S3ToSqlWithStats

MODE = os.environ.get("BENCH_MODE", "stock")
ROWS = int(os.environ.get("BENCH_ROWS", "100000"))
SOURCE_ROWS = int(os.environ.get("BENCH_SOURCE_ROWS", "1000000"))

WRAPPERS = {
    "stock": {},
    "off": {"collect_stats": False},
    "on": {},
    "on_count_rows": {},
    # Progress is armed by AIRFLOW_INGESTION_STATS_PROGRESS_INTERVAL in the benchmark runner.
    "on_progress": {},
}


def pick(stock, wrapped):
    return stock if MODE == "stock" else wrapped


def count_events(response):
    return len(response.json()["data"])


def parse_csv(path):
    with open(path, newline="") as file:
        yield from csv.reader(file)


def dag(dag_id):
    return DAG(dag_id, start_date=datetime(2026, 1, 1), schedule=None, catchup=False)


FIELDS = "id, customer, amount, updated_at"

with dag("bench_pg_full"):
    pick(GenericTransfer, GenericTransferWithStats)(
        task_id="transfer",
        sql=f"SELECT {FIELDS} FROM public.orders WHERE id <= {ROWS}",
        source_conn_id="source_pg",
        destination_conn_id="target_pg",
        destination_table="public.orders",
        preoperator="TRUNCATE public.orders",
        **WRAPPERS[MODE],
    )

with dag("bench_pg_incremental"):
    pick(GenericTransfer, GenericTransferWithStats)(
        task_id="transfer",
        sql=(
            f"SELECT {FIELDS} FROM public.orders WHERE updated_at > "
            f"timestamptz '2026-01-01 00:00:00+00' + {SOURCE_ROWS - ROWS} * interval '1 second'"
        ),
        source_conn_id="source_pg",
        destination_conn_id="target_pg",
        destination_table="public.orders_incremental",
        preoperator="TRUNCATE public.orders_incremental",
        insert_args={"replace": True, "target_fields": FIELDS.split(", "), "replace_index": "id"},
        **(WRAPPERS[MODE] | ({} if MODE == "stock" else {"cursor_field": "updated_at"})),
    )

with dag("bench_s3_pg"):
    pick(S3ToSqlOperator, S3ToSqlWithStats)(
        task_id="transfer",
        s3_bucket="ingestion",
        s3_key=f"bench/orders_{ROWS}.csv",
        aws_conn_id="local_s3",
        sql_conn_id="target_pg",
        table="public.orders_from_s3",
        column_list=FIELDS.split(", "),
        parser=parse_csv,
        **WRAPPERS[MODE],
    )

http_extra = {} if MODE == "stock" else {"stream": "events", **WRAPPERS[MODE]}
if MODE == "on_count_rows":
    http_extra["count_rows"] = count_events

with dag("bench_http_s3"):
    pick(HttpToS3Operator, HttpToS3WithStats)(
        task_id="transfer",
        http_conn_id="demo_api",
        endpoint="events",
        data={"page": 1, "page_size": ROWS},
        aws_conn_id="local_s3",
        s3_bucket="ingestion",
        s3_key=f"bench/events_{ROWS}.json",
        replace=True,
        **http_extra,
    )
