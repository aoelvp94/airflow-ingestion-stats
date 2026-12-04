from __future__ import annotations

import csv
from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import DAG

from airflow_ingestion_stats.operators.s3_to_sql import S3ToSqlWithStats


def parse_csv(path):
    with open(path, newline="") as file:
        yield from csv.reader(file)


with DAG(
    "s3_to_postgres", start_date=datetime(2026, 1, 1), schedule=None, max_active_runs=1, tags=["ingestion"]
):
    truncate = SQLExecuteQueryOperator(
        task_id="truncate", conn_id="target_pg", sql="TRUNCATE public.orders_from_s3"
    )
    truncate >> S3ToSqlWithStats(
        task_id="load_orders",
        stream="orders",
        s3_bucket="ingestion",
        s3_key="orders.csv",
        aws_conn_id="local_s3",
        sql_conn_id="target_pg",
        table="public.orders_from_s3",
        column_list=["id", "customer", "amount", "updated_at"],
        parser=parse_csv,
    )
