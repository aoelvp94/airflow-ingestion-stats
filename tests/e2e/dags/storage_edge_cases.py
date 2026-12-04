from __future__ import annotations

import csv
from datetime import datetime

from airflow.sdk import DAG

from airflow_ingestion_stats.operators.http_to_s3 import HttpToS3WithStats
from airflow_ingestion_stats.operators.s3_to_sql import S3ToSqlWithStats


def parse_ids(path):
    with open(path, newline="") as file:
        for row in csv.reader(file):
            yield row[:1]


def parse_then_fail(path):
    for n, row in enumerate(parse_ids(path), 1):
        if n > 1500:
            raise ValueError("bad line")
        yield row


S3 = {"s3_bucket": "ingestion", "aws_conn_id": "local_s3"}

with DAG("storage_edge_cases", start_date=datetime(2026, 1, 1), schedule=None):
    S3ToSqlWithStats(
        task_id="parser_fails",
        s3_key="orders.csv",
        sql_conn_id="target_pg",
        table="edge_s3",
        parser=parse_then_fail,
        **S3,
    )
    S3ToSqlWithStats(
        task_id="schema_is_ignored",
        s3_key="orders.csv",
        sql_conn_id="target_pg",
        schema="other",
        table="edge_s3_schema",
        parser=parse_ids,
        **S3,
    )
    HttpToS3WithStats(
        task_id="http_error", http_conn_id="demo_api", endpoint="missing", s3_key="never.json", **S3
    )
    HttpToS3WithStats(
        task_id="bytes_only",
        http_conn_id="demo_api",
        endpoint="events",
        data={"page": 1, "page_size": 10, "token": "not-a-real-secret"},
        headers={"Accept-Encoding": "identity"},
        s3_key="bytes_only.json",
        replace=True,
        **S3,
    )
