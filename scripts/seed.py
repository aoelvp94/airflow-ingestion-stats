"""Create the demo tables if needed, append N orders to the source and export them all to S3 as CSV."""

from __future__ import annotations

import os
import sys
import tempfile

import boto3
import psycopg

BUCKET = "ingestion"

COLUMNS = """
    id bigint PRIMARY KEY,
    customer text NOT NULL,
    amount numeric(12, 2) NOT NULL,
    updated_at timestamptz NOT NULL
"""

TABLES = {"source_pg": ["orders"], "target_pg": ["orders", "orders_incremental", "orders_from_s3"]}


def connect(conn_id: str) -> psycopg.Connection:
    return psycopg.connect(os.environ[f"AIRFLOW_CONN_{conn_id.upper()}"], autocommit=True)


def create_tables() -> None:
    for conn_id, tables in TABLES.items():
        with connect(conn_id) as conn:
            for table in tables:
                conn.execute(f"CREATE TABLE IF NOT EXISTS {table} ({COLUMNS})")


def append_orders(rows: int) -> None:
    with connect("source_pg") as conn:
        conn.execute(
            """
            INSERT INTO orders
            SELECT last.id + g, 'customer-' || g %% 1000, (g %% 100000) / 100.0,
                   timestamptz '2026-01-01 00:00:00+00' + (last.id + g) * interval '1 second'
            FROM (SELECT coalesce(max(id), 0) AS id FROM orders) last, generate_series(1, %s::bigint) g
            """,
            (rows,),
        )


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
    )


def export_orders() -> None:
    s3 = s3_client()
    if BUCKET not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=BUCKET)
    with tempfile.TemporaryFile() as file, connect("source_pg") as conn:
        with conn.cursor().copy("COPY (SELECT * FROM orders ORDER BY id) TO STDOUT (FORMAT csv)") as copy:
            for chunk in copy:
                file.write(chunk)
        file.seek(0)
        s3.upload_fileobj(file, BUCKET, "orders.csv")


if __name__ == "__main__":
    create_tables()
    append_orders(int(sys.argv[1]))
    export_orders()
    print(f"Appended {sys.argv[1]} orders")
