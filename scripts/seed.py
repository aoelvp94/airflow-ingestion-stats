"""Create the demo tables if needed and append N orders to the source."""

from __future__ import annotations

import os
import sys

import psycopg

COLUMNS = """
    id bigint PRIMARY KEY,
    customer text NOT NULL,
    amount numeric(12, 2) NOT NULL,
    updated_at timestamptz NOT NULL
"""


def connect(conn_id: str) -> psycopg.Connection:
    return psycopg.connect(os.environ[f"AIRFLOW_CONN_{conn_id.upper()}"], autocommit=True)


def create_tables() -> None:
    for conn_id, tables in {"source_pg": ["orders"], "target_pg": ["orders", "orders_incremental"]}.items():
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


if __name__ == "__main__":
    create_tables()
    append_orders(int(sys.argv[1]))
    print(f"Appended {sys.argv[1]} orders")
