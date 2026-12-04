from __future__ import annotations

from datetime import datetime

from airflow.sdk import DAG

from airflow_ingestion_stats.operators.generic_transfer import GenericTransferWithStats

ARGS = {"source_conn_id": "source_pg", "destination_conn_id": "target_pg"}

with DAG("edge_cases", start_date=datetime(2026, 1, 1), schedule=None):
    GenericTransferWithStats(
        task_id="fails_in_third_batch",
        sql="SELECT g FROM generate_series(1, 2500) g ORDER BY g",
        destination_table="edge_check",
        **ARGS,
    )
    GenericTransferWithStats(
        task_id="paginated",
        sql="SELECT g FROM generate_series(1, 2500) g ORDER BY g",
        page_size=1000,
        destination_table="edge_paginated",
        insert_args={"executemany": True},
        **ARGS,
    )
    GenericTransferWithStats(
        task_id="upsert_looks_up_the_primary_key",
        sql="SELECT g, 'new' FROM generate_series(1, 300) g",
        destination_table="public.edge_upsert",
        insert_args={"replace": True, "target_fields": ["id", "v"]},
        **ARGS,
    )
    GenericTransferWithStats(
        task_id="empty_source",
        sql="SELECT 1 WHERE false",
        destination_table="edge_paginated",
        **ARGS,
    )
    GenericTransferWithStats(
        task_id="joins_two_tables",
        sql="SELECT a.id FROM orders a JOIN orders_copy b ON a.id = b.id",
        destination_table="edge_join",
        **ARGS,
    )
