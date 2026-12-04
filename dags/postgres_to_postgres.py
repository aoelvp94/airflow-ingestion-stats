from __future__ import annotations

from datetime import datetime

from airflow.sdk import DAG, Asset

from airflow_ingestion_stats.operators.generic_transfer import GenericTransferWithStats

orders_incremental = Asset("orders_incremental")

with DAG("postgres_to_postgres", start_date=datetime(2026, 1, 1), schedule=None, tags=["ingestion"]):
    GenericTransferWithStats(
        task_id="copy_orders",
        stream="orders",
        sql="SELECT id, customer, amount, updated_at FROM public.orders",
        source_conn_id="source_pg",
        destination_conn_id="target_pg",
        destination_table="public.orders",
        preoperator="TRUNCATE public.orders",
    )


def save_cursor(context, result=None):
    stats = context["task"].transfer_stats
    if stats and stats.cursor_value:
        context["asset_state_store"][orders_incremental].set("cursor", stats.cursor_value)


with DAG(
    "postgres_to_postgres_incremental",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    max_active_runs=1,
    tags=["ingestion"],
):
    GenericTransferWithStats(
        task_id="copy_new_orders",
        stream="orders",
        cursor_field="updated_at",
        sql="""
            SELECT id, customer, amount, updated_at FROM public.orders
            WHERE updated_at > '{{ asset_state_store.get("cursor", "-infinity") }}'
        """,
        source_conn_id="source_pg",
        destination_conn_id="target_pg",
        destination_table="public.orders_incremental",
        insert_args={
            "replace": True,
            "target_fields": ["id", "customer", "amount", "updated_at"],
            "replace_index": "id",
        },
        outlets=[orders_incremental],
        post_execute=save_cursor,
    )
