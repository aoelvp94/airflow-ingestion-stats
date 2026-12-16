from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import seed
from conftest import query, statistics


def _progress_snapshot(line: str) -> dict:
    text = line.split("transfer progress ", 1)[1]
    return json.JSONDecoder().raw_decode(text[text.find("{") :])[0]


def test_full_copy_matches_the_target_in_every_channel(orders, run_dag):
    result = run_dag("postgres_to_postgres")
    stats = result.stats["copy_orders"]
    actual = query("target_pg", "SELECT count(*) FROM orders")

    assert result.returncode == 0
    assert actual == query("source_pg", "SELECT count(*) FROM orders") > 0
    assert (stats.rows_read, stats.rows_written, stats.status) == (actual, actual, "success")
    assert (stats.stream, stats.cursor_value, stats.requeried_fields) == ("orders", None, ())
    assert stats.bytes_read is stats.bytes_written is None
    assert stats.source_uri.endswith("/source") and "@" not in stats.source_uri
    assert stats.destination_uri.endswith("/target/public.orders")

    tags = "dag_id=postgres_to_postgres,task_id=copy_orders,stream=orders,status=success"
    assert f"airflow.transfer.rows_read,{tags}:{actual}|c" in result.metrics
    assert f"airflow.transfer.rows_written,{tags}:{actual}|c" in result.metrics
    assert any(m.startswith(f"airflow.transfer.duration,{tags}:") for m in result.metrics)
    assert not any("bytes" in m for m in result.metrics)

    event = result.event("copy_orders", "COMPLETE")
    (source,), (target,) = event["inputs"], event["outputs"]
    assert (source["name"], statistics(source, "input")) == ("source.public.orders", {"rowCount": actual})
    assert (target["name"], statistics(target, "output")) == ("target.public.orders", {"rowCount": actual})


def test_a_slow_copy_logs_progress_and_keeps_the_final_record(orders, run_dag):
    query("source_pg", "DELETE FROM orders WHERE id > 40")
    query(
        "target_pg",
        """
        CREATE OR REPLACE FUNCTION ingestion_stats_sleep() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_sleep(0.08);
            RETURN NEW;
        END;
        $$
        """,
    )
    query("target_pg", "DROP TRIGGER IF EXISTS ingestion_stats_sleep ON orders")
    query(
        "target_pg",
        """
        CREATE TRIGGER ingestion_stats_sleep
        BEFORE INSERT ON orders
        FOR EACH ROW EXECUTE FUNCTION ingestion_stats_sleep()
        """,
    )
    try:
        result = run_dag(
            "postgres_to_postgres",
            env={"AIRFLOW_INGESTION_STATS_PROGRESS_INTERVAL": "0.4"},
        )
    finally:
        query("target_pg", "DROP TRIGGER IF EXISTS ingestion_stats_sleep ON orders")
        query("target_pg", "DROP FUNCTION IF EXISTS ingestion_stats_sleep()")

    stats = result.stats["copy_orders"]
    actual = query("target_pg", "SELECT count(*) FROM orders")
    assert result.returncode == 0
    assert actual == query("source_pg", "SELECT count(*) FROM orders") == 40
    assert (stats.rows_read, stats.rows_written, stats.status) == (actual, actual, "success")
    assert stats.cursor_value is None

    lines = [line for line in result.log.splitlines() if "transfer progress " in line]
    assert len(lines) >= 2
    snapshots = [_progress_snapshot(line) for line in lines]
    assert all(item["status"] == "running" and item["stream"] == "orders" for item in snapshots)
    assert all("cursor_value" not in item and "ended_at" not in item for item in snapshots)
    assert any(item["rows_read"] == actual for item in snapshots)
    assert all(item["duration_s"] < stats.duration_s for item in snapshots)

    assert any("transfer.progress.rows_read" in metric and "|g" in metric for metric in result.metrics)
    assert any(metric.startswith("airflow.transfer.rows_read,") for metric in result.metrics)
    assert not any("transfer.progress" in metric and metric.endswith("|c") for metric in result.metrics)

    event = result.event("copy_orders", "COMPLETE")
    assert statistics(event["outputs"][0], "output") == {"rowCount": actual}


def test_incremental_reports_the_cursor_and_only_the_new_rows(orders, run_dag):
    run_dag("postgres_to_postgres_incremental")
    before = query("target_pg", "SELECT count(*) FROM orders_incremental")
    seed.append_orders(120)

    stats = run_dag("postgres_to_postgres_incremental").stats["copy_new_orders"]
    assert query("target_pg", "SELECT count(*) FROM orders_incremental") - before == 120
    assert (stats.rows_read, stats.rows_written, stats.cursor_field) == (120, 120, "updated_at")
    newest = query("target_pg", "SELECT max(updated_at) FROM orders_incremental")
    assert datetime.fromisoformat(stats.cursor_value) == newest

    stats = run_dag("postgres_to_postgres_incremental").stats["copy_new_orders"]
    assert (stats.rows_read, stats.rows_written, stats.cursor_value) == (0, 0, None)


def test_edge_cases(orders, run_dag):
    for statement in (
        "DROP TABLE IF EXISTS edge_check, edge_paginated, edge_upsert, edge_join",
        "CREATE TABLE edge_check (id int CHECK (id <> 2200))",
        "CREATE TABLE edge_paginated (id int)",
        "CREATE TABLE edge_upsert (id int PRIMARY KEY, v text)",
        "CREATE TABLE edge_join (id bigint)",
        "INSERT INTO edge_upsert SELECT g, 'old' FROM generate_series(1, 100) g",
    ):
        query("target_pg", statement)
    query("source_pg", "DROP TABLE IF EXISTS orders_copy")
    query("source_pg", "CREATE TABLE orders_copy AS SELECT * FROM orders LIMIT 10")

    result = run_dag("edge_cases", Path(__file__).parent / "dags")
    counts = {t: (s.rows_read, s.rows_written, s.status) for t, s in result.stats.items()}
    assert counts == {
        "fails_in_third_batch": (2500, 2000, "failed"),
        "paginated": (2500, 2500, "success"),
        "upsert_looks_up_the_primary_key": (300, 300, "success"),
        "empty_source": (0, 0, "success"),
        "joins_two_tables": (10, 10, "success"),
    }
    assert query("target_pg", "SELECT count(*) FROM edge_check") == 2000
    assert query("target_pg", "SELECT count(*) FROM edge_paginated") == 2500
    assert query("target_pg", "SELECT count(*) FROM edge_upsert WHERE v = 'new'") == 300
    assert query("target_pg", "SELECT count(*) FROM edge_join") == 10

    failed = result.event("fails_in_third_batch", "FAIL")
    assert statistics(failed["outputs"][0], "output") == {"rowCount": 2000}
    joined = result.event("joins_two_tables", "COMPLETE")
    assert [statistics(d, "input") for d in joined["inputs"]] == [{}, {}]
    assert statistics(joined["outputs"][0], "output") == {"rowCount": 10}
