from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pytest

import seed
from conftest import query


@pytest.fixture
def orders():
    seed.create_tables()
    seed.append_orders(2500)


def statistics(dataset, side):
    facet = dataset.get(f"{side}Facets", {}).get(f"{side}Statistics", {})
    return {k: v for k, v in facet.items() if not k.startswith("_")}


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
