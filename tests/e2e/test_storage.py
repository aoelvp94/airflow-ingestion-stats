from __future__ import annotations

import json
from pathlib import Path

import seed
from conftest import query, statistics


def test_s3_to_postgres_matches_the_target(orders, run_dag):
    result = run_dag("s3_to_postgres")
    stats = result.stats["load_orders"]
    rows = query("target_pg", "SELECT count(*) FROM orders_from_s3")
    size = seed.s3_client().head_object(Bucket=seed.BUCKET, Key="orders.csv")["ContentLength"]

    assert rows == query("source_pg", "SELECT count(*) FROM orders") > 0
    assert (stats.rows_read, stats.rows_written, stats.status) == (rows, rows, "success")
    assert (stats.files_read, stats.bytes_read, stats.bytes_written) == (1, size, None)
    assert "airflow.transfer.bytes_read,dag_id=s3_to_postgres,task_id=load_orders," in "".join(result.metrics)

    event = result.event("load_orders", "COMPLETE")
    (source,), (target,) = event["inputs"], event["outputs"]
    assert (source["namespace"], source["name"]) == ("s3://ingestion", "orders.csv")
    assert statistics(source, "input") == {"rowCount": rows, "size": size, "fileCount": 1}
    assert (target["name"], statistics(target, "output")) == (
        "target.public.orders_from_s3",
        {"rowCount": rows},
    )


def test_http_to_s3_matches_the_stored_objects(orders, run_dag):
    result = run_dag("http_to_s3")
    s3 = seed.s3_client()
    assert sorted(result.stats) == ["copy_events[0]", "copy_events[1]", "copy_events[2]"]
    total = 0
    for stats in result.stats.values():
        bucket, _, key = stats.destination_uri.removeprefix("s3://").partition("/")
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        stored = len(json.loads(body)["data"])
        assert (stats.rows_read, stats.rows_written) == (stored, stored)
        assert (stats.files_written, stats.bytes_written) == (1, len(body))
        assert 0 < stats.bytes_read < stats.bytes_written
        total += stored
    assert total == 2350

    events = [e for e in result.events if e["job"]["name"] == "http_to_s3.copy_events"]
    outputs = [statistics(e["outputs"][0], "output") for e in events if e["eventType"] == "COMPLETE"]
    expected = [
        {"rowCount": s.rows_written, "size": s.bytes_written, "fileCount": 1} for s in result.stats.values()
    ]
    assert sorted(outputs, key=str) == sorted(expected, key=str)


def test_storage_edge_cases(orders, run_dag):
    for statement in (
        "DROP SCHEMA IF EXISTS other CASCADE",
        "CREATE SCHEMA other",
        "DROP TABLE IF EXISTS edge_s3, edge_s3_schema",
        "CREATE TABLE edge_s3 (id bigint)",
        "CREATE TABLE edge_s3_schema (id bigint)",
        "CREATE TABLE other.edge_s3_schema (id bigint)",
    ):
        query("target_pg", statement)
    stats = run_dag("storage_edge_cases", Path(__file__).parent / "dags").stats

    failed = stats["parser_fails"]
    assert (failed.rows_read, failed.rows_written, failed.status) == (1500, 1000, "failed")
    assert query("target_pg", "SELECT count(*) FROM edge_s3") == 1000

    ignored = stats["schema_is_ignored"]
    assert query("target_pg", "SELECT count(*) FROM other.edge_s3_schema") == 0
    assert query("target_pg", "SELECT count(*) FROM public.edge_s3_schema") == ignored.rows_written > 0
    assert ignored.destination_uri.endswith("/target/edge_s3_schema")

    error = stats["http_error"]
    assert (error.status, error.files_written, error.bytes_written) == ("failed", 0, 0)
    assert error.bytes_read is error.rows_read is None

    plain = stats["bytes_only"]
    assert plain.bytes_read == plain.bytes_written > 0
    assert plain.rows_read is plain.rows_written is None
    assert "token" not in plain.source_uri
