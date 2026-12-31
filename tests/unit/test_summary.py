from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from airflow_ingestion_stats.contract import TransferStats, dump_streams
from airflow_ingestion_stats.plugin.summary import merge, summarize

JAN_2 = datetime(2026, 1, 2, tzinfo=UTC)


@dataclass
class Entry:
    value: Any
    run_id: str = "r1"
    run_after: datetime = datetime(2026, 1, 1, tzinfo=UTC)
    dag_id: str = "d"
    task_id: str = "t"


def entry(*streams, **kwargs):
    return Entry(dump_streams(streams), **kwargs)


def test_groups_by_stream_with_the_newest_run_first():
    streams, unreadable = summarize(
        [
            entry(TransferStats(stream="b", rows_read=1), TransferStats(stream="a", rows_read=2)),
            entry(
                TransferStats(stream="a", rows_read=3),
                run_id="r2",
                run_after=datetime(2026, 1, 2, tzinfo=UTC),
            ),
        ]
    )
    assert unreadable == 0
    assert [(s["stream"], [(r["run_id"], r["rows_read"]) for r in s["runs"]]) for s in streams] == [
        ("a", [("r2", 3), ("r1", 2)]),
        ("b", [("r1", 1)]),
    ]


def test_mapped_parts_are_summed_and_timed_end_to_end():
    merged = merge(
        [
            TransferStats(
                rows_read=1,
                bytes_read=5,
                duration_s=10.0,
                status="success",
                started_at="2026-01-01T00:00:00+00:00",
                ended_at="2026-01-01T00:00:10+00:00",
            ),
            TransferStats(
                rows_read=2,
                duration_s=10.0,
                status="failed",
                started_at="2026-01-01T00:00:05+00:00",
                ended_at="2026-01-01T00:00:15+00:00",
            ),
        ]
    )
    assert (merged["parts"], merged["rows_read"], merged["bytes_read"]) == (2, 3, None)
    assert (merged["duration_s"], merged["status"]) == (15.0, "failed")


def test_a_running_part_keeps_that_status():
    merged = merge([TransferStats(rows_read=4, status="running", duration_s=3.0)])
    assert (merged["status"], merged["rows_read"], merged["duration_s"]) == ("running", 4, 3.0)


def test_entries_it_cannot_read_are_counted_not_fatal():
    streams, unreadable = summarize([Entry("s3://xcom/ref"), Entry({"schema_version": 99}), entry()])
    assert (streams, unreadable) == ([], 2)
