from datetime import datetime
from unittest.mock import Mock

import pytest
from airflow.sdk.exceptions import AirflowSkipException, TaskDeferred

from airflow_ingestion_stats.recorder import StreamRecorder, record_transfer


@pytest.fixture
def ti():
    return Mock(dag_id="d", task_id="t")


def published(ti):
    return ti.xcom_push.call_args.kwargs["value"]["streams"]


def test_success_publishes_one_entry_per_stream(ti):
    a, b = StreamRecorder("a", cursor_field="ts"), StreamRecorder("b")
    with record_transfer({"ti": ti}, a, b):
        a.add("rows_read", 2)
        a.observe_cursor(datetime(2026, 1, 2))
        a.observe_cursor(datetime(2026, 1, 1))
    first, second = published(ti)
    assert first["rows_read"] == 2
    assert first["cursor_value"] == "2026-01-02T00:00:00"
    assert first["status"] == second["status"] == "success"
    assert first["duration_s"] >= 0
    assert "rows_read" not in second


def test_failure_publishes_counts_without_a_cursor_and_reraises(ti):
    recorder = StreamRecorder("a", cursor_field="id")
    with pytest.raises(RuntimeError, match="boom"):
        with record_transfer({"ti": ti}, recorder):
            recorder.add("rows_written", 1)
            recorder.observe_cursor(7)
            raise RuntimeError("boom")
    (stats,) = published(ti)
    assert (stats["status"], stats["rows_written"]) == ("failed", 1)
    assert "cursor_value" not in stats


@pytest.mark.parametrize("error", [AirflowSkipException(), TaskDeferred(trigger=Mock(), method_name="x")])
def test_skip_and_defer_publish_nothing(ti, error):
    with pytest.raises(type(error)):
        with record_transfer({"ti": ti}, StreamRecorder()):
            raise error
    ti.xcom_push.assert_not_called()


def test_publishing_errors_never_fail_the_transfer(ti):
    ti.xcom_push.side_effect = RuntimeError("backend down")
    with record_transfer({"ti": ti}, StreamRecorder()):
        pass


def test_unknown_wins_over_a_partial_count(ti):
    recorder = StreamRecorder()
    with record_transfer({"ti": ti}, recorder):
        recorder.add("rows_written", 5)
        recorder.mark_unknown("rows_written")
        recorder.add("rows_written", 5)
    assert "rows_written" not in published(ti)[0]
