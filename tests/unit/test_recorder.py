import json
import logging
import time
from datetime import datetime
from unittest.mock import Mock

import pytest
from airflow.sdk.exceptions import AirflowSkipException, TaskDeferred
from airflow.sdk.observability import stats as airflow_stats

from airflow_ingestion_stats.recorder import (
    PROGRESS_INTERVAL_ENV,
    StreamRecorder,
    record_transfer,
)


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


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__(level=logging.INFO)
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


@pytest.fixture
def progress_log():
    handler = _Capture()
    logger = logging.getLogger("airflow_ingestion_stats.recorder")
    level = logger.level
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    yield handler.messages
    logger.removeHandler(handler)
    logger.setLevel(level)


def payloads(messages):
    return [
        json.loads(message.removeprefix("transfer progress "))
        for message in messages
        if message.startswith("transfer progress ")
    ]


def wait_for_progress(messages, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        found = payloads(messages)
        if found:
            return found
        time.sleep(0.01)
    pytest.fail(f"no progress line in {messages}")


def test_progress_snapshot_is_running_and_the_final_record_is_unchanged(ti, progress_log):
    recorder = StreamRecorder("orders", cursor_field="id")
    with record_transfer({"ti": ti}, recorder, progress_interval=0.05):
        recorder.add("rows_read", 5)
        recorder.add("rows_written", 2)
        recorder.observe_cursor("9")
        assert recorder.stats is None
        found = wait_for_progress(progress_log)
    assert found[0]["status"] == "running"
    assert found[0]["rows_read"] == 5
    assert found[0]["stream"] == "orders"
    assert "cursor_value" not in found[0]
    assert "ended_at" not in found[0]
    assert found[0]["duration_s"] >= 0
    (stats,) = published(ti)
    assert stats["status"] == "success"
    assert stats["cursor_value"] == "9"
    assert (stats["rows_read"], stats["rows_written"]) == (5, 2)
    assert ti.xcom_push.call_count == 1
    assert recorder.stats.status == "success"
    finished = [
        json.loads(message.removeprefix("transfer stats "))
        for message in progress_log
        if message.startswith("transfer stats ")
    ]
    assert len(finished) == 1
    assert finished[0]["streams"][0]["status"] == "success"
    assert progress_log.index(
        next(m for m in progress_log if m.startswith("transfer progress "))
    ) < progress_log.index(next(m for m in progress_log if m.startswith("transfer stats ")))


def test_progress_publishes_gauges_and_not_extra_counters(ti, progress_log):
    backend = Mock()
    airflow_stats.initialize(factory=lambda: backend, export_legacy_names=False)
    try:
        recorder = StreamRecorder("orders")
        with record_transfer({"ti": ti}, recorder, progress_interval=0.05):
            recorder.add("rows_read", 3)
            wait_for_progress(progress_log)
    finally:
        airflow_stats.initialize(factory=Mock, export_legacy_names=False)
    assert "transfer.progress.rows_read" in [c.args[0] for c in backend.gauge.call_args_list]
    assert {c.args[0] for c in backend.incr.call_args_list} == {"transfer.rows_read"}
    assert published(ti)[0]["status"] == "success"


def test_a_fast_transfer_emits_no_snapshot(ti, progress_log):
    with record_transfer({"ti": ti}, StreamRecorder("orders"), progress_interval=30):
        pass
    assert payloads(progress_log) == []
    assert published(ti)[0]["status"] == "success"


def test_progress_is_off_unless_configured(ti, progress_log, monkeypatch):
    monkeypatch.delenv(PROGRESS_INTERVAL_ENV, raising=False)
    with record_transfer({"ti": ti}, StreamRecorder()):
        pass
    assert payloads(progress_log) == []


def test_zero_interval_disables_progress_even_when_the_env_is_set(ti, progress_log, monkeypatch):
    monkeypatch.setenv(PROGRESS_INTERVAL_ENV, "0.05")
    with record_transfer({"ti": ti}, StreamRecorder(), progress_interval=0):
        time.sleep(0.15)
    assert payloads(progress_log) == []


def test_env_interval_is_used_when_the_argument_is_unset(ti, progress_log, monkeypatch):
    monkeypatch.setenv(PROGRESS_INTERVAL_ENV, "0.05")
    recorder = StreamRecorder("orders")
    with record_transfer({"ti": ti}, recorder):
        recorder.add("bytes_read", 8)
        found = wait_for_progress(progress_log)
    assert found[0]["bytes_read"] == 8
    assert found[0]["status"] == "running"


def test_a_bad_interval_does_not_fail_the_transfer(ti, progress_log, monkeypatch):
    monkeypatch.setenv(PROGRESS_INTERVAL_ENV, "soon")
    with record_transfer({"ti": ti}, StreamRecorder()):
        pass
    assert payloads(progress_log) == []
    assert published(ti)[0]["status"] == "success"


def test_counting_does_not_read_the_clock(ti, monkeypatch):
    reads = 0
    real = time.perf_counter

    def counting():
        nonlocal reads
        reads += 1
        return real()

    monkeypatch.setattr(time, "perf_counter", counting)
    recorder = StreamRecorder()
    with record_transfer({"ti": ti}, recorder, progress_interval=30):
        before = reads
        for _ in range(1000):
            recorder.add("rows_read", 1)
        assert reads == before
    assert published(ti)[0]["rows_read"] == 1000


def test_failure_still_publishes_the_final_record(ti, progress_log):
    recorder = StreamRecorder("orders", cursor_field="id")
    with pytest.raises(RuntimeError, match="boom"):
        with record_transfer({"ti": ti}, recorder, progress_interval=0.05):
            recorder.add("rows_written", 4)
            recorder.observe_cursor(3)
            wait_for_progress(progress_log)
            raise RuntimeError("boom")
    assert all(item["status"] == "running" and "cursor_value" not in item for item in payloads(progress_log))
    (stats,) = published(ti)
    assert (stats["status"], stats["rows_written"]) == ("failed", 4)
    assert "cursor_value" not in stats


def test_a_progress_publish_error_does_not_fail_the_transfer(ti, progress_log):
    backend = Mock()
    backend.gauge.side_effect = RuntimeError("stats down")
    airflow_stats.initialize(factory=lambda: backend, export_legacy_names=False)
    try:
        with record_transfer({"ti": ti}, StreamRecorder("orders"), progress_interval=0.05):
            wait_for_progress(progress_log)
    finally:
        airflow_stats.initialize(factory=Mock, export_legacy_names=False)
    assert published(ti)[0]["status"] == "success"


def test_unknown_wins_over_a_partial_count(ti):
    recorder = StreamRecorder()
    with record_transfer({"ti": ti}, recorder):
        recorder.add("rows_written", 5)
        recorder.mark_unknown("rows_written")
        recorder.add("rows_written", 5)
    assert "rows_written" not in published(ti)[0]
