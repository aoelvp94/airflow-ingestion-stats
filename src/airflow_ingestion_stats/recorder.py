from __future__ import annotations

import contextvars
import json
import logging
import os
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager, nullcontext
from datetime import UTC, date, datetime
from typing import Any, Literal

from airflow.sdk.exceptions import AirflowSkipException, TaskDeferred

from airflow_ingestion_stats.contract import COUNT_FIELDS, TransferStats, dump_streams
from airflow_ingestion_stats.publishers.metrics import publish_metrics, publish_progress
from airflow_ingestion_stats.publishers.xcom import publish_xcom

log = logging.getLogger(__name__)

# Read when an operator or ``record_transfer`` does not pass ``progress_interval``.
# Unset means progress is off. 30 seconds is the interval to use when turning it on:
# long enough that a snapshot is rare next to the transfer, short enough to be useful.
PROGRESS_INTERVAL_ENV = "AIRFLOW_INGESTION_STATS_PROGRESS_INTERVAL"
RECOMMENDED_PROGRESS_INTERVAL_S = 30.0

Status = Literal["running", "success", "failed"]


class StreamRecorder:
    """Accumulates what one stream measured. A count stays unknown until something measures it."""

    def __init__(self, stream: str | None = None, *, cursor_field: str | None = None) -> None:
        self.stream = stream
        self.cursor_field = cursor_field
        self.source_uri: str | None = None
        self.destination_uri: str | None = None
        self.requeried_fields: set[str] = set()
        self.stats: TransferStats | None = None
        self._counts: dict[str, int] = {}
        self._unknown: set[str] = set()
        self._cursor: Any = None
        self._on_finish: list[Callable[[], None]] = []
        self._on_snapshot: list[Callable[[], None]] = []
        # Set only while a progress reporter is running, so ``add`` stays lock-free otherwise.
        self._lock: threading.Lock | None = None

    def add(self, field: str, amount: int) -> None:
        if field not in COUNT_FIELDS:
            raise ValueError(f"{field!r} is not a count field")
        with self._hold():
            self._counts[field] = self._counts.get(field, 0) + amount

    def mark_unknown(self, field: str) -> None:
        """Drop a count for good, because part of it could not be measured."""
        with self._hold():
            self._unknown.add(field)

    def is_unknown(self, field: str) -> bool:
        with self._hold():
            return field in self._unknown or field not in self._counts

    def set_requeried(self, field: str, value: int) -> None:
        with self._hold():
            self._counts[field] = value
            self._unknown.discard(field)
            self.requeried_fields.add(field)

    def on_finish(self, callback: Callable[[], None]) -> None:
        """Run ``callback`` just before the stats are built, to add a count kept elsewhere."""
        self._on_finish.append(callback)

    def on_snapshot(self, callback: Callable[[], None]) -> None:
        """Run ``callback`` just before a progress snapshot, to flush a count kept elsewhere."""
        self._on_snapshot.append(callback)

    def observe_cursor(self, value: Any) -> None:
        if value is not None and (self._cursor is None or value > self._cursor):
            self._cursor = value

    def snapshot(self, *, started_at: datetime, duration_s: float) -> TransferStats:
        """A partial record of this stream so far. Does not become the finished stats."""
        for callback in tuple(self._on_snapshot):
            callback()
        return self._build(status="running", started_at=started_at, duration_s=duration_s, ended_at=None)

    def finish(self, *, status: str, started_at: datetime, duration_s: float) -> TransferStats:
        for callback in self._on_finish:
            callback()
        self.stats = self._build(
            status=status,  # type: ignore[arg-type]
            started_at=started_at,
            duration_s=duration_s,
            ended_at=datetime.now(UTC),
        )
        return self.stats

    def _build(
        self, *, status: Status, started_at: datetime, duration_s: float, ended_at: datetime | None
    ) -> TransferStats:
        cursor = self._cursor if status == "success" else None
        if isinstance(cursor, date):
            cursor = cursor.isoformat()
        with self._hold():
            counts = {key: value for key, value in self._counts.items() if key not in self._unknown}
            requeried = tuple(sorted(self.requeried_fields))
        return TransferStats(
            stream=self.stream,
            source_uri=self.source_uri,
            destination_uri=self.destination_uri,
            **counts,
            started_at=started_at.isoformat(),
            ended_at=None if ended_at is None else ended_at.isoformat(),
            duration_s=duration_s,
            cursor_field=self.cursor_field,
            cursor_value=None if cursor is None else str(cursor),
            status=status,
            requeried_fields=requeried,
        )

    def _hold(self) -> Any:
        return self._lock if self._lock is not None else nullcontext()


class ProgressReporter:
    """Log a snapshot of each recorder on a fixed interval, from a thread.

    Counting stays a dict update. The clock is not read on every row, and a snapshot
    is still taken while a hook call is blocked inside a read or an insert.
    """

    def __init__(
        self,
        context: Mapping[str, Any],
        recorders: tuple[StreamRecorder, ...],
        interval_s: float,
        started_at: datetime,
        started: float,
    ) -> None:
        self._context = context
        self._recorders = recorders
        self._interval_s = interval_s
        self._started_at = started_at
        self._started = started
        self._stop = threading.Event()
        ctx = contextvars.copy_context()
        self._thread = threading.Thread(
            target=ctx.run, args=(self._run,), name="transfer-progress", daemon=True
        )

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)
        if self._thread.is_alive():
            log.warning("Transfer progress reporter did not stop within 5s")

    def _run(self) -> None:
        while not self._stop.wait(self._interval_s):
            try:
                self.emit()
            except Exception:
                log.exception("Could not publish transfer progress")

    def emit(self) -> None:
        elapsed = time.perf_counter() - self._started
        streams: list[TransferStats] = []
        for recorder in self._recorders:
            try:
                streams.append(recorder.snapshot(started_at=self._started_at, duration_s=elapsed))
            except Exception:
                log.exception("Could not build transfer progress for stream %s", recorder.stream)
        for stats in streams:
            log.info("transfer progress %s", json.dumps(stats.to_dict()))
        ti = self._context.get("ti")
        if ti is None or not streams:
            return
        try:
            publish_progress(streams, dag_id=ti.dag_id, task_id=ti.task_id)
        except Exception:
            log.exception("Could not publish transfer progress")


def resolve_progress_interval(progress_interval: float | None) -> float | None:
    """Return seconds between snapshots, or None when progress is off.

    ``None`` means the argument was not set, so ``PROGRESS_INTERVAL_ENV`` is used.
    Zero or a negative number turns progress off even when that variable is set.
    """
    if progress_interval is None:
        raw = os.environ.get(PROGRESS_INTERVAL_ENV, "").strip()
        if not raw:
            return None
        try:
            progress_interval = float(raw)
        except ValueError:
            log.warning("Ignoring %s=%r; expected a number of seconds", PROGRESS_INTERVAL_ENV, raw)
            return None
    else:
        try:
            progress_interval = float(progress_interval)
        except (TypeError, ValueError):
            log.warning("Ignoring progress_interval=%r; expected a number of seconds", progress_interval)
            return None
    if progress_interval <= 0:
        return None
    return progress_interval


@contextmanager
def record_transfer(
    context: Mapping[str, Any],
    *recorders: StreamRecorder,
    progress_interval: float | None = None,
) -> Iterator[None]:
    """Time the block, then publish one ``TransferStats`` per recorder, also when the block fails.

    When a progress interval is set, snapshots of the same record are logged while the block
    runs. The final XCom and metrics are the finished record, as when progress is off.
    """
    started_at, started = datetime.now(UTC), time.perf_counter()
    reporter = _start_progress(context, recorders, progress_interval, started_at, started)
    status: str | None = "success"
    try:
        yield
    except TaskDeferred:
        log.warning("Transfer stats are not supported for deferrable transfers; publishing nothing")
        status = None
        raise
    except AirflowSkipException:
        status = None
        raise
    except BaseException:
        status = "failed"
        raise
    finally:
        duration_s = time.perf_counter() - started
        if reporter is not None:
            reporter.stop()
        if status:
            _publish(context, recorders, status, started_at, duration_s)


def _start_progress(
    context: Mapping[str, Any],
    recorders: tuple[StreamRecorder, ...],
    progress_interval: float | None,
    started_at: datetime,
    started: float,
) -> ProgressReporter | None:
    interval_s = resolve_progress_interval(progress_interval)
    if interval_s is None or not recorders:
        return None
    lock = threading.Lock()
    for recorder in recorders:
        recorder._lock = lock
    reporter = ProgressReporter(context, recorders, interval_s, started_at, started)
    reporter.start()
    return reporter


def _publish(
    context: Mapping[str, Any],
    recorders: tuple[StreamRecorder, ...],
    status: str,
    started_at: datetime,
    duration_s: float,
) -> None:
    ti = context["ti"]
    try:
        streams = [r.finish(status=status, started_at=started_at, duration_s=duration_s) for r in recorders]
    except Exception:
        log.exception("Could not build transfer stats")
        return
    log.info("transfer stats %s", json.dumps(dump_streams(streams)))
    for publish in (
        lambda: publish_xcom(ti, streams),
        lambda: publish_metrics(streams, dag_id=ti.dag_id, task_id=ti.task_id),
    ):
        try:
            publish()
        except Exception:
            log.exception("Could not publish transfer stats")
