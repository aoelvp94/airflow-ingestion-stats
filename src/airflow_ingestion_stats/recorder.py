from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, date, datetime
from typing import Any

from airflow.sdk.exceptions import AirflowSkipException, TaskDeferred

from airflow_ingestion_stats.contract import COUNT_FIELDS, TransferStats
from airflow_ingestion_stats.publishers.metrics import publish_metrics
from airflow_ingestion_stats.publishers.xcom import publish_xcom

log = logging.getLogger(__name__)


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

    def add(self, field: str, amount: int) -> None:
        if field not in COUNT_FIELDS:
            raise ValueError(f"{field!r} is not a count field")
        self._counts[field] = self._counts.get(field, 0) + amount

    def mark_unknown(self, field: str) -> None:
        """Drop a count for good, because part of it could not be measured."""
        self._unknown.add(field)

    def is_unknown(self, field: str) -> bool:
        return field in self._unknown or field not in self._counts

    def set_requeried(self, field: str, value: int) -> None:
        self._counts[field] = value
        self._unknown.discard(field)
        self.requeried_fields.add(field)

    def on_finish(self, callback: Callable[[], None]) -> None:
        """Run ``callback`` just before the stats are built, to add a count kept elsewhere."""
        self._on_finish.append(callback)

    def observe_cursor(self, value: Any) -> None:
        if value is not None and (self._cursor is None or value > self._cursor):
            self._cursor = value

    def finish(self, *, status: str, started_at: datetime, duration_s: float) -> TransferStats:
        for callback in self._on_finish:
            callback()
        cursor = self._cursor if status == "success" else None
        if isinstance(cursor, date):
            cursor = cursor.isoformat()
        self.stats = TransferStats(
            stream=self.stream,
            source_uri=self.source_uri,
            destination_uri=self.destination_uri,
            **{k: v for k, v in self._counts.items() if k not in self._unknown},
            started_at=started_at.isoformat(),
            ended_at=datetime.now(UTC).isoformat(),
            duration_s=duration_s,
            cursor_field=self.cursor_field,
            cursor_value=None if cursor is None else str(cursor),
            status=status,
            requeried_fields=tuple(sorted(self.requeried_fields)),
        )
        return self.stats


@contextmanager
def record_transfer(context: Mapping[str, Any], *recorders: StreamRecorder) -> Iterator[None]:
    """Time the block, then publish one ``TransferStats`` per recorder, also when the block fails."""
    started_at, started = datetime.now(UTC), time.perf_counter()
    status = "success"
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
        if status:
            _publish(context, recorders, status, started_at, time.perf_counter() - started)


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
    for publish in (
        lambda: publish_xcom(ti, streams),
        lambda: publish_metrics(streams, dag_id=ti.dag_id, task_id=ti.task_id),
    ):
        try:
            publish()
        except Exception:
            log.exception("Could not publish transfer stats")
