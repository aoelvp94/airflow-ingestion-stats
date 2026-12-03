from __future__ import annotations

from collections.abc import Iterable

from airflow.sdk.observability import stats as airflow_stats

from airflow_ingestion_stats.contract import COUNT_FIELDS, TransferStats


def publish_metrics(streams: Iterable[TransferStats], *, dag_id: str, task_id: str) -> None:
    for stream in streams:
        tags = {"dag_id": dag_id, "task_id": task_id}
        if stream.stream:
            tags["stream"] = airflow_stats.normalize_name_for_stats(stream.stream, log_warning=False)
        if stream.status:
            tags["status"] = stream.status
        for name in COUNT_FIELDS:
            value = getattr(stream, name)
            if value is not None:
                airflow_stats.incr(f"transfer.{name}", value, tags=tags)
        if stream.duration_s is not None:
            airflow_stats.timing("transfer.duration", stream.duration_s * 1000, tags=tags)
