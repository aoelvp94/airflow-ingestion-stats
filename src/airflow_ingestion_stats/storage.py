from __future__ import annotations

import logging
import os
import threading
from collections.abc import Callable, Iterable, Iterator
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from airflow.sdk import BaseHook

from airflow_ingestion_stats.recorder import StreamRecorder

log = logging.getLogger(__name__)


def s3_uri(bucket: str | None, key: str, conn_id: str | None) -> str | None:
    if key.startswith("s3://"):
        return key
    if not bucket and conn_id:
        bucket = BaseHook.get_connection(conn_id).schema
    return f"s3://{bucket}/{key}" if bucket else None


def uri_datasets(uri: str | None) -> list[Any]:
    if not uri:
        return []
    from openlineage.client.event_v2 import Dataset

    parts = urlsplit(uri)
    return [Dataset(namespace=f"{parts.scheme}://{parts.netloc}", name=parts.path.lstrip("/") or "/")]


def count_parsed_file(
    parser: Callable[[str], Iterable[Any]], recorder: StreamRecorder
) -> Callable[[str], Iterator[Any]]:
    """Wrap a file parser so the file's size and the rows it yields are counted.

    The row total is kept beside the recorder and flushed on a progress snapshot and at the
    end. The parse loop itself does not call ``add`` once per row.
    """

    def counted(path: str) -> Iterator[Any]:
        recorder.add("files_read", 1)
        recorder.add("bytes_read", os.path.getsize(path))
        rows_read = 0
        reported = 0
        flush_lock = threading.Lock()

        def flush() -> None:
            nonlocal reported
            with flush_lock:
                current = rows_read
                delta = current - reported
                if delta:
                    recorder.add("rows_read", delta)
                    reported = current

        recorder.on_snapshot(flush)
        recorder.on_finish(flush)

        def rows() -> Iterator[Any]:
            nonlocal rows_read
            for row in parser(path):
                rows_read += 1
                yield row

        return rows()

    return counted


def count_http_to_s3(
    http_hook: Any, s3_hook: Any, recorder: StreamRecorder, count_rows: Callable[[Any], int] | None
) -> None:
    """Count one response read by ``http_hook.run`` and stored by ``s3_hook.load_bytes``."""
    run, load_bytes = http_hook.run, s3_hook.load_bytes
    recorder.add("files_written", 0)
    recorder.add("bytes_written", 0)
    rows: int | None = None

    def counted_run(*args: Any, **kwargs: Any) -> Any:
        nonlocal rows
        response = run(*args, **kwargs)
        try:
            recorder.source_uri = urlunsplit(urlsplit(response.url)._replace(query="", fragment=""))
            response.content  # noqa: B018 - a streamed body is only read here
            recorder.add("bytes_read", response.raw.tell())
            if count_rows:
                rows = count_rows(response)
                recorder.add("rows_read", rows)
        except Exception:
            log.exception("Could not measure the HTTP response")
        return response

    def counted_load(bytes_data: bytes, *args: Any, **kwargs: Any) -> None:
        load_bytes(bytes_data, *args, **kwargs)
        recorder.add("files_written", 1)
        recorder.add("bytes_written", len(bytes_data))
        if rows is not None:
            recorder.add("rows_written", rows)

    http_hook.run, s3_hook.load_bytes = counted_run, counted_load
