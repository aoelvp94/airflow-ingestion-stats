from datetime import UTC, datetime
from unittest.mock import Mock

import pytest

from airflow_ingestion_stats.operators.http_to_s3 import HttpToS3WithStats
from airflow_ingestion_stats.operators.s3_to_sql import S3ToSqlWithStats
from airflow_ingestion_stats.recorder import StreamRecorder
from airflow_ingestion_stats.storage import count_http_to_s3, count_parsed_file, s3_uri, uri_datasets


def finish(recorder, status="success"):
    return recorder.finish(status=status, started_at=datetime.now(UTC), duration_s=0.0)


def test_parsed_file_flushes_rows_into_a_progress_snapshot(tmp_path):
    path = tmp_path / "data"
    path.write_bytes(b"1\n2\n3\n")
    recorder = StreamRecorder("file")
    started = datetime.now(UTC)
    rows = count_parsed_file(lambda p: open(p).read().split(), recorder)(str(path))
    assert next(rows) == "1"
    snapshot = recorder.snapshot(started_at=started, duration_s=1.5)
    assert recorder.stats is None
    assert snapshot.status == "running"
    assert snapshot.ended_at is None
    assert (snapshot.rows_read, snapshot.files_read, snapshot.bytes_read) == (1, 1, 6)
    assert list(rows) == ["2", "3"]
    assert finish(recorder).rows_read == 3


def test_parsed_file_counts_bytes_and_consumed_rows(tmp_path):
    path = tmp_path / "data"
    path.write_bytes(b"1\n2\n3\n")
    recorder = StreamRecorder()
    rows = count_parsed_file(lambda p: open(p).read().split(), recorder)(str(path))
    assert [next(rows), next(rows)] == ["1", "2"]
    stats = finish(recorder, "failed")
    assert (stats.files_read, stats.bytes_read, stats.rows_read) == (1, 6, 2)


def response(content=b"decoded body", wire=5):
    return Mock(url="http://api:80/items?key=secret#x", content=content, raw=Mock(tell=lambda: wire))


def transfer(recorder, count_rows=None, load=None, reply=None):
    http, s3 = Mock(run=Mock(return_value=reply or response())), Mock(load_bytes=load or Mock())
    count_http_to_s3(http, s3, recorder, count_rows)
    s3.load_bytes(http.run("items").content, "key", "bucket")


def test_http_counts_wire_and_stored_bytes():
    recorder = StreamRecorder()
    transfer(recorder, count_rows=lambda r: 4)
    stats = finish(recorder)
    assert (stats.bytes_read, stats.bytes_written, stats.files_written) == (5, 12, 1)
    assert (stats.rows_read, stats.rows_written) == (4, 4)
    assert stats.source_uri == "http://api:80/items"


def test_failed_upload_reports_nothing_written():
    recorder = StreamRecorder()
    with pytest.raises(OSError):
        transfer(recorder, count_rows=lambda r: 4, load=Mock(side_effect=OSError))
    stats = finish(recorder, "failed")
    assert (stats.rows_read, stats.rows_written) == (4, None)
    assert (stats.bytes_written, stats.files_written) == (0, 0)


def test_broken_count_rows_does_not_fail_the_transfer():
    recorder = StreamRecorder()
    transfer(recorder, count_rows=Mock(side_effect=KeyError("data")))
    stats = finish(recorder)
    assert stats.rows_read is stats.rows_written is None
    assert stats.bytes_written == 12


def test_uris_and_datasets():
    assert s3_uri("b", "k/x", None) == "s3://b/k/x"
    assert s3_uri(None, "s3://b/k", None) == "s3://b/k"
    assert s3_uri(None, "k", None) is None
    (dataset,) = uri_datasets("s3://b/k/x")
    assert (dataset.namespace, dataset.name) == ("s3://b", "k/x")
    assert uri_datasets(None) == []


@pytest.mark.parametrize(
    ("operator", "kwargs"),
    [
        (HttpToS3WithStats, {"s3_key": "k"}),
        (S3ToSqlWithStats, {"s3_key": "k", "s3_bucket": "b", "table": "t", "parser": list}),
    ],
)
def test_cursor_field_is_rejected_where_it_cannot_be_read(operator, kwargs):
    operator(task_id="ok", **kwargs)
    with pytest.raises(ValueError, match="cursor"):
        operator(task_id="bad", cursor_field="id", **kwargs)
