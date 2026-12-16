import json

import pytest

from airflow_ingestion_stats.contract import TransferStats, dump_streams, load_streams


def test_every_field_is_optional_and_unknown_is_omitted():
    assert TransferStats().to_dict() == {}


def test_zero_is_kept():
    assert TransferStats(rows_read=0).to_dict() == {"rows_read": 0}


def test_round_trip_through_json():
    streams = [
        TransferStats(stream="orders", rows_read=5, rows_written=4, cursor_value="9", status="success"),
        TransferStats(stream="items", requeried_fields=("rows_written",), rows_written=1),
    ]
    assert load_streams(json.loads(json.dumps(dump_streams(streams)))) == streams


def test_newer_unknown_fields_are_ignored():
    assert TransferStats.from_dict({"rows_read": 1, "added_later": 2}) == TransferStats(rows_read=1)


def test_unsupported_schema_version_is_rejected():
    with pytest.raises(ValueError, match="schema_version"):
        load_streams({"schema_version": 2, "streams": []})


@pytest.mark.parametrize("value", [-1, 1.5, True, "3"])
def test_counts_must_be_non_negative_ints(value):
    with pytest.raises(ValueError, match="rows_read"):
        TransferStats(rows_read=value)


def test_running_is_a_partial_snapshot_and_still_round_trips():
    stats = TransferStats(stream="orders", rows_read=5, duration_s=1.25, status="running")
    assert stats.to_dict()["status"] == "running"
    assert "ended_at" not in stats.to_dict()
    assert load_streams(dump_streams([stats])) == [stats]


def test_status_and_requeried_fields_are_validated():
    with pytest.raises(ValueError, match="status"):
        TransferStats(status="paused")
    with pytest.raises(ValueError, match="requeried_fields"):
        TransferStats(requeried_fields=("stream",))


def test_uris_never_carry_credentials():
    stats = TransferStats(
        source_uri="postgres://user:p%40ss@db:5432/app/orders", destination_uri="s3://bucket/key"
    )
    assert stats.source_uri == "postgres://db:5432/app/orders"
    assert stats.destination_uri == "s3://bucket/key"
