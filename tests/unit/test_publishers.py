import json
from unittest.mock import Mock

import pytest
from airflow.sdk.observability import stats as airflow_stats
from openlineage.client.event_v2 import Dataset
from openlineage.client.serde import Serde

from airflow_ingestion_stats.contract import XCOM_KEY, TransferStats
from airflow_ingestion_stats.publishers.metrics import publish_metrics, publish_progress
from airflow_ingestion_stats.publishers.openlineage import build_lineage
from airflow_ingestion_stats.publishers.xcom import publish_xcom

STATS = TransferStats(
    stream="public orders", rows_read=3, rows_written=0, files_written=1, duration_s=1.5, status="success"
)


def test_xcom_payload_is_json_and_omits_unknown():
    ti = Mock()
    publish_xcom(ti, [STATS])
    call = ti.xcom_push.call_args.kwargs
    assert call["key"] == XCOM_KEY
    assert json.loads(json.dumps(call["value"])) == {
        "schema_version": 1,
        "streams": [
            {
                "stream": "public orders",
                "rows_read": 3,
                "rows_written": 0,
                "files_written": 1,
                "duration_s": 1.5,
                "status": "success",
            }
        ],
    }


@pytest.fixture
def backend():
    backend = Mock()
    airflow_stats.initialize(factory=lambda: backend, export_legacy_names=False)
    yield backend
    airflow_stats.initialize(factory=Mock, export_legacy_names=False)


def test_progress_gauges_are_separate_from_the_final_counters(backend):
    running = TransferStats(stream="orders", rows_read=5, bytes_read=80, duration_s=2.5, status="running")
    publish_progress([running], dag_id="d", task_id="t")
    tags = {"dag_id": "d", "task_id": "t", "stream": "orders", "status": "running"}
    assert {c.args[0]: c.args[1] for c in backend.gauge.call_args_list} == {
        "transfer.progress.rows_read": 5,
        "transfer.progress.bytes_read": 80,
        "transfer.progress.duration_s": 2.5,
    }
    assert [c.kwargs["tags"] for c in backend.gauge.call_args_list] == [tags, tags, tags]
    backend.incr.assert_not_called()
    backend.timing.assert_not_called()


def test_metrics_emit_only_known_values(backend):
    publish_metrics([STATS], dag_id="d", task_id="t")
    tags = {"dag_id": "d", "task_id": "t", "stream": "public_orders", "status": "success"}
    assert {c.args[0]: c.kwargs for c in backend.incr.call_args_list} == {
        "transfer.rows_read": {"count": 3, "tags": tags},
        "transfer.rows_written": {"count": 0, "tags": tags},
        "transfer.files_written": {"count": 1, "tags": tags},
    }
    backend.timing.assert_called_once()
    assert backend.timing.call_args.args[:2] == ("transfer.duration", 1500.0)


def dataset(name):
    return Dataset(namespace="postgres://db:5432", name=name, facets={})


def facets(datasets, key):
    return [
        {k: {n: v for n, v in f.items() if not n.startswith("_")} for k, f in json.loads(d)[key].items()}
        for d in map(Serde.to_json, datasets)
    ]


def test_openlineage_statistics_facets():
    lineage = build_lineage(STATS, [dataset("a")], [dataset("b")])
    assert facets(lineage.inputs, "inputFacets") == [{"inputStatistics": {"rowCount": 3}}]
    assert facets(lineage.outputs, "outputFacets") == [{"outputStatistics": {"rowCount": 0, "fileCount": 1}}]


def test_openlineage_does_not_split_a_count_across_inputs():
    lineage = build_lineage(STATS, [dataset("a"), dataset("b")], [dataset("c")])
    assert facets(lineage.inputs, "inputFacets") == [{}, {}]
    assert facets(lineage.outputs, "outputFacets") == [{"outputStatistics": {"rowCount": 0, "fileCount": 1}}]


def test_openlineage_without_counts_has_no_statistics_facets():
    lineage = build_lineage(TransferStats(status="failed"), [dataset("a")], [dataset("b")])
    assert facets(lineage.inputs, "inputFacets") == [{}]
    assert facets(lineage.outputs, "outputFacets") == [{}]
