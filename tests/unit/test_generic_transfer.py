from contextlib import contextmanager
from datetime import datetime
from unittest.mock import Mock

import pytest
from airflow.providers.common.sql.operators.generic_transfer import GenericTransfer
from airflow.sdk import DAG

from airflow_ingestion_stats.contract import XCOM_KEY
from airflow_ingestion_stats.operators.generic_transfer import GenericTransferWithStats

ARGS = {
    "sql": "SELECT 1",
    "source_conn_id": "a",
    "destination_conn_id": "b",
    "destination_table": "t",
}


def test_works_inside_a_dag_and_as_a_mapped_task():
    with DAG("d", start_date=datetime(2026, 1, 1), schedule=None, default_args={"stream": "from_default"}):
        task = GenericTransferWithStats(task_id="plain", cursor_field="id", **ARGS)
        GenericTransferWithStats.partial(
            task_id="mapped", **{k: v for k, v in ARGS.items() if k != "sql"}
        ).expand(sql=["SELECT 1", "SELECT 2"])
    assert task.stream == "from_default"
    assert task.cursor_field == "id"
    assert task.destination_table == "t"


@pytest.fixture
def stock_execute(monkeypatch):
    execute = Mock(return_value="result")
    monkeypatch.setattr(GenericTransfer, "execute", lambda self, context: execute(context))
    return execute


@pytest.fixture
def run(monkeypatch):
    def _run(**kwargs):
        ti = Mock(dag_id="d", task_id="t")
        task = GenericTransferWithStats(task_id="t", **ARGS, **kwargs)
        monkeypatch.setattr(type(task), "allow_nested_operators", True, raising=False)
        return task, ti, task.execute({"ti": ti})

    return _run


def test_progress_interval_is_forwarded(stock_execute, run, monkeypatch):
    seen = {}

    @contextmanager
    def wrapped(context, *recorders, progress_interval=None):
        seen["progress_interval"] = progress_interval
        yield

    monkeypatch.setattr("airflow_ingestion_stats.operators.base.record_transfer", wrapped)
    task, ti, result = run(progress_interval=30)
    assert result == "result"
    assert seen["progress_interval"] == 30
    assert task.transfer_stats is None
    ti.xcom_push.assert_not_called()


def test_collect_stats_false_runs_the_stock_operator_untouched(stock_execute, run):
    task, ti, result = run(collect_stats=False)
    assert result == "result"
    assert task.transfer_stats is None
    ti.xcom_push.assert_not_called()


def test_failing_instrumentation_does_not_fail_the_transfer(stock_execute, run, monkeypatch):
    monkeypatch.setattr(GenericTransferWithStats, "instrument", Mock(side_effect=RuntimeError("no hook")))
    task, ti, result = run()
    assert result == "result"
    assert task.transfer_stats.status == "success"
    assert task.transfer_stats.rows_read is None
    assert ti.xcom_push.call_args.kwargs["key"] == XCOM_KEY
