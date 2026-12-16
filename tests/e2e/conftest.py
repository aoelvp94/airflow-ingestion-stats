from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg
import pytest

from airflow_ingestion_stats.contract import XCOM_KEY, TransferStats, load_streams

ROOT = Path(__file__).parents[2]
sys.path.insert(0, str(ROOT / "scripts"))


def pytest_collection_modifyitems(items):
    for item in items:
        if Path(__file__).parent in item.path.parents:
            item.add_marker("e2e")


@pytest.fixture(scope="session", autouse=True)
def stack():
    if "AIRFLOW_CONN_SOURCE_PG" not in os.environ:
        pytest.fail("Run the e2e tests with `just e2e`, which starts the services and sets the connections")


def query(conn_id: str, sql: str) -> Any:
    with psycopg.connect(os.environ[f"AIRFLOW_CONN_{conn_id.upper()}"], autocommit=True) as conn:
        cursor = conn.execute(sql)
        return cursor.fetchone()[0] if cursor.description else None


@dataclass
class DagResult:
    returncode: int
    stats: dict[str, TransferStats]
    metrics: list[str]
    events: list[dict[str, Any]]
    log: str

    def event(self, task_id: str, event_type: str) -> dict[str, Any]:
        name = f".{task_id}"
        (event,) = [
            e for e in self.events if e["job"]["name"].endswith(name) and e["eventType"] == event_type
        ]
        return event


def statistics(dataset: dict[str, Any], side: str) -> dict[str, int]:
    facet = dataset.get(f"{side}Facets", {}).get(f"{side}Statistics", {})
    return {k: v for k, v in facet.items() if not k.startswith("_")}


@pytest.fixture
def orders():
    import seed

    seed.create_tables()
    seed.append_orders(2500)
    seed.export_orders()


@pytest.fixture
def run_dag(tmp_path):
    def _run(dag_id: str, dags_folder: Path = ROOT / "dags", env: dict[str, str] | None = None) -> DagResult:
        lineage_file = tmp_path / f"{dag_id}.jsonl"
        lineage_file.unlink(missing_ok=True)
        packets: list[str] = []
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as server:
            server.bind(("127.0.0.1", 0))
            server.settimeout(0.5)
            done = threading.Event()

            def receive():
                while True:
                    try:
                        packets.append(server.recv(65535).decode())
                    except TimeoutError:
                        if done.is_set():
                            return

            listener = threading.Thread(target=receive)
            listener.start()
            env = (
                os.environ
                | {
                    "AIRFLOW__CORE__DAGS_FOLDER": str(dags_folder),
                    "AIRFLOW__METRICS__STATSD_ON": "True",
                    "AIRFLOW__METRICS__STATSD_HOST": "127.0.0.1",
                    "AIRFLOW__METRICS__STATSD_PORT": str(server.getsockname()[1]),
                    "AIRFLOW__METRICS__STATSD_INFLUXDB_ENABLED": "True",
                    "AIRFLOW__OPENLINEAGE__NAMESPACE": "e2e",
                    "AIRFLOW__OPENLINEAGE__TRANSPORT": json.dumps(
                        {"type": "file", "log_file_path": str(lineage_file), "append": True}
                    ),
                }
                | (env or {})
            )
            before = query("airflow_db", "SELECT now()")
            try:
                process = subprocess.run(
                    ["airflow", "dags", "test", dag_id], env=env, capture_output=True, text=True, timeout=300
                )
            finally:
                done.set()
                listener.join()
        log = process.stdout + process.stderr
        (tmp_path / f"{dag_id}.log").write_text(log)
        return DagResult(
            returncode=process.returncode,
            stats=read_stats(dag_id, before),
            metrics=[p for p in packets if "transfer." in p],
            events=[json.loads(line) for line in lineage_file.read_text().splitlines()],
            log=log,
        )

    return _run


def read_stats(dag_id: str, since: Any) -> dict[str, TransferStats]:
    from airflow.models.xcom import get_xcom_model
    from airflow.utils.session import create_session
    from sqlalchemy import select

    xcom = get_xcom_model()
    with create_session() as session:
        rows = session.execute(
            select(xcom.task_id, xcom.map_index, xcom.value).where(
                xcom.dag_id == dag_id, xcom.key == XCOM_KEY, xcom.timestamp >= since
            )
        )
        result = {}
        for task_id, map_index, value in rows:
            key = task_id if map_index < 0 else f"{task_id}[{map_index}]"
            (result[key],) = load_streams(value)
        return result
