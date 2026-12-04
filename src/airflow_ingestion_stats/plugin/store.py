"""The only module that touches Airflow's internal XCom model."""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from airflow.models.xcom import get_xcom_model
from sqlalchemy import and_, func, select
from sqlalchemy.orm import Session

from airflow_ingestion_stats.contract import XCOM_KEY


@dataclass(frozen=True)
class Entry:
    dag_id: str
    task_id: str
    run_id: str
    run_after: datetime
    value: Any


def read_entries(session: Session, *, dag_ids: Collection[str], max_runs: int) -> tuple[list[Entry], bool]:
    """Return every stats entry of the newest ``max_runs`` Dag runs, and whether older runs exist."""
    xcom = get_xcom_model()
    runs = (
        select(xcom.dag_id, xcom.run_id)
        .where(xcom.key == XCOM_KEY, xcom.dag_id.in_(dag_ids))
        .group_by(xcom.dag_id, xcom.run_id)
        .order_by(func.max(xcom.timestamp).desc(), xcom.run_id)
    )
    truncated = len(session.execute(runs.limit(max_runs + 1)).all()) > max_runs
    newest = runs.limit(max_runs).subquery()
    rows = session.execute(
        select(xcom.dag_id, xcom.task_id, xcom.run_id, xcom.run_after, xcom.value)
        .join(newest, and_(xcom.dag_id == newest.c.dag_id, xcom.run_id == newest.c.run_id))
        .where(xcom.key == XCOM_KEY)
    )
    return [Entry(*row) for row in rows], truncated
