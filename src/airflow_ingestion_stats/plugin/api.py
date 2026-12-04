from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any

from airflow.api_fastapi.app import get_auth_manager
from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
from airflow.api_fastapi.common.db.common import SessionDep
from airflow.api_fastapi.core_api.security import GetUserDep
from fastapi import Depends, FastAPI, HTTPException, Query, status
from fastapi.responses import FileResponse

from airflow_ingestion_stats.plugin.store import read_entries
from airflow_ingestion_stats.plugin.summary import summarize

app = FastAPI(title="Ingestion stats")


def readable_dag_ids(user: GetUserDep) -> set[str]:
    """Airflow does not authorize plugin apps, so require XCom access and keep to the user's Dags."""
    auth_manager = get_auth_manager()
    if not auth_manager.is_authorized_dag(method="GET", access_entity=DagAccessEntity.XCOM, user=user):
        raise HTTPException(status.HTTP_403_FORBIDDEN, "Forbidden")
    return auth_manager.get_authorized_dag_ids(user=user, method="GET")


@app.get("/", include_in_schema=False)
def page() -> FileResponse:
    return FileResponse(Path(__file__).with_name("index.html"), media_type="text/html")


@app.get("/api/streams")
def streams(
    readable: Annotated[set[str], Depends(readable_dag_ids)],
    session: SessionDep,
    dag_id: str | None = None,
    max_runs: Annotated[int, Query(ge=1, le=200)] = 50,
) -> dict[str, Any]:
    dag_ids = readable if dag_id is None else readable & {dag_id}
    entries, truncated = read_entries(session, dag_ids=dag_ids, max_runs=max_runs)
    result, unreadable = summarize(entries)
    return {"streams": result, "truncated": truncated, "unreadable": unreadable}
