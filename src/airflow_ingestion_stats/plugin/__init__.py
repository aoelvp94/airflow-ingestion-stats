from __future__ import annotations

from typing import Any

from airflow.plugins_manager import AirflowPlugin


class _LazyApp:
    """Import the API only in the process that serves it. Every worker imports this module too."""

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        from airflow_ingestion_stats.plugin.api import app

        await app(scope, receive, send)


class IngestionPlugin(AirflowPlugin):
    name = "ingestion_stats"
    fastapi_apps = [{"name": "ingestion_stats", "app": _LazyApp(), "url_prefix": "/ingestion"}]
    external_views = [
        {
            "name": "Ingestion",
            "href": "/ingestion/",
            "destination": "nav",
            "category": "browse",
            "url_route": "ingestion",
        },
        {
            "name": "Ingestion",
            "href": "/ingestion/?dag_id={DAG_ID}",
            "destination": "dag",
            "url_route": "ingestion-dag",
        },
    ]
