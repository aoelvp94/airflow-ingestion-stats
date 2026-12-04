from __future__ import annotations

import pytest

from conftest import query


@pytest.fixture(scope="module")
def client():
    from airflow.api_fastapi.app import create_app
    from fastapi.testclient import TestClient

    with TestClient(create_app(apps="core")) as client:
        yield client


@pytest.fixture
def viewer(client):
    from airflow.api_fastapi.app import get_auth_manager
    from airflow.api_fastapi.auth.managers.simple.user import SimpleAuthManagerUser

    token = get_auth_manager().generate_jwt(SimpleAuthManagerUser(username="viewer", role="viewer"))
    return {"Authorization": f"Bearer {token}"}


def test_the_view_is_registered_in_the_menu_and_on_the_dag_page(client):
    from airflow.plugins_manager import get_plugin_info

    (plugin,) = [p for p in get_plugin_info() if p["name"] == "ingestion_stats"]
    assert {v["destination"] for v in plugin["external_views"]} == {"nav", "dag"}
    assert "<title>Ingestion</title>" in client.get("/ingestion/").text


def test_stats_need_a_signed_in_user(client):
    assert client.get("/ingestion/api/streams").status_code == 401


def test_api_matches_the_targets(orders, run_dag, client, viewer):
    run_dag("http_to_s3")
    run_dag("postgres_to_postgres")

    data = client.get("/ingestion/api/streams", headers=viewer).json()
    newest = {(s["dag_id"], s["task_id"], s["stream"]): s["runs"][0] for s in data["streams"]}
    copied = newest["postgres_to_postgres", "copy_orders", "orders"]
    assert copied["rows_written"] == query("target_pg", "SELECT count(*) FROM orders")
    assert copied["status"] == "success"
    events = newest["http_to_s3", "copy_events", "events"]
    assert (events["parts"], events["rows_written"]) == (3, 2350)

    data = client.get("/ingestion/api/streams?dag_id=http_to_s3&max_runs=1", headers=viewer).json()
    assert [(s["dag_id"], len(s["runs"])) for s in data["streams"]] == [("http_to_s3", 1)]


def test_users_only_see_dags_they_can_read(client, viewer, monkeypatch):
    from airflow.api_fastapi.app import get_auth_manager

    manager = type(get_auth_manager())
    monkeypatch.setattr(manager, "get_authorized_dag_ids", lambda self, **kwargs: {"http_to_s3"})
    data = client.get("/ingestion/api/streams", headers=viewer).json()
    assert {s["dag_id"] for s in data["streams"]} == {"http_to_s3"}
    hidden = client.get("/ingestion/api/streams?dag_id=postgres_to_postgres", headers=viewer).json()
    assert hidden["streams"] == []

    monkeypatch.setattr(manager, "is_authorized_dag", lambda self, **kwargs: False)
    assert client.get("/ingestion/api/streams", headers=viewer).status_code == 403
