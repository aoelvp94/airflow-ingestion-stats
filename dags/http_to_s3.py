from __future__ import annotations

from datetime import datetime

from airflow.providers.http.hooks.http import HttpHook
from airflow.sdk import DAG, task

from airflow_ingestion_stats.operators.http_to_s3 import HttpToS3WithStats

PAGE_SIZE = 1000


def count_events(response):
    return len(response.json()["data"])


@task
def list_pages():
    first = HttpHook("GET", http_conn_id="demo_api").run("events", {"page": 1, "page_size": PAGE_SIZE}).json()
    return [{"page": page, "page_size": PAGE_SIZE} for page in range(1, first["total_pages"] + 1)]


with DAG("http_to_s3", start_date=datetime(2026, 1, 1), schedule=None, tags=["ingestion"]):
    HttpToS3WithStats.partial(
        task_id="copy_events",
        stream="events",
        count_rows=count_events,
        http_conn_id="demo_api",
        endpoint="events",
        aws_conn_id="local_s3",
        s3_bucket="ingestion",
        s3_key="events/{{ run_id }}/{{ ti.map_index }}.json",
    ).expand(data=list_pages())
