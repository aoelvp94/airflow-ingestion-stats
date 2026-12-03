from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from airflow_ingestion_stats.contract import XCOM_KEY, TransferStats, dump_streams


def publish_xcom(ti: Any, streams: Iterable[TransferStats]) -> None:
    ti.xcom_push(key=XCOM_KEY, value=dump_streams(streams))
