from __future__ import annotations

from collections.abc import Callable
from typing import Any

from airflow.providers.amazon.aws.transfers.http_to_s3 import HttpToS3Operator

from airflow_ingestion_stats.operators.base import TransferStatsMixin
from airflow_ingestion_stats.recorder import StreamRecorder
from airflow_ingestion_stats.storage import count_http_to_s3, s3_uri, uri_datasets


class HttpToS3WithStats(TransferStatsMixin, HttpToS3Operator):
    """
    ``HttpToS3Operator`` that reports bytes over the wire and bytes stored.

    :param count_rows: returns the number of rows in the ``requests.Response``. Optional, because it usually
        means parsing a body the operator only copies.
    """

    supports_cursor = False

    def __init__(self, *, count_rows: Callable[[Any], int] | None = None, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.count_rows = count_rows

    def default_stream(self) -> str | None:
        return self.endpoint

    def instrument(self, recorder: StreamRecorder) -> None:
        recorder.destination_uri = s3_uri(self.s3_bucket, self.s3_key, self.aws_conn_id)
        count_http_to_s3(self.http_hook, self.s3_hook, recorder, self.count_rows)

    def lineage_datasets(self) -> tuple[list[Any], list[Any]]:
        source = self.transfer_stats.source_uri if self.transfer_stats else None
        return uri_datasets(source), uri_datasets(s3_uri(self.s3_bucket, self.s3_key, self.aws_conn_id))
