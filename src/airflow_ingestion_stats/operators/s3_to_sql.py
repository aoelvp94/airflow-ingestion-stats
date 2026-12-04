from __future__ import annotations

from typing import Any

from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator

from airflow_ingestion_stats.operators.base import TransferStatsMixin
from airflow_ingestion_stats.recorder import StreamRecorder
from airflow_ingestion_stats.sql import count_writes, database_uri, sql_datasets
from airflow_ingestion_stats.storage import count_parsed_file, s3_uri, uri_datasets


class S3ToSqlWithStats(TransferStatsMixin, S3ToSqlOperator):
    """
    ``S3ToSqlOperator`` that reports the downloaded file, the parsed rows and the rows committed.

    The table is reported without the ``schema`` argument, because the provider's INSERT ignores it too.
    """

    supports_cursor = False

    def default_stream(self) -> str:
        return self.table

    def instrument(self, recorder: StreamRecorder) -> None:
        recorder.source_uri = s3_uri(self.s3_bucket, self.s3_key, self.aws_conn_id)
        recorder.destination_uri = database_uri(self.db_hook, self.sql_conn_id, self.table)
        self.parser = count_parsed_file(self.parser, recorder)
        count_writes(self.db_hook, recorder, requery=self.requery_counts)

    def lineage_datasets(self) -> tuple[list[Any], list[Any]]:
        return (
            uri_datasets(s3_uri(self.s3_bucket, self.s3_key, self.aws_conn_id)),
            sql_datasets(self.db_hook, self.sql_conn_id, f"SELECT * FROM {self.table}"),
        )
