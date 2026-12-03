from __future__ import annotations

from typing import Any

from airflow.providers.common.sql.operators.generic_transfer import GenericTransfer

from airflow_ingestion_stats.operators.base import TransferStatsMixin
from airflow_ingestion_stats.recorder import StreamRecorder
from airflow_ingestion_stats.sql import count_reads, count_writes, database_uri, sql_datasets


class GenericTransferWithStats(TransferStatsMixin, GenericTransfer):
    """``GenericTransfer`` that reports rows read, rows committed and an optional cursor."""

    def default_stream(self) -> str:
        return self.destination_table

    def instrument(self, recorder: StreamRecorder) -> None:
        recorder.source_uri = database_uri(self.source_hook, self.source_conn_id)
        recorder.destination_uri = database_uri(
            self.destination_hook, self.destination_conn_id, self.destination_table
        )
        count_reads(self.source_hook, recorder)
        count_writes(self.destination_hook, recorder, requery=self.requery_counts)

    def lineage_datasets(self) -> tuple[list[Any], list[Any]]:
        return (
            sql_datasets(self.source_hook, self.source_conn_id, self.sql),
            sql_datasets(
                self.destination_hook, self.destination_conn_id, f"SELECT * FROM {self.destination_table}"
            ),
        )
