from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow.sdk import BaseOperator

from airflow_ingestion_stats.contract import TransferStats
from airflow_ingestion_stats.publishers.openlineage import build_lineage
from airflow_ingestion_stats.recorder import StreamRecorder, record_transfer

if TYPE_CHECKING:
    from airflow.providers.openlineage.extractors import OperatorLineage


class TransferStatsMixin(BaseOperator):
    """
    Records and publishes stats around an existing operator's ``execute``.

    Put it before the operator in the bases and implement the two methods at the end.

    :param stream: name of the stream in the stats
    :param cursor_field: source column whose highest value is reported as the cursor
    :param collect_stats: set to False to run the operator untouched
    :param requery_counts: allow extra queries for counts the data path cannot give
    :param progress_interval: seconds between progress snapshots while the transfer runs.
        ``None`` follows ``AIRFLOW_INGESTION_STATS_PROGRESS_INTERVAL`` (off when unset).
        ``0`` turns snapshots off. ``30`` is the interval to use when you want them.
    """

    supports_cursor = True

    def __init__(
        self,
        *,
        stream: str | None = None,
        cursor_field: str | None = None,
        collect_stats: bool = True,
        requery_counts: bool = False,
        progress_interval: float | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if cursor_field and not self.supports_cursor:
            raise ValueError(f"{type(self).__name__} cannot read a cursor from its data path")
        self.stream = stream
        self.cursor_field = cursor_field
        self.collect_stats = collect_stats
        self.requery_counts = requery_counts
        self.progress_interval = progress_interval
        self.transfer_stats: TransferStats | None = None

    def execute(self, context: Any) -> Any:
        if not self.collect_stats:
            return super().execute(context)
        recorder = StreamRecorder(self.stream or self.default_stream(), cursor_field=self.cursor_field)
        try:
            with record_transfer(context, recorder, progress_interval=self.progress_interval):
                try:
                    self.instrument(recorder)
                except Exception:
                    self.log.exception("Could not instrument the transfer; its stats will be incomplete")
                return super().execute(context)
        finally:
            self.transfer_stats = recorder.stats

    def get_openlineage_facets_on_complete(self, task_instance: Any) -> OperatorLineage:
        return build_lineage(self.transfer_stats, *self.lineage_datasets())

    def get_openlineage_facets_on_failure(self, task_instance: Any) -> OperatorLineage:
        return self.get_openlineage_facets_on_complete(task_instance)

    def default_stream(self) -> str | None:
        return None

    def instrument(self, recorder: StreamRecorder) -> None:
        """Attach ``recorder`` to the objects this operator moves data with."""
        raise NotImplementedError

    def lineage_datasets(self) -> tuple[list[Any], list[Any]]:
        """Return the OpenLineage input and output datasets."""
        raise NotImplementedError
