from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from airflow_ingestion_stats.contract import TransferStats

if TYPE_CHECKING:
    from airflow.providers.openlineage.extractors import OperatorLineage


def build_lineage(
    stats: TransferStats | None, inputs: Sequence[Any], outputs: Sequence[Any]
) -> OperatorLineage:
    """Attach statistics facets for a finished transfer, where a count belongs to one dataset.

    Progress snapshots are not sent here. These facets ride the complete or fail event and are
    the final counts; a partial ``rowCount`` would look the same as the finished one.
    """
    from airflow.providers.openlineage.extractors import OperatorLineage
    from openlineage.client.event_v2 import InputDataset, OutputDataset
    from openlineage.client.facet_v2 import (
        input_statistics_input_dataset as input_statistics,
    )
    from openlineage.client.facet_v2 import (
        output_statistics_output_dataset as output_statistics,
    )

    input_facets: dict[str, Any] = {}
    output_facets: dict[str, Any] = {}
    if stats and len(inputs) == 1:
        counts = {"rowCount": stats.rows_read, "size": stats.bytes_read, "fileCount": stats.files_read}
        if any(v is not None for v in counts.values()):
            input_facets["inputStatistics"] = input_statistics.InputStatisticsInputDatasetFacet(**counts)
    if stats and len(outputs) == 1:
        counts = {
            "rowCount": stats.rows_written,
            "size": stats.bytes_written,
            "fileCount": stats.files_written,
        }
        if any(v is not None for v in counts.values()):
            output_facets["outputStatistics"] = output_statistics.OutputStatisticsOutputDatasetFacet(**counts)

    return OperatorLineage(
        inputs=[
            InputDataset(namespace=d.namespace, name=d.name, facets=d.facets, inputFacets=input_facets)
            for d in inputs
        ],
        outputs=[
            OutputDataset(namespace=d.namespace, name=d.name, facets=d.facets, outputFacets=output_facets)
            for d in outputs
        ],
    )
