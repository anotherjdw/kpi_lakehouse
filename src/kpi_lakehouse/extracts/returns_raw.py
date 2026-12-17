"""Glue entry point of the returns_raw extract: the table `returns` of the server `shop`.

It reads the rows changed since the last run. This file holds the values of
contracts/returns_raw_data_contract.yaml; runtime/extract.py does the run.
"""

from kpi_lakehouse.runtime.extract import Table, run
from kpi_lakehouse.utils.schema import schema_definitions

TABLE = Table(
    contract="returns_raw",
    table="returns",
    schema=schema_definitions.returns_raw_schema,
    read_mode="incremental",
    partitioned_column="export_date",
    changed_column="_ingested_at",
    partition_column="updated_at",
    start_after="2026-12-17T00:28:13.318523Z",
)

if __name__ == "__main__":
    run(TABLE)
