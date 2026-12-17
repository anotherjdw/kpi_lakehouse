"""Glue entry point of the order_items_raw extract: the table `order_items` of the server `shop`.

It reads the rows changed since the last run. This file holds the values of
contracts/order_items_raw_data_contract.yaml; runtime/extract.py does the run.
"""

from kpi_lakehouse.runtime.extract import Table, run
from kpi_lakehouse.utils.schema import schema_definitions

TABLE = Table(
    contract="order_items_raw",
    table="order_items",
    schema=schema_definitions.order_items_raw_schema,
    read_mode="incremental",
    partitioned_column="order_date",
    changed_column="_ingested_at",
    partition_column="order_date",
    start_after="2026-12-17T00:28:13.318523Z",
)

if __name__ == "__main__":
    run(TABLE)
