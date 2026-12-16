"""Glue entry point of the customers_raw extract: the table `customers` of the server `shop`.

It reads every row, as the day's snapshot. This file holds the values of
contracts/customers_raw_data_contract.yaml; runtime/extract.py does the run.
"""

from kpi_lakehouse.runtime.extract import Table, run
from kpi_lakehouse.utils.schema import schema_definitions

TABLE = Table(
    contract="customers_raw",
    table="customers",
    schema=schema_definitions.customers_raw_schema,
    read_mode="snapshot",
    partitioned_column="snapshot_date",
)

if __name__ == "__main__":
    run(TABLE)
