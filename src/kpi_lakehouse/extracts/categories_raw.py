"""Glue entry point of the categories_raw extract: the table `categories` of the server `shop`.

It reads every row, replacing the last read. This file holds the values of
contracts/categories_raw_data_contract.yaml; runtime/extract.py does the run.
"""

from kpi_lakehouse.runtime.extract import Table, run
from kpi_lakehouse.utils.schema import schema_definitions

TABLE = Table(
    contract="categories_raw",
    table="categories",
    schema=schema_definitions.categories_raw_schema,
    read_mode="full",
)

if __name__ == "__main__":
    run(TABLE)
