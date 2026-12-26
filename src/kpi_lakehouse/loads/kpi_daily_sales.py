"""Glue entry point of the kpi_daily_sales load: the job's output into its Postgres table.

It loads the date folders written since its last run. This file holds the values of
contracts/kpi_daily_sales_data_contract.yaml; runtime/load.py does the run.
"""

from kpi_lakehouse.runtime.load import Load, run
from kpi_lakehouse.utils.schema import schema_definitions

LOAD = Load(
    contract="kpi_daily_sales",
    table="kpi_daily_sales",
    schema=schema_definitions.kpi_daily_sales_schema,
    partition_column="order_date",
)

if __name__ == "__main__":
    run(LOAD)
