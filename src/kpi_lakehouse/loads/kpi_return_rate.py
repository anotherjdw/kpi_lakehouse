"""Glue entry point of the kpi_return_rate load: the job's output into its Postgres table.

It loads the date folders written since its last run. This file holds the values of
contracts/kpi_return_rate_data_contract.yaml; runtime/load.py does the run.
"""

from kpi_lakehouse.runtime.load import Load, run
from kpi_lakehouse.utils.schema import schema_definitions

LOAD = Load(
    contract="kpi_return_rate",
    table="kpi_return_rate",
    schema=schema_definitions.kpi_return_rate_schema,
    partition_column="month",
)

if __name__ == "__main__":
    run(LOAD)
