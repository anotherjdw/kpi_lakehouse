"""Glue entry point of the kpi_channel_performance load: the job's output into its Postgres table.

It loads the date folders written since its last run. This file holds the values of
contracts/kpi_channel_performance_data_contract.yaml; runtime/load.py does the run.
"""

from kpi_lakehouse.runtime.load import Load, run
from kpi_lakehouse.utils.schema import schema_definitions

LOAD = Load(
    contract="kpi_channel_performance",
    table="kpi_channel_performance",
    schema=schema_definitions.kpi_channel_performance_schema,
    partition_column="date",
)

if __name__ == "__main__":
    run(LOAD)
