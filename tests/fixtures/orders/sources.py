"""How the orders job reads each source, and the input rows written for it.

The job's integration and end-to-end tests write these sources to a local folder, and the dev
run (scripts/dev_run.py) writes them the same way and uploads them for a run in Glue.
"""

from kpi_lakehouse.utils.schema import schema_definitions
from tests.fixtures.orders import inputs
from tests.helpers import SourceFixture

SOURCES = {
    "orders": SourceFixture(
        argument="ORDERS_INPUT_PATH",
        rows=inputs.ORDERS_ROWS,
        schema=schema_definitions.orders_raw_schema,
        file_format="jsonl",
        partition_key="export_date",
    ),
    "fx_rates": SourceFixture(
        argument="FX_RATES_INPUT_PATH",
        rows=inputs.FX_RATES_ROWS,
        schema=schema_definitions.fx_rates_schema,
        file_format="parquet",
        partition_key="rate_date",
    ),
}
