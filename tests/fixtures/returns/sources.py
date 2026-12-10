"""How the returns job reads each source, and the input rows written for it.

The job's integration and end-to-end tests write these sources to a local folder, and the dev
run (scripts/dev_run.py) writes them the same way and uploads them for a run in Glue.
"""

from kpi_lakehouse.utils.schema import schema_definitions
from tests.fixtures.returns import inputs
from tests.helpers import SourceFixture

SOURCES = {
    "returns": SourceFixture(
        argument="RETURNS_INPUT_PATH",
        rows=inputs.RETURNS_ROWS,
        schema=schema_definitions.returns_raw_schema,
        file_format="jsonl",
        partition_key="export_date",
    ),
    "order_items": SourceFixture(
        argument="ORDER_ITEMS_INPUT_PATH",
        rows=inputs.ORDER_ITEMS_ROWS,
        schema=schema_definitions.order_items_schema,
        file_format="parquet",
        partition_key="order_date",
    ),
}
