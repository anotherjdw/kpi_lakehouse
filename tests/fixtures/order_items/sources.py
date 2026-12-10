"""How the order_items job reads each source, and the input rows written for it.

The job's integration and end-to-end tests write these sources to a local folder, and the dev
run (scripts/dev_run.py) writes them the same way and uploads them for a run in Glue.
"""

from kpi_lakehouse.utils.schema import schema_definitions
from tests.fixtures.order_items import inputs
from tests.helpers import SourceFixture

SOURCES = {
    "order_items": SourceFixture(
        argument="ORDER_ITEMS_INPUT_PATH",
        rows=inputs.ORDER_ITEMS_ROWS,
        schema=schema_definitions.order_items_raw_schema,
        file_format="jsonl",
        partition_key="order_date",
    ),
    "orders": SourceFixture(
        argument="ORDERS_INPUT_PATH",
        rows=inputs.ORDERS_ROWS,
        schema=schema_definitions.orders_schema,
        file_format="parquet",
        partition_key="order_date",
    ),
}
