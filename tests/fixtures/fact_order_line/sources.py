"""How the fact_order_line job reads each source, and the input rows written for it.

The job's integration and end-to-end tests write these sources to a local folder, and the dev
run (scripts/dev_run.py) writes them the same way and uploads them for a run in Glue.
"""

from kpi_lakehouse.utils.schema import schema_definitions
from tests.fixtures.fact_order_line import inputs
from tests.helpers import SourceFixture

SOURCES = {
    "orders": SourceFixture(
        argument="ORDERS_INPUT_PATH",
        rows=inputs.ORDERS_ROWS,
        schema=schema_definitions.orders_schema,
        file_format="parquet",
        partition_key="order_date",
    ),
    "order_items": SourceFixture(
        argument="ORDER_ITEMS_INPUT_PATH",
        rows=inputs.ORDER_ITEMS_ROWS,
        schema=schema_definitions.order_items_schema,
        file_format="parquet",
        partition_key="order_date",
    ),
    "returns": SourceFixture(
        argument="RETURNS_INPUT_PATH",
        rows=inputs.RETURNS_ROWS,
        schema=schema_definitions.returns_schema,
        file_format="parquet",
        partition_key="update_date",
    ),
    "dim_customer": SourceFixture(
        argument="DIM_CUSTOMER_INPUT_PATH",
        rows=inputs.DIM_CUSTOMER_ROWS,
        schema=schema_definitions.dim_customer_schema,
        file_format="parquet",
        partition_key="valid_from",
    ),
    "dim_product": SourceFixture(
        argument="DIM_PRODUCT_INPUT_PATH",
        rows=inputs.DIM_PRODUCT_ROWS,
        schema=schema_definitions.dim_product_schema,
        file_format="parquet",
        partition_key="valid_from",
    ),
    "sessions": SourceFixture(
        argument="SESSIONS_INPUT_PATH",
        rows=inputs.SESSIONS_ROWS,
        schema=schema_definitions.sessions_schema,
        file_format="parquet",
        partition_key="event_date",
    ),
}
