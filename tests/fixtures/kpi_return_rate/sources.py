"""How the kpi_return_rate job reads each source, and the input rows written for it.

The job's integration and end-to-end tests write these sources to a local folder, and the dev
run (scripts/dev_run.py) writes them the same way and uploads them for a run in Glue.
"""

from kpi_lakehouse.utils.schema import schema_definitions
from tests.fixtures.kpi_return_rate import inputs
from tests.helpers import SourceFixture

SOURCES = {
    "fact_order_line": SourceFixture(
        argument="FACT_ORDER_LINE_INPUT_PATH",
        rows=inputs.FACT_ORDER_LINE_ROWS,
        schema=schema_definitions.fact_order_line_schema,
        file_format="parquet",
        partition_key="order_date",
    ),
    "dim_product": SourceFixture(
        argument="DIM_PRODUCT_INPUT_PATH",
        rows=inputs.DIM_PRODUCT_ROWS,
        schema=schema_definitions.dim_product_schema,
        file_format="parquet",
        partition_key="valid_from",
    ),
}
