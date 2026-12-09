"""How the dim_product job reads each source, and the input rows written for it.

The job's integration and end-to-end tests write these sources to a local folder, and the dev
run (scripts/dev_run.py) writes them the same way and uploads them for a run in Glue.
"""

from kpi_lakehouse.utils.schema import schema_definitions
from tests.fixtures.dim_product import inputs
from tests.helpers import SourceFixture

SOURCES = {
    "products": SourceFixture(
        argument="PRODUCTS_INPUT_PATH",
        rows=inputs.PRODUCTS_ROWS,
        schema=schema_definitions.products_schema,
        file_format="parquet",
        partition_key="snapshot_date",
    ),
    "categories": SourceFixture(
        argument="CATEGORIES_INPUT_PATH",
        rows=inputs.CATEGORIES_ROWS,
        schema=schema_definitions.categories_schema,
        file_format="parquet",
        partition_key=None,
    ),
}
