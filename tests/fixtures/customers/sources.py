"""How the customers job reads each source, and the input rows written for it.

The job's integration and end-to-end tests write these sources to a local folder, and the dev
run (scripts/dev_run.py) writes them the same way and uploads them for a run in Glue.
"""

from kpi_lakehouse.utils.schema import schema_definitions
from tests.fixtures.customers import inputs
from tests.helpers import SourceFixture

SOURCES = {
    "customers": SourceFixture(
        argument="CUSTOMERS_INPUT_PATH",
        rows=inputs.CUSTOMERS_ROWS,
        schema=schema_definitions.customers_raw_schema,
        file_format="jsonl",
        partition_key="snapshot_date",
    ),
}
