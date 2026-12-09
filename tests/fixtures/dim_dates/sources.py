"""How the dim_dates job reads each source, and the input rows written for it.

The job's integration and end-to-end tests write these sources to a local folder, and the dev
run (scripts/dev_run.py) writes them the same way and uploads them for a run in Glue.
"""

from kpi_lakehouse.utils.schema import schema_definitions
from tests.fixtures.dim_dates import inputs
from tests.helpers import SourceFixture

SOURCES = {
    "dates": SourceFixture(
        argument="DATES_INPUT_PATH",
        rows=inputs.DATES_ROWS,
        schema=schema_definitions.dates_schema,
        file_format="jsonl",
        partition_key=None,
    ),
}
