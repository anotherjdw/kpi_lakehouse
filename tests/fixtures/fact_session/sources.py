"""How the fact_session job reads each source, and the input rows written for it.

The job's integration and end-to-end tests write these sources to a local folder, and the dev
run (scripts/dev_run.py) writes them the same way and uploads them for a run in Glue.
"""

from kpi_lakehouse.utils.schema import schema_definitions
from tests.fixtures.fact_session import inputs
from tests.helpers import SourceFixture

SOURCES = {
    "sessions": SourceFixture(
        argument="SESSIONS_INPUT_PATH",
        rows=inputs.SESSIONS_ROWS,
        schema=schema_definitions.sessions_schema,
        file_format="parquet",
        partition_key="event_date",
    ),
    "dim_customer": SourceFixture(
        argument="DIM_CUSTOMER_INPUT_PATH",
        rows=inputs.DIM_CUSTOMER_ROWS,
        schema=schema_definitions.dim_customer_schema,
        file_format="parquet",
        partition_key="valid_from",
    ),
}
