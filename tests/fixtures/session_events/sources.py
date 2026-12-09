"""How the session_events job reads each source, and the input rows written for it.

The job's integration and end-to-end tests write these sources to a local folder, and the dev
run (scripts/dev_run.py) writes them the same way and uploads them for a run in Glue.
"""

from kpi_lakehouse.utils.schema import schema_definitions
from tests.fixtures.session_events import inputs
from tests.helpers import SourceFixture

SOURCES = {
    "session_events": SourceFixture(
        argument="SESSION_EVENTS_INPUT_PATH",
        rows=inputs.SESSION_EVENTS_ROWS,
        schema=schema_definitions.session_events_raw_schema,
        file_format="parquet",
        partition_key="event_date",
    ),
}
