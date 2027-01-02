"""The loads against a local Postgres through JDBC, reading parquet folders from a local folder.

Each test writes an output's rows as the job's write() does, runs its load from its entry
script with `run()`, as Glue starts it, at a fixed time, then checks the table, the watermark
file and the run record. The rows are the reviewed output rows of each job
(tests/fixtures/<job>/expected.py), so they keep to the output's contract.
"""

import dataclasses
import threading
import time
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pg8000.native
import pytest
from pyspark.sql import Row
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StructField,
    StructType,
    TimestampType,
)

from kpi_lakehouse.loads import kpi_channel_performance, kpi_daily_sales, kpi_return_rate
from kpi_lakehouse.runtime import extract
from kpi_lakehouse.runtime import load as load_module
from kpi_lakehouse.runtime.load import Load, table_comment
from tests.fixtures.kpi_channel_performance import expected as channel_expected
from tests.fixtures.kpi_daily_sales import expected as daily_expected
from tests.fixtures.kpi_return_rate import expected as return_expected
from tests.integration.loads.conftest import (
    DB_NAME,
    LOGIN,
    OTHER_SCHEMA,
    SCHEMA,
    Background,
    Loads,
    admin,
    as_login,
    table_names,
    table_rows,
    wait_for_lock_waits,
)

DAILY = kpi_daily_sales.LOAD
CHANNEL = kpi_channel_performance.LOAD
RETURNS = kpi_return_rate.LOAD

# Each job's reviewed output rows.
OUTPUT_ROWS: dict[str, list[Row]] = {
    DAILY.table: daily_expected.CREATE_CANCELLATION_RATE_COLUMN_ROWS,
    CHANNEL.table: channel_expected.CREATE_RETURN_ON_AD_SPEND_ROWS,
    RETURNS.table: return_expected.CREATE_IS_FINAL_COLUMN_ROWS,
}

# The output is written at 06:00 UTC and the first load runs at 06:30, so it saves 06:28.
WRITTEN = datetime(2026, 12, 4, 6, 0, tzinfo=UTC)
FIRST_RUN = datetime(2026, 12, 4, 6, 30, tzinfo=UTC)
NEXT_WRITTEN = datetime(2026, 12, 11, 6, 0, tzinfo=UTC)
NEXT_RUN = datetime(2026, 12, 11, 6, 30, tzinfo=UTC)


def key(row: dict[str, Any]) -> tuple[str, ...]:
    """Sort rows of any shape: by every value as text."""
    return tuple(str(value) for value in row.values())


def rows_of(rows: list[Row]) -> list[dict[str, Any]]:
    """Fixture rows as dictionaries, sorted like a table's rows."""
    return sorted((row.asDict() for row in rows), key=key)


def loaded(conn: pg8000.native.Connection, table: str) -> list[dict[str, Any]]:
    """A table's rows, sorted."""
    return sorted(table_rows(conn, table), key=key)


def columns(conn: pg8000.native.Connection, table: str) -> dict[str, tuple[str, str]]:
    """Each column of a table with its Postgres type and whether it may be null."""
    return {
        name: (data_type, nullable)
        for name, data_type, nullable in conn.run(
            "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
            "WHERE table_schema = :schema AND table_name = :table ORDER BY ordinal_position",
            schema=SCHEMA,
            table=table,
        )
    }


def primary_key(conn: pg8000.native.Connection, table: str) -> tuple[str, list[str]] | None:
    """A table's primary key: its name and its columns, in key order; None without one."""
    found = conn.run(
        "SELECT con.conname, array_agg(att.attname ORDER BY k.ord) "
        "FROM pg_constraint con "
        "CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord) "
        "JOIN pg_attribute att ON att.attrelid = con.conrelid AND att.attnum = k.attnum "
        "WHERE con.conrelid = to_regclass(:name) AND con.contype = 'p' GROUP BY con.conname",
        name=f"{SCHEMA}.{table}",
    )
    return (found[0][0], list(found[0][1])) if found else None


def comment(conn: pg8000.native.Connection, table: str) -> str | None:
    """A table's comment."""
    value: str | None = conn.run(
        "SELECT obj_description(to_regclass(:name), 'pg_class')", name=f"{SCHEMA}.{table}"
    )[0][0]
    return value


def can_read(conn: pg8000.native.Connection, role: str, table: str) -> tuple[bool, bool]:
    """Whether a role has USAGE on the loads' schema and SELECT on a table."""
    usage, select = conn.run(
        "SELECT has_schema_privilege(:role, :schema, 'USAGE'), "
        "has_table_privilege(:role, :name, 'SELECT')",
        role=role,
        schema=SCHEMA,
        name=f"{SCHEMA}.{table}",
    )[0]
    return bool(usage), bool(select)


def written_daily_rows() -> list[Row]:
    """kpi_daily_sales' output rows."""
    return OUTPUT_ROWS[DAILY.table]


# --- the first run ------------------------------------------------------------------------


@pytest.mark.parametrize("load", [DAILY, CHANNEL, RETURNS], ids=lambda load: load.table)
def test_first_run_builds_the_table_from_every_folder(
    loads: Loads, serving: pg8000.native.Connection, load: Load
) -> None:
    """Without a watermark file the load creates the schema and the table: the output's
    columns in order, NOT NULL where the contract requires a value, the primary key named
    <table>_pkey and the comment carrying the column list's code; the table holds, row for
    row, what the job's write() wrote. The watermark is the run's start less 2 minutes, and
    no staging or new table is left."""
    rows = OUTPUT_ROWS[load.table]
    loads.write_output(load, rows, WRITTEN)

    record = loads.run(load, FIRST_RUN)

    assert record["status"] == "SUCCEEDED"
    assert record["metrics"]["rebuilt"] is True
    assert record["metrics"]["rows_loaded"] == len(rows)
    assert record["metrics"]["dates_loaded"] == sorted(
        {str(row[load.partition_column]) for row in rows}
    )
    assert table_names(serving) == [load.table]
    assert loaded(serving, load.table) == rows_of(rows)
    table_columns = columns(serving, load.table)
    assert list(table_columns) == load.schema.fieldNames()
    for field in load.schema.fields:
        key_column = bool(field.metadata.get("primaryKey"))
        expected_nullable = "YES" if field.nullable and not key_column else "NO"
        assert table_columns[field.name][1] == expected_nullable, field.name
    keys = [field.name for field in load.schema.fields if field.metadata.get("primaryKey")]
    assert primary_key(serving, load.table) == (f"{load.table}_pkey", keys)
    assert comment(serving, load.table) == table_comment(load.schema)
    assert loads.watermark(load) == "2026-12-04T06:28:00.000000Z"


def test_spark_chooses_the_column_types(loads: Loads, serving: pg8000.native.Connection) -> None:
    """Spark's Postgres support writes a decimal as numeric, an int as integer, a date as
    date and a string as text."""
    loads.write_output(RETURNS, OUTPUT_ROWS[RETURNS.table], WRITTEN)
    loads.run(RETURNS, FIRST_RUN)

    types = {name: data_type for name, (data_type, _) in columns(serving, RETURNS.table).items()}
    assert types["month"] == "date"
    assert types["category_id_level_1"] == "text"
    assert types["units_sold"] == "integer"
    assert types["net_refunds_eur"] == "numeric"
    assert types["is_final"] == "boolean"


def test_a_timestamp_column_holds_utc_without_a_time_zone(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A timestamp column becomes `timestamp without time zone`, holding the time in UTC, as
    Glue's Spark writes it; none of the kpi outputs has one, so a test table stands in."""
    schema = StructType(
        [
            StructField("event_date", DateType(), nullable=False, metadata={"primaryKey": True}),
            StructField("happened_at", TimestampType(), nullable=False),
            StructField("count", IntegerType(), nullable=True),
        ]
    )
    load = Load(contract="events", table="events", schema=schema, partition_column="event_date")
    loads.write_output(
        load,
        [Row(event_date=date(2026, 12, 1), happened_at=datetime(2026, 12, 1, 6, 15), count=3)],
        WRITTEN,
    )

    loads.run(load, FIRST_RUN)

    assert columns(serving, "events")["happened_at"][0] == "timestamp without time zone"
    assert table_rows(serving, "events")[0]["happened_at"] == datetime(2026, 12, 1, 6, 15)


def test_a_dataset_without_files_gets_an_empty_table(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """An output no job has written yet still gets its table, empty, with its comment."""
    record = loads.run(DAILY, FIRST_RUN)

    assert record["metrics"]["rows_loaded"] == 0
    assert table_rows(serving, DAILY.table) == []
    assert comment(serving, DAILY.table) == table_comment(DAILY.schema)


# --- later runs ---------------------------------------------------------------------------


def test_a_run_with_nothing_new_changes_nothing(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A run that finds no folder written since the watermark loads nothing, keeps the table
    and saves its own watermark."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN)

    record = loads.run(DAILY, NEXT_RUN)

    assert record["metrics"]["rebuilt"] is False
    assert record["metrics"]["dates_loaded"] == []
    assert record["metrics"]["rows_loaded"] == 0
    assert loaded(serving, DAILY.table) == rows_of(written_daily_rows())
    assert loads.watermark(DAILY) == "2026-12-11T06:28:00.000000Z"
    assert table_names(serving) == [DAILY.table]


def test_a_rewritten_folder_replaces_its_date_and_no_other(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A folder the job wrote again after the watermark replaces its date's rows; every other
    date stays as it was."""
    rows = written_daily_rows()
    loads.write_output(DAILY, rows, WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    first = rows[0]
    changed = Row(**{**first.asDict(), "orders": first["orders"] + 100})
    loads.write_output(DAILY, [changed], NEXT_WRITTEN)

    record = loads.run(DAILY, NEXT_RUN)

    assert record["metrics"]["dates_loaded"] == [str(first["order_date"])]
    assert record["metrics"]["rows_loaded"] == 1
    expected = [changed if row["order_date"] == first["order_date"] else row for row in rows]
    assert loaded(serving, DAILY.table) == rows_of(expected)
    assert table_names(serving) == [DAILY.table]


def test_a_rewritten_folder_with_fewer_rows_loses_the_rows_it_no_longer_holds(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A date is replaced whole, not row by row: a folder rewritten with one of its two
    channels leaves only that channel's row for the date in the table."""
    rows = OUTPUT_ROWS[CHANNEL.table]
    loads.write_output(CHANNEL, rows, WRITTEN)
    loads.run(CHANNEL, FIRST_RUN)
    day = next(
        row["date"] for row in rows if sum(other["date"] == row["date"] for other in rows) >= 2
    )
    kept = next(row for row in rows if row["date"] == day)
    loads.write_output(CHANNEL, [kept], NEXT_WRITTEN)

    record = loads.run(CHANNEL, NEXT_RUN)

    assert record["metrics"]["dates_loaded"] == [str(day)]
    expected = [row for row in rows if row["date"] != day] + [kept]
    assert loaded(serving, CHANNEL.table) == rows_of(expected)


def test_a_failed_write_leaves_the_table_and_the_watermark_alone(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """When the insert fails (here: two rows of one date, which the primary key refuses), the
    table keeps its rows, the watermark stays, and the next run loads the folder again."""
    rows = written_daily_rows()
    loads.write_output(DAILY, rows, WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    first = rows[0]
    duplicate = Row(**{**first.asDict(), "orders": first["orders"] + 1})
    loads.write_output(DAILY, [first, duplicate], NEXT_WRITTEN)

    with pytest.raises(Exception, match="duplicate key"):
        loads.run(DAILY, NEXT_RUN)

    assert loads.records[-1]["status"] == "FAILED"
    assert loads.records[-1]["phase"] == "write"
    assert loaded(serving, DAILY.table) == rows_of(rows)
    assert loads.watermark(DAILY) == "2026-12-04T06:28:00.000000Z"


def test_a_changed_column_list_rebuilds_the_table_from_every_folder(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """When the contract's column list changes (here: orders no longer required), the next
    run rebuilds the table from every folder, with the new constraints and comment."""
    rows = written_daily_rows()
    loads.write_output(DAILY, rows, WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    fields = [
        StructField(field.name, field.dataType, nullable=True, metadata=field.metadata)
        if field.name == "orders"
        else field
        for field in DAILY.schema.fields
    ]
    changed = dataclasses.replace(DAILY, schema=StructType(fields))

    record = loads.run(changed, NEXT_RUN)

    assert record["metrics"]["rebuilt"] is True
    assert record["metrics"]["rows_loaded"] == len(rows)
    assert loaded(serving, DAILY.table) == rows_of(rows)
    assert columns(serving, DAILY.table)["orders"][1] == "YES"
    assert comment(serving, DAILY.table) == table_comment(changed.schema)
    assert comment(serving, DAILY.table) != table_comment(DAILY.schema)
    assert primary_key(serving, DAILY.table) == (f"{DAILY.table}_pkey", ["order_date"])
    assert table_names(serving) == [DAILY.table]


def test_a_missing_watermark_file_rebuilds_the_table(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """Deleting the watermark file forces a rebuild from every folder, as a first run."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    loads.state(DAILY).unlink()

    record = loads.run(DAILY, NEXT_RUN)

    assert record["metrics"]["rebuilt"] is True
    assert record["metrics"]["rows_loaded"] == len(written_daily_rows())
    assert loaded(serving, DAILY.table) == rows_of(written_daily_rows())


def test_a_table_dropped_by_hand_is_rebuilt(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """The database's owner forces a rebuild by dropping the table: the next run builds it
    again from every folder, though the watermark file is still there."""
    rows = written_daily_rows()
    loads.write_output(DAILY, rows, WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    serving.run(f"DROP TABLE {SCHEMA}.{DAILY.table}")

    record = loads.run(DAILY, NEXT_RUN)

    assert record["metrics"]["rebuilt"] is True
    assert loaded(serving, DAILY.table) == rows_of(rows)
    assert primary_key(serving, DAILY.table) == (f"{DAILY.table}_pkey", ["order_date"])


def test_a_null_key_value_fails_the_rebuild_and_switches_nothing(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A key column holding a null can't take the primary key, so the rebuild fails before
    its switch: no table appears, and nothing is saved. The job's write() refuses such a row,
    so it is written here with every column optional, as a file put there by hand could be."""
    rows = OUTPUT_ROWS[CHANNEL.table]
    without_channel = Row(**{**rows[0].asDict(), "mkt_channel": None})
    optional = StructType([StructField(f.name, f.dataType, True) for f in CHANNEL.schema.fields])
    by_hand = dataclasses.replace(CHANNEL, schema=optional)
    loads.write_output(by_hand, [*rows, without_channel], WRITTEN)

    with pytest.raises(Exception, match="null"):
        loads.run(CHANNEL, FIRST_RUN)

    assert loads.records[-1]["phase"] == "write"
    assert CHANNEL.table not in table_names(serving)
    assert loads.watermark(CHANNEL) is None


# --- readers ------------------------------------------------------------------------------


def test_readers_match_the_list_on_every_run(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A listed role gets USAGE on the schema and SELECT on the table; a role no longer
    listed loses both."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN, readers=["reader_a"])
    assert can_read(serving, "reader_a", DAILY.table) == (True, True)
    assert can_read(serving, "reader_b", DAILY.table) == (False, False)

    loads.run(DAILY, NEXT_RUN, readers=["reader_b"])

    assert can_read(serving, "reader_a", DAILY.table) == (False, False)
    assert can_read(serving, "reader_b", DAILY.table) == (True, True)


def test_a_grant_to_every_role_is_taken_away(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A grant to PUBLIC, which an admin may make, gives every role access the readers list
    doesn't, so the next run takes it away from the schema and the table."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN, readers=["reader_a"])
    serving.run(f"GRANT USAGE ON SCHEMA {SCHEMA} TO PUBLIC")
    serving.run(f"GRANT SELECT ON {SCHEMA}.{DAILY.table} TO PUBLIC")
    assert can_read(serving, "reader_b", DAILY.table) == (True, True)

    loads.run(DAILY, NEXT_RUN, readers=["reader_a"])

    assert can_read(serving, "reader_b", DAILY.table) == (False, False)
    assert can_read(serving, "reader_a", DAILY.table) == (True, True)


def test_a_rebuilt_table_keeps_its_readers(loads: Loads, serving: pg8000.native.Connection) -> None:
    """A rebuild's new table is granted to the readers in the switch itself."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN, readers=["reader_a"])
    loads.state(DAILY).unlink()

    loads.run(DAILY, NEXT_RUN, readers=["reader_a"])

    assert can_read(serving, "reader_a", DAILY.table) == (True, True)


def test_an_unknown_reader_fails_before_anything_is_loaded(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A reader role the database doesn't have fails the run in its prepare step, naming the
    role: no table is created and no watermark saved."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)

    with pytest.raises(ValueError, match="These reader roles don't exist in the database: nobody"):
        loads.run(DAILY, FIRST_RUN, readers=["reader_a", "nobody"])

    assert loads.records[-1]["phase"] == "prepare"
    assert table_names(serving) == []
    assert loads.watermark(DAILY) is None


# --- clean-up and drops -------------------------------------------------------------------


def test_a_table_no_contract_loads_is_dropped_and_a_hand_made_one_kept(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A run drops each table of its schema that carries a load's comment and isn't in
    the keep list, with a view built on it, lists both in its run record and prints the
    LOAD_DROPPED line; a table without a load's comment is never touched."""
    for load in (DAILY, RETURNS):
        loads.write_output(load, OUTPUT_ROWS[load.table], WRITTEN)
        loads.run(load, FIRST_RUN, keep=[DAILY.table, RETURNS.table])
    serving.run(f"CREATE TABLE {SCHEMA}.hand_made (id int)")
    serving.run("CREATE SCHEMA reporting")
    serving.run(f"CREATE VIEW reporting.returns_view AS SELECT * FROM {SCHEMA}.kpi_return_rate")

    record = loads.run(DAILY, NEXT_RUN, keep=[DAILY.table])

    assert table_names(serving) == sorted([DAILY.table, "hand_made"])
    assert record["metrics"]["tables_dropped"] == [f"{SCHEMA}.kpi_return_rate"]
    assert record["metrics"]["views_dropped"] == ["reporting.returns_view"]
    assert loads.dropped_lines == ["LOAD_DROPPED load-kpi_daily_sales tables=1 views=1"]


def test_a_run_started_to_rebuild_reads_every_folder_again(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """`--REBUILD true` mends a table changed from outside, which nothing else would notice."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    serving.run(f"DELETE FROM {SCHEMA}.{DAILY.table}")
    assert loads.run(DAILY, NEXT_RUN)["metrics"]["rebuilt"] is False
    assert loaded(serving, DAILY.table) == []

    record = loads.run(DAILY, NEXT_RUN, options=("--REBUILD", "true"))

    assert record["metrics"]["rebuilt"] is True
    assert loaded(serving, DAILY.table) == rows_of(written_daily_rows())


def test_a_table_moved_away_and_back_is_rebuilt(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """The dates loaded elsewhere meanwhile must reach a table left in the first schema."""
    rows = written_daily_rows()
    loads.write_output(DAILY, rows[:1], WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    loads.write_output(DAILY, rows, NEXT_WRITTEN)
    assert loads.run(DAILY, NEXT_RUN, schema=OTHER_SCHEMA)["metrics"]["rebuilt"] is True

    record = loads.run(DAILY, NEXT_RUN)

    assert record["metrics"]["rebuilt"] is True
    assert loaded(serving, DAILY.table) == rows_of(rows)


def test_another_projects_load_is_refused_and_drops_nothing(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """Its keep list holds only its own tables, so its clean-up would drop this project's."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.write_output(RETURNS, OUTPUT_ROWS[RETURNS.table], WRITTEN)
    loads.run(DAILY, FIRST_RUN)

    with pytest.raises(ValueError, match="belongs to the loads of shop test"):
        loads.run(RETURNS, FIRST_RUN, project="web")

    assert table_names(serving) == [DAILY.table]
    assert loads.dropped_lines == []


def test_a_drop_run_drops_the_own_table_with_its_views_and_no_other(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """CI's run before a deployment deletes the load; one that finds nothing left to drop, as
    when the deployment is run again, succeeds too."""
    for load in (DAILY, RETURNS):
        loads.write_output(load, OUTPUT_ROWS[load.table], WRITTEN)
        loads.run(load, FIRST_RUN, keep=[DAILY.table, RETURNS.table])
    serving.run("CREATE SCHEMA reporting")
    serving.run(f"CREATE VIEW reporting.daily AS SELECT * FROM {SCHEMA}.kpi_daily_sales")

    record = loads.drop(DAILY)

    assert record["status"] == "SUCCEEDED"
    assert record["metrics"]["tables_dropped"] == [f"{SCHEMA}.{DAILY.table}"]
    assert record["metrics"]["views_dropped"] == ["reporting.daily"]
    assert table_names(serving) == [RETURNS.table]
    again = loads.drop(DAILY)
    assert again["status"] == "SUCCEEDED"
    assert again["metrics"]["tables_dropped"] == []
    assert loads.dropped_lines == ["LOAD_DROPPED load-kpi_daily_sales tables=1 views=1"]


def test_a_run_between_the_drop_and_the_apply_builds_nothing(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """Its ETL job started it before Terraform moved the load away."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    loads.drop(DAILY, NEXT_RUN)

    late = loads.run(DAILY, NEXT_RUN + timedelta(minutes=5), write_keep=False)

    assert (late["status"], late["metrics"]["skipped_after_drop"]) == ("SUCCEEDED", True)
    assert table_names(serving) == []
    # The moved load isn't held back in its new place.
    moved = loads.run(DAILY, NEXT_RUN + timedelta(minutes=9), write_keep=False, schema=OTHER_SCHEMA)
    assert moved["metrics"]["rebuilt"] is True


@pytest.mark.parametrize(
    ("minutes", "write_keep", "options"),
    [
        pytest.param(9, True, (), id="an apply has written the keep list since"),
        pytest.param(61, False, (), id="the deployment was abandoned"),
        pytest.param(9, False, ("--REBUILD", "true"), id="a rebuild asked for by hand"),
    ],
)
def test_a_dropped_table_is_built_again_once_it_should_be(
    loads: Loads,
    serving: pg8000.native.Connection,
    minutes: int,
    write_keep: bool,
    options: tuple[str, ...],
) -> None:
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    loads.drop(DAILY, NEXT_RUN)

    loads.run(DAILY, NEXT_RUN + timedelta(minutes=minutes), write_keep=write_keep, options=options)

    assert loaded(serving, DAILY.table) == rows_of(written_daily_rows())


def test_a_drop_run_leaves_a_table_no_load_built_and_a_missing_schema_alone(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """Without a load's comment the table is someone else's; without the schema, none is left."""
    assert loads.drop(DAILY)["metrics"]["tables_dropped"] == []
    assert not schema_exists(serving)
    serving.run(f"CREATE SCHEMA {SCHEMA} AUTHORIZATION {LOGIN}")
    serving.run(f"CREATE TABLE {SCHEMA}.{DAILY.table} (note text)")

    assert loads.drop(DAILY)["metrics"]["tables_dropped"] == []
    assert table_names(serving) == [DAILY.table]


def test_a_drop_run_leaves_another_projects_schema_alone(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN)

    record = loads.drop(DAILY, project="web")

    # A load of web can't have built a table there, so a failure would only stop the deployment
    # that gives it a schema of its own.
    assert (record["status"], record["metrics"]["tables_dropped"]) == ("SUCCEEDED", [])
    assert table_names(serving) == [DAILY.table]


def test_a_drop_run_finds_nothing_in_a_database_that_doesnt_exist(loads: Loads) -> None:
    """As after a mistyped name, whose correction moves the load away from it."""
    record = loads.drop(DAILY, database="shpo")

    assert (record["status"], record["metrics"]["tables_dropped"]) == ("SUCCEEDED", [])


def test_a_drop_that_fails_is_accepted_only_where_no_load_ever_finished(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A login nobody has created can't have built a table; once a load has finished, it did."""
    record = loads.drop(DAILY, WRITTEN, login="load_missing")
    assert (record["status"], record["metrics"]["tables_dropped"]) == ("SUCCEEDED", [])

    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    with pytest.raises(Exception, match="load_missing"):
        loads.drop(DAILY, login="load_missing")
    assert loads.records[-1]["status"] == "FAILED"
    assert table_names(serving) == [DAILY.table]

    # Finished somewhere else since, after a move, says nothing about this place.
    loads.run(DAILY, NEXT_RUN, schema=OTHER_SCHEMA)
    assert loads.drop(DAILY, login="load_missing")["status"] == "SUCCEEDED"


def test_a_drop_run_clears_what_a_failed_run_left(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    login = as_login(loads.server)
    login.run(f"CREATE TABLE {SCHEMA}.{DAILY.table}__staging (note text)")
    login.close()

    loads.drop(DAILY)

    assert table_names(serving) == []


def test_views_on_a_rebuilt_table_are_dropped_with_it_and_listed(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A rebuild's switch drops the old table with CASCADE: every view and materialized view
    built on it, at any depth and in any schema, goes too, is listed in the run record, and
    the run prints the LOAD_DROPPED line."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    serving.run("CREATE SCHEMA reporting")
    serving.run(f"CREATE VIEW reporting.daily AS SELECT * FROM {SCHEMA}.kpi_daily_sales")
    serving.run("CREATE VIEW reporting.daily_orders AS SELECT order_date FROM reporting.daily")
    serving.run(
        f"CREATE MATERIALIZED VIEW reporting.daily_totals AS "
        f"SELECT sum(orders) AS orders FROM {SCHEMA}.kpi_daily_sales"
    )
    loads.state(DAILY).unlink()

    record = loads.run(DAILY, NEXT_RUN)

    assert record["metrics"]["views_dropped"] == [
        "reporting.daily",
        "reporting.daily_orders",
        "reporting.daily_totals",
    ]
    assert record["metrics"]["tables_dropped"] == []
    assert serving.run("SELECT count(*) FROM pg_class WHERE relname LIKE 'daily%'")[0][0] == 0
    assert loads.dropped_lines == ["LOAD_DROPPED load-kpi_daily_sales tables=0 views=3"]


def test_a_run_that_drops_nothing_prints_no_dropped_line(loads: Loads) -> None:
    """Only a run that dropped a table or a view prints the line the alarm matches."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    loads.run(DAILY, NEXT_RUN)

    assert loads.dropped_lines == []


def schema_exists(serving: pg8000.native.Connection) -> bool:
    """Whether the loads' schema exists."""
    found = serving.run("SELECT count(*) FROM pg_namespace WHERE nspname = :schema", schema=SCHEMA)
    return bool(found[0][0])


def test_a_keep_list_without_the_load_own_table_changes_nothing(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A keep list that leaves out the load's own table fails the run in its prepare step,
    before anything changes: no schema is created and nothing is dropped."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)

    with pytest.raises(ValueError, match="doesn't hold this load's own table"):
        loads.run(DAILY, FIRST_RUN, keep=["kpi_return_rate"])

    assert loads.records[-1]["status"] == "FAILED"
    assert loads.records[-1]["phase"] == "prepare"
    assert not schema_exists(serving)


def test_a_missing_keep_list_changes_nothing(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """Without the schema's keep list the load can't tell which tables to keep, so the run
    fails in its prepare step, before anything changes."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)

    with pytest.raises(ValueError, match="doesn't exist"):
        loads.run(DAILY, FIRST_RUN, write_keep=False)

    assert loads.records[-1]["phase"] == "prepare"
    assert not schema_exists(serving)


def test_the_clean_up_reads_the_keep_list_an_apply_wrote_during_the_run(
    loads: Loads, serving: pg8000.native.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run that started before an apply added a load to its schema keeps that load's
    table: the clean-up reads the keep list again, the one the apply wrote."""
    for load in (DAILY, RETURNS):
        loads.write_output(load, OUTPUT_ROWS[load.table], WRITTEN)
        loads.run(load, FIRST_RUN, keep=[DAILY.table, RETURNS.table])
    first = written_daily_rows()[0]
    loads.write_output(DAILY, [Row(**{**first.asDict(), "orders": 1})], NEXT_WRITTEN)
    replace_dates = load_module.replace_dates

    def and_an_apply_meanwhile(*args: Any) -> None:
        replace_dates(*args)
        loads.write_keep([DAILY.table, RETURNS.table], FIRST_RUN)

    monkeypatch.setattr(load_module, "replace_dates", and_an_apply_meanwhile)

    record = loads.run(DAILY, NEXT_RUN, keep=[DAILY.table])

    assert record["metrics"]["tables_dropped"] == []
    assert table_names(serving) == sorted([DAILY.table, RETURNS.table])


def test_an_orphan_another_load_dropped_first_is_passed_over(
    loads: Loads, serving: pg8000.native.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When another load's clean-up drops an orphan after this run listed it, this run drops
    nothing, reports nothing and succeeds."""
    for load in (DAILY, RETURNS):
        loads.write_output(load, OUTPUT_ROWS[load.table], WRITTEN)
        loads.run(load, FIRST_RUN, keep=[DAILY.table, RETURNS.table])
    orphan_tables = load_module.orphan_tables

    def and_another_load_drops_them(*args: Any) -> list[str]:
        found = orphan_tables(*args)
        for table in found:
            serving.run(f"DROP TABLE {SCHEMA}.{table}")
        return found

    monkeypatch.setattr(load_module, "orphan_tables", and_another_load_drops_them)

    record = loads.run(DAILY, NEXT_RUN, keep=[DAILY.table])

    assert record["status"] == "SUCCEEDED"
    assert record["metrics"]["tables_dropped"] == []
    assert loads.dropped_lines == []


def test_an_orphan_another_load_drops_while_this_one_waits_is_passed_over(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """When another load's clean-up holds an orphan and drops it while this run waits for it,
    this run passes it over instead of failing on a table that is gone."""
    for load in (DAILY, RETURNS):
        loads.write_output(load, OUTPUT_ROWS[load.table], WRITTEN)
        loads.run(load, FIRST_RUN, keep=[DAILY.table, RETURNS.table])
    other = admin(loads.server, DB_NAME)
    other.run("BEGIN")
    other.run(f"LOCK TABLE {SCHEMA}.{RETURNS.table} IN ACCESS EXCLUSIVE MODE")

    def other_load_drops_it() -> None:
        wait_for_lock_waits(loads.server, f"{SCHEMA}.{RETURNS.table}")
        other.run(f"DROP TABLE {SCHEMA}.{RETURNS.table}")
        other.run("COMMIT")

    background = Background(other_load_drops_it)
    try:
        record = loads.run(DAILY, NEXT_RUN, keep=[DAILY.table])
    finally:
        background.join()
        other.close()

    assert record["status"] == "SUCCEEDED"
    assert record["metrics"]["tables_dropped"] == []
    assert loads.dropped_lines == []
    assert table_names(serving) == [DAILY.table]


def test_drops_already_made_are_reported_when_a_later_one_fails(
    loads: Loads, serving: pg8000.native.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When the clean-up drops one orphan and then fails on the next, the failed run's record
    still lists the first, and the run prints the LOAD_DROPPED line for it."""
    monkeypatch.setattr(load_module, "LOCK_TIMEOUT_SECONDS", 1)
    monkeypatch.setattr(load_module, "LOCK_ATTEMPTS", 1)
    keep = [DAILY.table, CHANNEL.table, RETURNS.table]
    for load in (DAILY, CHANNEL, RETURNS):
        loads.write_output(load, OUTPUT_ROWS[load.table], WRITTEN)
        loads.run(load, FIRST_RUN, keep=keep)
    reader = admin(loads.server, DB_NAME)
    reader.run("BEGIN")
    reader.run(f"SELECT count(*) FROM {SCHEMA}.{RETURNS.table}")
    try:
        with pytest.raises(Exception, match="lock timeout"):
            loads.run(DAILY, NEXT_RUN, keep=[DAILY.table])
    finally:
        reader.run("COMMIT")
        reader.close()

    record = loads.records[-1]
    assert record["status"] == "FAILED"
    assert record["phase"] == "clean_up"
    assert record["metrics"]["tables_dropped"] == [f"{SCHEMA}.{CHANNEL.table}"]
    assert loads.dropped_lines == ["LOAD_DROPPED load-kpi_daily_sales tables=1 views=0"]


def test_a_reader_holding_the_table_through_every_attempt_fails_the_switch(
    loads: Loads, serving: pg8000.native.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """While a query holds the old table, the switch waits for it, tries again, then fails,
    leaving the old table and the watermark as they were; the next run, with the table free,
    rebuilds. The reader lets go after 30 seconds, so a switch that waited without a lock
    timeout would succeed then and fail this test instead of hanging it."""
    monkeypatch.setattr(load_module, "LOCK_TIMEOUT_SECONDS", 1)
    monkeypatch.setattr(load_module, "LOCK_ATTEMPTS", 2)
    monkeypatch.setattr(load_module, "LOCK_PAUSE_SECONDS", 0)
    conflicts: list[bool] = []
    is_lock_conflict = load_module.is_lock_conflict

    def counted(error: BaseException) -> bool:
        conflicts.append(is_lock_conflict(error))
        return conflicts[-1]

    monkeypatch.setattr(load_module, "is_lock_conflict", counted)
    rows = written_daily_rows()
    loads.write_output(DAILY, rows, WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    loads.state(DAILY).unlink()
    reader = admin(loads.server, DB_NAME)
    reader.run("BEGIN")
    reader.run(f"SELECT count(*) FROM {SCHEMA}.kpi_daily_sales")
    done = threading.Event()

    def let_go() -> None:
        done.wait(30)
        reader.run("COMMIT")
        reader.close()

    background = Background(let_go)
    try:
        with pytest.raises(Exception, match="lock timeout"):
            loads.run(DAILY, NEXT_RUN)
    finally:
        done.set()
        background.join()

    assert conflicts == [True]
    assert loads.records[-1]["phase"] == "write"
    assert comment(serving, DAILY.table) == table_comment(DAILY.schema)
    assert loads.watermark(DAILY) is None
    record = loads.run(DAILY, NEXT_RUN + timedelta(hours=1))
    assert record["metrics"]["rebuilt"] is True
    assert loaded(serving, DAILY.table) == rows_of(rows)
    assert table_names(serving) == [DAILY.table]


def test_a_deadlock_with_a_reader_of_a_view_is_tried_again(
    loads: Loads, serving: pg8000.native.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A query on a view that arrives while the switch waits for a reader queues for the
    table holding the view, so once the reader lets go the switch's drop and that query wait
    for each other. Postgres breaks the deadlock by failing the switch; the next attempt,
    after the query, drops the table and the view."""
    monkeypatch.setattr(load_module, "LOCK_PAUSE_SECONDS", 0)
    states: list[str | None] = []
    is_lock_conflict = load_module.is_lock_conflict

    def counted(error: BaseException) -> bool:
        states.append(load_module.sql_state(error))
        return is_lock_conflict(error)

    monkeypatch.setattr(load_module, "is_lock_conflict", counted)
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    serving.run("CREATE SCHEMA reporting")
    serving.run(f"CREATE VIEW reporting.daily AS SELECT * FROM {SCHEMA}.kpi_daily_sales")
    loads.state(DAILY).unlink()
    table = f"{SCHEMA}.kpi_daily_sales"
    reader = admin(loads.server, DB_NAME)
    reader.run("BEGIN")
    reader.run(f"SELECT count(*) FROM {table}")
    viewer = admin(loads.server, DB_NAME)

    def query_the_view() -> None:
        viewer.run("BEGIN")
        viewer.run("SELECT count(*) FROM reporting.daily")
        viewer.run("COMMIT")

    def readers() -> None:
        wait_for_lock_waits(loads.server, table)
        viewing = Background(query_the_view)
        wait_for_lock_waits(loads.server, table, count=2)
        # Longer than Postgres's deadlock_timeout of 1 second, so the deadlock is found by
        # the switch's wait, which starts after this, and Postgres fails the switch.
        time.sleep(1.5)
        reader.run("COMMIT")
        viewing.join()

    background = Background(readers)
    try:
        record = loads.run(DAILY, NEXT_RUN)
    finally:
        background.join()
        reader.close()
        viewer.close()

    assert "40P01" in states
    assert record["status"] == "SUCCEEDED"
    assert record["metrics"]["views_dropped"] == ["reporting.daily"]


def test_decimal_values_keep_their_scale(loads: Loads, serving: pg8000.native.Connection) -> None:
    """A decimal(12,2) value comes back exactly, e.g. 0.00 as Decimal('0.00'), in a
    numeric(12,2) column."""
    loads.write_output(RETURNS, OUTPUT_ROWS[RETURNS.table], WRITTEN)
    loads.run(RETURNS, FIRST_RUN)

    precision, scale = serving.run(
        "SELECT numeric_precision, numeric_scale FROM information_schema.columns "
        "WHERE table_schema = :schema AND table_name = :table AND column_name = :column",
        schema=SCHEMA,
        table=RETURNS.table,
        column="net_refunds_eur",
    )[0]
    assert (precision, scale) == (12, 2)
    refunds = [row["net_refunds_eur"] for row in table_rows(serving, RETURNS.table)]
    assert refunds
    assert all(value.as_tuple().exponent == -2 for value in refunds)


# --- folders written before a change to the contract's columns ---------------------------


def with_new_column(load: Load, field: StructField) -> Load:
    """The load as it is after its contract gained one column, at the end."""
    return dataclasses.replace(load, schema=StructType([*load.schema.fields, field]))


def test_a_rebuild_loads_older_folders_without_a_column_the_contract_added(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """After the contract gains an optional column, the job rewrites only its latest folder;
    the rebuild still loads every folder, with the new column null in the older ones."""
    rows = written_daily_rows()
    loads.write_output(DAILY, rows, WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    changed = with_new_column(DAILY, StructField("returns_eur", DecimalType(12, 2), True))
    latest = max(rows, key=lambda row: row["order_date"])
    rewritten = Row(**latest.asDict(), returns_eur=Decimal("1.25"))
    loads.write_output(changed, [rewritten], NEXT_WRITTEN)

    record = loads.run(changed, NEXT_RUN)

    assert record["status"] == "SUCCEEDED"
    assert record["metrics"]["rebuilt"] is True
    expected = [{**row.asDict(), "returns_eur": None} for row in rows if row is not latest] + [
        rewritten.asDict()
    ]
    assert loaded(serving, DAILY.table) == sorted(expected, key=key)
    assert comment(serving, DAILY.table) == table_comment(changed.schema)


def test_a_new_required_column_the_older_folders_lack_fails_and_changes_nothing(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A required column the older folders were written without can't be loaded: the run
    fails in its read step, naming the column and the folders, and the table, its comment
    and the watermark stay as they were."""
    rows = written_daily_rows()
    loads.write_output(DAILY, rows, WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    changed = with_new_column(DAILY, StructField("units_shipped", IntegerType(), False))
    latest = max(rows, key=lambda row: row["order_date"])
    loads.write_output(changed, [Row(**latest.asDict(), units_shipped=1)], NEXT_WRITTEN)

    with pytest.raises(ValueError, match="without the column units_shipped, which the contract"):
        loads.run(changed, NEXT_RUN)

    assert loads.records[-1]["phase"] == "read"
    assert loaded(serving, DAILY.table) == rows_of(rows)
    assert comment(serving, DAILY.table) == table_comment(DAILY.schema)
    assert loads.watermark(DAILY) == "2026-12-04T06:28:00.000000Z"


# --- readers, the schema and the dataset's folder ----------------------------------------


def test_a_reader_taken_off_the_list_loses_access_even_when_the_run_fails(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """The prepare step takes a de-listed reader's rights away, so a run that fails later
    (here: two rows of one date, which the primary key refuses) still takes them."""
    rows = written_daily_rows()
    loads.write_output(DAILY, rows, WRITTEN)
    loads.run(DAILY, FIRST_RUN, readers=["reader_a", "reader_b"])
    first = rows[0]
    duplicate = Row(**{**first.asDict(), "orders": first["orders"] + 1})
    loads.write_output(DAILY, [first, duplicate], NEXT_WRITTEN)

    with pytest.raises(Exception, match="duplicate key"):
        loads.run(DAILY, NEXT_RUN, readers=["reader_a"])

    assert loads.records[-1]["phase"] == "write"
    assert can_read(serving, "reader_b", DAILY.table) == (False, False)
    assert can_read(serving, "reader_a", DAILY.table) == (True, True)


def test_a_missing_dataset_folder_behind_a_table_fails_and_changes_nothing(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A table that exists was loaded from its folder, so a missing folder means a wrong
    --INPUT_PATH: the run fails in its read step instead of rebuilding the table empty."""
    rows = written_daily_rows()
    loads.write_output(DAILY, rows, WRITTEN)
    loads.run(DAILY, FIRST_RUN)
    loads.state(DAILY).unlink()
    loads.dataset(DAILY).rename(loads.dataset(DAILY).with_name("elsewhere"))

    with pytest.raises(ValueError, match="doesn't exist, but the table serving_test.kpi_daily"):
        loads.run(DAILY, NEXT_RUN)

    assert loads.records[-1]["phase"] == "read"
    assert loaded(serving, DAILY.table) == rows_of(rows)


def test_a_load_waits_for_another_creating_the_schema_and_succeeds(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """Two loads whose first runs reach a missing schema at once: the second waits for the
    schema's lock, held by the first while it creates the schema, then finds it there, instead
    of failing on Postgres's unique index."""
    holding = threading.Event()
    other = as_login(loads.server)

    def another_load_creating_the_schema() -> None:
        other.run("BEGIN")
        other.run(load_module.grants_lock_sql(SCHEMA))
        other.run(f"CREATE SCHEMA {SCHEMA}")
        holding.set()
        watcher = admin(loads.server, DB_NAME)
        try:
            deadline = time.monotonic() + 60
            while not watcher.run("SELECT count(*) FROM pg_locks WHERE NOT granted")[0][0]:
                if time.monotonic() > deadline:
                    raise TimeoutError("the load never waited for the schema")
                time.sleep(0.05)
        finally:
            watcher.close()
        other.run("COMMIT")

    background = Background(another_load_creating_the_schema)
    try:
        assert holding.wait(60)
        loads.write_output(DAILY, written_daily_rows(), WRITTEN)

        record = loads.run(DAILY, FIRST_RUN)
    finally:
        background.join()
        other.close()

    assert record["status"] == "SUCCEEDED"
    assert table_names(serving) == [DAILY.table]


def test_a_schema_another_role_owns_fails_before_anything_changes(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A schema an admin made ahead of the load can't have its rights changed by the load,
    which Postgres reports only as a warning, so the run fails in its prepare step, naming the
    owner and the login."""
    serving.run(f"CREATE SCHEMA {SCHEMA}")
    serving.run(f"GRANT CREATE, USAGE ON SCHEMA {SCHEMA} TO {LOGIN}")
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)

    with pytest.raises(ValueError, match=f"is owned by .*, not by this load's login {LOGIN}"):
        loads.run(DAILY, FIRST_RUN, readers=["reader_a"])

    assert loads.records[-1]["phase"] == "prepare"
    assert table_names(serving) == []


def test_a_keep_list_that_loses_the_load_own_table_during_the_run_drops_nothing(
    loads: Loads, serving: pg8000.native.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The clean-up checks the keep list it reads again: one that no longer holds the load's
    own table is wrong, and would drop every other load's table, so the run fails there and
    drops nothing."""
    for load in (DAILY, RETURNS):
        loads.write_output(load, OUTPUT_ROWS[load.table], WRITTEN)
        loads.run(load, FIRST_RUN, keep=[DAILY.table, RETURNS.table])
    first = written_daily_rows()[0]
    loads.write_output(DAILY, [Row(**{**first.asDict(), "orders": 1})], NEXT_WRITTEN)
    replace_dates = load_module.replace_dates

    def and_a_wrong_list_meanwhile(*args: Any) -> None:
        replace_dates(*args)
        loads.write_keep([RETURNS.table], NEXT_RUN)

    monkeypatch.setattr(load_module, "replace_dates", and_a_wrong_list_meanwhile)
    lines_before = len(loads.dropped_lines)

    with pytest.raises(ValueError, match="doesn't hold this load's own table"):
        loads.run(DAILY, NEXT_RUN, keep=[DAILY.table, RETURNS.table])

    assert loads.records[-1]["phase"] == "clean_up"
    assert {DAILY.table, RETURNS.table} <= set(table_names(serving))
    assert len(loads.dropped_lines) == lines_before


def test_a_reader_taken_off_the_list_loses_access_when_its_replacement_doesnt_exist_yet(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """Renaming a reader role in the list before the database's owner creates the new one
    fails every run on the unknown role, but the old role has lost its rights all the same."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN, readers=["reader_a", "reader_b"])

    with pytest.raises(ValueError, match="don't exist in the database: reader_c"):
        loads.run(DAILY, NEXT_RUN, readers=["reader_a", "reader_c"])

    assert loads.records[-1]["phase"] == "prepare"
    assert can_read(serving, "reader_b", DAILY.table) == (False, False)
    assert can_read(serving, "reader_a", DAILY.table) == (True, True)


def test_a_run_that_loads_dates_grants_a_newly_listed_reader(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A run that loads a rewritten folder grants a reader added to the list inside the
    transaction that replaces the dates."""
    rows = written_daily_rows()
    loads.write_output(DAILY, rows, WRITTEN)
    loads.run(DAILY, FIRST_RUN, readers=["reader_a"])
    loads.write_output(DAILY, [Row(**{**rows[0].asDict(), "orders": 1})], NEXT_WRITTEN)

    record = loads.run(DAILY, NEXT_RUN, readers=["reader_a", "reader_b"])

    assert record["metrics"]["dates_loaded"] != []
    assert record["metrics"]["rebuilt"] is False
    assert can_read(serving, "reader_b", DAILY.table) == (True, True)


def test_a_grant_that_fails_takes_the_dates_it_commits_with_back(
    loads: Loads, serving: pg8000.native.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A normal run grants its readers inside the transaction that replaces the dates, so when
    the grants fail, the table keeps the rows it held."""
    rows = written_daily_rows()
    loads.write_output(DAILY, rows, WRITTEN)
    loads.run(DAILY, FIRST_RUN, readers=["reader_a"])
    loads.write_output(DAILY, [Row(**{**rows[0].asDict(), "orders": 1})], NEXT_WRITTEN)

    def refuse(*arguments: Any) -> None:
        raise RuntimeError("the grants fail")

    monkeypatch.setattr(load_module, "grant_readers", refuse)
    with pytest.raises(RuntimeError, match="the grants fail"):
        loads.run(DAILY, NEXT_RUN, readers=["reader_a", "reader_b"])

    assert loads.records[-1]["phase"] == "write"
    assert loaded(serving, DAILY.table) == rows_of(rows)
    assert loads.watermark(DAILY) == "2026-12-04T06:28:00.000000Z"


def pass_reader_a_rights_on(serving: pg8000.native.Connection, table: str) -> None:
    """Let reader_a pass its rights on, as only an admin can, and pass them on to reader_b."""
    serving.run(f"GRANT USAGE ON SCHEMA {SCHEMA} TO reader_a WITH GRANT OPTION")
    serving.run(f"GRANT SELECT ON {SCHEMA}.{table} TO reader_a WITH GRANT OPTION")
    serving.run("SET ROLE reader_a")
    serving.run(f"GRANT USAGE ON SCHEMA {SCHEMA} TO reader_b")
    serving.run(f"GRANT SELECT ON {SCHEMA}.{table} TO reader_b")
    serving.run("RESET ROLE")


@pytest.mark.parametrize("readers", [["reader_a"], []], ids=["got the right", "gave the right"])
def test_a_right_passed_on_past_the_readers_list_fails_and_names_both_roles(
    loads: Loads, serving: pg8000.native.Connection, readers: list[str]
) -> None:
    """A load can't take away a right another role gave, so a run that finds an unlisted role
    on either side of one fails in its prepare step instead of leaving it unnoticed. After the
    database's owner revokes it as the error says, the next run makes the rights match."""
    rows = written_daily_rows()
    loads.write_output(DAILY, rows, WRITTEN)
    loads.run(DAILY, FIRST_RUN, readers=["reader_a"])
    pass_reader_a_rights_on(serving, DAILY.table)

    with pytest.raises(ValueError, match="isn't a listed reader: reader_a to reader_b"):
        loads.run(DAILY, NEXT_RUN, readers=readers)

    assert loads.records[-1]["phase"] == "prepare"
    assert loaded(serving, DAILY.table) == rows_of(rows)

    serving.run(f"REVOKE ALL ON SCHEMA {SCHEMA} FROM reader_a CASCADE")
    serving.run(f"REVOKE ALL ON {SCHEMA}.{DAILY.table} FROM reader_a CASCADE")
    loads.run(DAILY, NEXT_RUN, readers=readers)

    listed = bool(readers)
    assert can_read(serving, "reader_a", DAILY.table) == (listed, listed)
    assert can_read(serving, "reader_b", DAILY.table) == (False, False)


@pytest.mark.parametrize("readers", [["reader_a"], []], ids=["got the right", "gave the right"])
def test_a_right_to_the_schema_alone_passed_on_is_found_too(
    loads: Loads, serving: pg8000.native.Connection, readers: list[str]
) -> None:
    """USAGE on the schema passed on, with the table's SELECT left alone, fails the run in the
    same way, not with Postgres's own error on the REVOKE."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN, readers=["reader_a"])
    serving.run(f"GRANT USAGE ON SCHEMA {SCHEMA} TO reader_a WITH GRANT OPTION")
    serving.run("SET ROLE reader_a")
    serving.run(f"GRANT USAGE ON SCHEMA {SCHEMA} TO reader_b")
    serving.run("RESET ROLE")

    with pytest.raises(ValueError, match="isn't a listed reader: reader_a to reader_b"):
        loads.run(DAILY, NEXT_RUN, readers=readers)


def test_an_unlisted_reader_loses_access_beside_one_that_passed_its_right_on(
    loads: Loads, serving: pg8000.native.Connection
) -> None:
    """A role that passed its right on stops the run, but not before the other roles no longer
    listed have lost theirs."""
    loads.write_output(DAILY, written_daily_rows(), WRITTEN)
    loads.run(DAILY, FIRST_RUN, readers=["reader_a", "reader_b"])
    serving.run(f"GRANT SELECT ON {SCHEMA}.{DAILY.table} TO reader_a WITH GRANT OPTION")
    serving.run("SET ROLE reader_a")
    serving.run(f"GRANT SELECT ON {SCHEMA}.{DAILY.table} TO {LOGIN}")
    serving.run("RESET ROLE")

    with pytest.raises(ValueError, match="isn't a listed reader: reader_a to load_test"):
        loads.run(DAILY, NEXT_RUN, readers=[])

    assert can_read(serving, "reader_b", DAILY.table) == (False, False)


def test_a_login_that_cannot_be_signed_fails_in_the_connect_step(
    loads: Loads, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The run record names the connect step, not a later one, when signing the token fails."""

    def refuse(host: str, port: int, user: str) -> str:
        raise RuntimeError("cannot sign")

    monkeypatch.setattr(extract, "login_token", refuse)
    with pytest.raises(RuntimeError, match="cannot sign"):
        loads.run(DAILY, FIRST_RUN)

    assert loads.records[-1]["phase"] == "connect"
