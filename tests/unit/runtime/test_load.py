"""The load's steps that need no database: arguments, the column code, folders and SQL texts.

What runs against a database (the schema, the transactions, the grants and the drops) is in
tests/integration/loads/.
"""

import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, DecimalType, IntegerType, StructField, StructType

from kpi_lakehouse.loads import kpi_channel_performance, kpi_daily_sales, kpi_return_rate
from kpi_lakehouse.runtime import load as load_module
from kpi_lakehouse.runtime.load import (
    LOAD_COMMENT,
    Load,
    check_keep,
    column_code,
    constraints_sql,
    dates_to_load,
    dropped_line,
    folder_times,
    grant_readers,
    grantee,
    grants_lock_sql,
    ident,
    is_lock_conflict,
    literal,
    names,
    orphan_tables,
    parse_arguments,
    read_keep,
    replace_dates_sql,
    table_comment,
    with_lock_retries,
)

SCHEMA = StructType(
    [
        StructField("order_date", DateType(), nullable=False, metadata={"primaryKey": True}),
        StructField("orders", IntegerType(), nullable=False, metadata={"minimum": "0"}),
        StructField("gmv_eur", DecimalType(12, 2), nullable=True),
    ]
)
LOAD = Load(contract="daily", table="daily", schema=SCHEMA, partition_column="order_date")


def with_field(index: int, field: StructField) -> StructType:
    """SCHEMA with one field replaced."""
    fields = list(SCHEMA.fields)
    fields[index] = field
    return StructType(fields)


# --- arguments ----------------------------------------------------------------------------


def test_parse_arguments_reads_every_argument_terraform_sets() -> None:
    """Every argument a load's Terraform sets is declared; Glue's own are ignored."""
    args = parse_arguments(
        [
            "--INPUT_PATH", "s3://processed/kpi_daily_sales/",
            "--STATE_PATH", "s3://processed/_load_state/kpi_daily_sales.json",
            "--DB_HOST", "shop-sim.cluster", "--DB_PORT", "5432", "--DB_NAME", "shop",
            "--DB_USER", "load_dev", "--DB_SCHEMA", "serving_dev",
            "--READERS", "serving_dev_readers",
            "--KEEP_TABLES_PATH", "s3://scripts/_load_keep/serving_dev.json",
            "--JOB_NAME", "kpi_lakehouse-dev-load-kpi_daily_sales", "--JOB_RUN_ID", "jr_1",
            "--environment", "dev", "--enable-metrics", "true",
        ]
    )  # fmt: skip
    assert args.DB_PORT == 5432
    assert args.DB_SCHEMA == "serving_dev"
    assert args.KEEP_TABLES_PATH == "s3://scripts/_load_keep/serving_dev.json"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (None, []),
        ("", []),
        ("b,a", ["a", "b"]),
        (" a , ,b,a ", ["a", "b"]),
    ],
)
def test_names_reads_a_list_argument(text: str | None, expected: list[str]) -> None:
    """A list argument gives each name once, sorted; an empty one gives none."""
    assert names(text) == expected


def test_check_keep_refuses_a_list_without_the_load_own_table() -> None:
    """A wrong keep list would drop the other loads' tables, so the run refuses it."""
    with pytest.raises(ValueError, match="keep.json doesn't hold this load's own table, daily"):
        check_keep(LOAD, ["weekly"], "keep.json")
    with pytest.raises(ValueError, match="It holds: nothing"):
        check_keep(LOAD, [], "keep.json")
    check_keep(LOAD, ["daily", "weekly"], "keep.json")


def test_read_keep_reads_the_tables_terraform_wrote(spark: SparkSession, tmp_path: Path) -> None:
    """The keep list is a JSON object holding the tables' names; each is read once, sorted."""
    path = tmp_path / "serving_dev.json"
    path.write_text(json.dumps({"tables": ["weekly", "daily", "weekly"]}), encoding="utf-8")
    assert read_keep(spark, str(path)) == ["daily", "weekly"]


@pytest.mark.parametrize(
    "text", ['["daily"]', '{"tables": "daily"}', '{"tables": [1]}', "{}", "not json"]
)
def test_read_keep_refuses_anything_else(spark: SparkSession, tmp_path: Path, text: str) -> None:
    """A file that isn't {"tables": [names]} fails the run, naming the file."""
    path = tmp_path / "serving_dev.json"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ValueError, match="serving_dev.json isn't"):
        read_keep(spark, str(path))


def test_read_keep_refuses_a_missing_file(spark: SparkSession, tmp_path: Path) -> None:
    """Without the file the load can't tell which tables to keep, so the run fails."""
    with pytest.raises(ValueError, match="missing.json doesn't exist"):
        read_keep(spark, str(tmp_path / "missing.json"))


# --- the column code ----------------------------------------------------------------------


def test_column_code_is_twelve_hex_characters_and_stable() -> None:
    """The same column list always gives the same code, and the comment carries it."""
    code = column_code(SCHEMA)
    assert len(code) == 12
    assert code == column_code(StructType(list(SCHEMA.fields)))
    assert table_comment(SCHEMA) == f"columns {code}"
    assert LOAD_COMMENT.match(table_comment(SCHEMA))


@pytest.mark.parametrize(
    "changed",
    [
        with_field(1, StructField("orders", IntegerType(), nullable=True)),
        with_field(1, StructField("orders", DecimalType(12, 2), nullable=False)),
        with_field(1, StructField("order_count", IntegerType(), nullable=False)),
        with_field(
            1, StructField("orders", IntegerType(), nullable=False, metadata={"primaryKey": True})
        ),
        StructType([SCHEMA.fields[0], SCHEMA.fields[2], SCHEMA.fields[1]]),
        StructType(list(SCHEMA.fields[:2])),
    ],
    ids=["required", "type", "name", "primary_key", "order", "column_removed"],
)
def test_column_code_changes_with_the_column_list(changed: StructType) -> None:
    """A change to a column's name, type, required or key, or to the order, rebuilds."""
    assert column_code(changed) != column_code(SCHEMA)


def test_column_code_ignores_rules_and_descriptions() -> None:
    """A rule or a description in a field's metadata doesn't rebuild the table."""
    changed = with_field(
        1,
        StructField(
            "orders", IntegerType(), nullable=False, metadata={"minimum": "5", "description": "x"}
        ),
    )
    assert column_code(changed) == column_code(SCHEMA)


# --- folders and dates --------------------------------------------------------------------


def test_folder_times_gives_each_folder_its_newest_data_file(
    spark: SparkSession, tmp_path: Path
) -> None:
    """A folder's time is its newest data file's, so a file the job added later still brings
    the folder in; Spark's `_SUCCESS` and hidden files, a folder holding no data file and a
    folder not named after the date column are left out."""

    def file(path: Path, moment: datetime) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x")
        os.utime(path, (moment.timestamp(), moment.timestamp()))

    old = datetime(2026, 12, 4, 6, 0, tzinfo=UTC)
    new = datetime(2026, 12, 11, 6, 0, tzinfo=UTC)
    later = datetime(2026, 12, 12, 6, 0, tzinfo=UTC)
    file(tmp_path / "order_date=2026-11-01" / "part-0.parquet", new)
    file(tmp_path / "order_date=2026-11-01" / "part-1.parquet", old)
    file(tmp_path / "order_date=2026-11-02" / "part-0.parquet", old)
    file(tmp_path / "order_date=2026-11-02" / "_SUCCESS", later)
    file(tmp_path / "order_date=2026-11-02" / ".part-0.parquet.crc", later)
    (tmp_path / "order_date=2026-11-03").mkdir()
    file(tmp_path / "other=2026-11-04" / "part-0.parquet", later)

    assert folder_times(spark, str(tmp_path), "order_date") == {
        "2026-11-01": new,
        "2026-11-02": old,
    }


TIMES = {
    "2026-11-01": datetime(2026, 12, 4, 6, 10, tzinfo=UTC),
    "2026-11-02": datetime(2026, 12, 11, 6, 10, tzinfo=UTC),
    "2026-11-03": datetime(2026, 12, 11, 6, 12, tzinfo=UTC),
}


def test_dates_to_load_takes_every_folder_on_a_rebuild() -> None:
    """A rebuild, or a run without a watermark file, loads every folder."""
    watermark = datetime(2026, 12, 11, 6, 0, tzinfo=UTC)
    assert dates_to_load(TIMES, watermark, rebuild=True) == sorted(TIMES)
    assert dates_to_load(TIMES, None, rebuild=False) == sorted(TIMES)


def test_dates_to_load_takes_the_folders_written_after_the_watermark() -> None:
    """A normal run loads each folder holding a file written after the watermark, not at it."""
    assert dates_to_load(TIMES, datetime(2026, 12, 11, 6, 10, tzinfo=UTC), False) == ["2026-11-03"]
    assert dates_to_load(TIMES, datetime(2026, 12, 12, tzinfo=UTC), False) == []


def test_orphan_tables_picks_only_tables_a_load_built_and_no_contract_loads() -> None:
    """Only a table carrying a load's comment and missing from the keep list is dropped."""
    tables: list[tuple[str | None, ...]] = [
        ("daily", "columns 0123456789ab"),
        ("old_kpi", "columns 0123456789ab"),
        ("old_kpi__staging", None),
        ("handmade", None),
        ("noted", "columns of the shop"),
    ]
    assert orphan_tables(tables, ["daily"]) == ["old_kpi"]
    assert orphan_tables(tables, ["daily", "old_kpi"]) == []


# --- SQL texts ----------------------------------------------------------------------------


def test_quoting() -> None:
    """Names are double-quoted and texts single-quoted, each quote inside doubled."""
    assert ident('we"ird') == '"we""ird"'
    assert literal("it's") == "'it''s'"


def test_constraints_sql_sets_not_null_and_the_key_on_the_new_table() -> None:
    """The new table gets NOT NULL on each required column and a key named for the switch."""
    sql = constraints_sql("serving_dev", "daily", ["order_date", "orders"], ["order_date"])
    assert sql == (
        'ALTER TABLE "serving_dev"."daily__new" '
        'ALTER COLUMN "order_date" SET NOT NULL, ALTER COLUMN "orders" SET NOT NULL, '
        'ADD CONSTRAINT "daily__new_pk" PRIMARY KEY ("order_date")'
    )
    assert constraints_sql("serving_dev", "daily", [], []) == ""


def test_the_new_key_name_fits_postgres_for_the_longest_table_name() -> None:
    """A 54-character table's key name, <table>__new_pk, fits Postgres's 63 characters."""
    table = "t" * 54
    assert len(f"{table}__new_pk") <= 63
    assert len(f"{table}__staging") <= 63
    assert len(f"{table}_pkey") <= 63


def test_replace_dates_sql_replaces_the_staging_table_dates() -> None:
    """A normal run deletes the staging table's dates, then inserts its rows by column name."""
    delete, insert = replace_dates_sql("serving_dev", LOAD)
    assert delete == (
        'DELETE FROM "serving_dev"."daily" WHERE "order_date" IN '
        '(SELECT DISTINCT "order_date" FROM "serving_dev"."daily__staging")'
    )
    assert insert == (
        'INSERT INTO "serving_dev"."daily" ("order_date", "orders", "gmv_eur") '
        'SELECT "order_date", "orders", "gmv_eur" FROM "serving_dev"."daily__staging"'
    )


def test_dropped_line_names_the_job_and_counts() -> None:
    """The line the dropped-objects alarm matches: its prefix, the job, the counts."""
    line = dropped_line("kpi_lakehouse-prod-load-kpi_daily_sales", ["s.a"], ["s.v1", "r.v2"])
    assert line == "LOAD_DROPPED kpi_lakehouse-prod-load-kpi_daily_sales tables=1 views=2"


# --- retries ------------------------------------------------------------------------------


class SqlError(Exception):
    """Stands in for py4j's error, which carries the Java exception and its SQLSTATE."""

    def __init__(self, state: str) -> None:
        super().__init__(state)

        class JavaException:
            def getSQLState(self) -> str:  # noqa: N802 -- Java's method name
                return state

        self.java_exception = JavaException()


def test_is_lock_conflict_reads_the_sqlstate() -> None:
    """A lock timeout and a deadlock Postgres broke count as lock conflicts; nothing else."""
    assert is_lock_conflict(SqlError("55P03"))
    assert is_lock_conflict(SqlError("40P01"))
    assert not is_lock_conflict(SqlError("42P01"))
    assert not is_lock_conflict(SqlError("23505"))
    assert not is_lock_conflict(ValueError("no java exception"))


def test_with_lock_retries_tries_again_after_a_pause() -> None:
    """A lock timeout or a deadlock is tried again after the pause, until an attempt gets the
    lock."""
    pauses: list[float] = []
    outcomes: list[Any] = [SqlError("55P03"), SqlError("40P01"), ["v"]]

    def attempt() -> list[str]:
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        result: list[str] = outcome
        return result

    assert with_lock_retries(attempt, attempts=5, pause_seconds=60, sleep=pauses.append) == ["v"]
    assert pauses == [60, 60]


def test_with_lock_retries_gives_up_after_the_last_attempt() -> None:
    """When no attempt gets the lock, the last attempt's error fails the run."""
    pauses: list[float] = []

    def attempt() -> None:
        raise SqlError("55P03")

    with pytest.raises(SqlError):
        with_lock_retries(attempt, attempts=3, pause_seconds=1, sleep=pauses.append)
    assert pauses == [1, 1]


def test_with_lock_retries_raises_any_other_error_at_once() -> None:
    """Only a lock conflict is tried again; any other error fails the run at once."""
    pauses: list[float] = []

    def attempt() -> None:
        raise SqlError("23505")

    with pytest.raises(SqlError):
        with_lock_retries(attempt, attempts=5, pause_seconds=1, sleep=pauses.append)
    assert pauses == []


def test_the_retry_constants_are_the_decided_ones() -> None:
    """60 seconds per attempt, up to 5 attempts, 60 seconds apart; 4 write connections."""
    assert load_module.LOCK_TIMEOUT_SECONDS == 60
    assert load_module.LOCK_ATTEMPTS == 5
    assert load_module.LOCK_PAUSE_SECONDS == 60
    assert load_module.WRITE_CONNECTIONS == 4


# --- grants -------------------------------------------------------------------------------


def test_grantee_writes_public_as_the_keyword() -> None:
    """A grant to every role is revoked from PUBLIC, the keyword; any other role is quoted."""
    assert grantee("PUBLIC") == "PUBLIC"
    assert grantee("reader_a") == '"reader_a"'


def test_grant_readers_takes_the_schema_lock_before_changing_the_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two loads into one schema never change its rights at once: each takes the schema's
    advisory lock before it reads or changes them. PUBLIC is revoked as the keyword."""
    statements: list[str] = []
    holding = {"table": [("old_reader",), ("PUBLIC",)], "schema": [("PUBLIC",)]}

    def query(connection: Any, sql: str) -> list[tuple[str | None, ...]]:
        statements.append("query " + ("schema" if "pg_namespace" in sql else "table"))
        return holding["schema" if "pg_namespace" in sql else "table"]  # type: ignore[return-value]

    monkeypatch.setattr(load_module, "query", query)
    monkeypatch.setattr(load_module, "execute", lambda connection, sql: statements.append(sql))

    grant_readers(None, "serving_dev", "daily", ["reader_a"])

    assert statements == [
        "query table",
        'REVOKE SELECT ON "serving_dev"."daily" FROM PUBLIC',
        'REVOKE SELECT ON "serving_dev"."daily" FROM "old_reader"',
        'GRANT SELECT ON "serving_dev"."daily" TO "reader_a"',
        grants_lock_sql("serving_dev"),
        "query schema",
        'REVOKE USAGE ON SCHEMA "serving_dev" FROM PUBLIC',
        'GRANT USAGE ON SCHEMA "serving_dev" TO "reader_a"',
    ]
    assert grants_lock_sql("serving_dev") == (
        "SELECT pg_advisory_xact_lock(hashtext('load grants on schema serving_dev'))"
    )


# --- the entry scripts --------------------------------------------------------------------


@pytest.mark.parametrize(
    "entry", [kpi_daily_sales, kpi_channel_performance, kpi_return_rate], ids=lambda m: m.__name__
)
def test_each_entry_script_names_a_loadable_table(entry: Any) -> None:
    """Each load's table name fits beside its staging and new tables, and its StructType holds
    its date column, as part of a primary key."""
    load: Load = entry.LOAD
    assert load.table == load.contract
    assert len(load.table) <= 54
    assert load.partition_column in load.schema.fieldNames()
    key = [field for field in load.schema.fields if field.metadata.get("primaryKey")]
    assert key
    assert load.partition_column in [field.name for field in key]
