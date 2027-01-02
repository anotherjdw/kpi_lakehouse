"""The load's steps that need no database: arguments, the column code, folders and SQL texts.

What runs against a database (the schema, the transactions, the grants and the drops) is in
tests/integration/loads/.
"""

import json
import os
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import Row, SparkSession
from pyspark.sql.types import (
    ByteType,
    DataType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    StructField,
    StructType,
)

from kpi_lakehouse.loads import kpi_channel_performance, kpi_daily_sales, kpi_return_rate
from kpi_lakehouse.runtime import load as load_module
from kpi_lakehouse.runtime.load import (
    KEY_SUFFIX,
    LOAD_COMMENT,
    NEW_KEY_SUFFIX,
    NEW_SUFFIX,
    STAGING_SUFFIX,
    Load,
    check_dataset,
    check_keep,
    check_passed_on,
    check_schema_owner,
    column_code,
    constraints_sql,
    converts_exactly,
    dates_to_load,
    dropped_line,
    folder_times,
    grant_readers,
    grantee,
    grants_lock_sql,
    ident,
    is_lock_conflict,
    literal,
    named_dates,
    names,
    orphan_tables,
    parse_arguments,
    read_keep,
    read_rows,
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
            "--PROJECT", "kpi_lakehouse", "--environment", "dev", "--enable-metrics", "true",
        ]
    )  # fmt: skip
    assert args.DB_PORT == 5432
    assert args.DB_SCHEMA == "serving_dev"
    assert args.KEEP_TABLES_PATH == "s3://scripts/_load_keep/serving_dev.json"
    assert (args.PROJECT, args.environment) == ("kpi_lakehouse", "dev")
    # Terraform never sets it: a run is started with it.
    assert args.REBUILD == "false"


TERRAFORM_ARGUMENTS = {
    "--INPUT_PATH": "s3://processed/kpi_daily_sales/",
    "--STATE_PATH": "s3://processed/_load_state/kpi_daily_sales.json",
    "--DB_HOST": "shop-sim.cluster",
    "--DB_PORT": "5432",
    "--DB_NAME": "shop",
    "--DB_USER": "load_dev",
    "--DB_SCHEMA": "serving_dev",
    "--READERS": "none",
    "--KEEP_TABLES_PATH": "s3://scripts/_load_keep/serving_dev.json",
    "--PROJECT": "kpi_lakehouse",
    "--environment": "dev",
}


@pytest.mark.parametrize("left_out", sorted(TERRAFORM_ARGUMENTS))
def test_parse_arguments_refuses_a_run_missing_an_argument_terraform_sets(
    left_out: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """An argument Terraform sets that its job leaves out, or misspells, fails the run before
    it starts and is named, rather than read as None."""
    argv = [
        part
        for name, value in TERRAFORM_ARGUMENTS.items()
        if name != left_out
        for part in (name, value)
    ]
    argv += [left_out.replace("_", "", 1) + "S", "x"]

    with pytest.raises(SystemExit):
        parse_arguments(argv)

    assert left_out in capsys.readouterr().err


def test_parse_arguments_refuses_a_rebuild_that_is_neither_true_nor_false() -> None:
    """A run started by hand with a misspelt value stops rather than run as an ordinary load."""
    argv = [part for pair in TERRAFORM_ARGUMENTS.items() for part in pair]
    with pytest.raises(SystemExit):
        parse_arguments([*argv, "--REBUILD", "yes"])


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("none", []),
        (" none ", []),
        ("b,a", ["a", "b"]),
        (" a , ,b,a ", ["a", "b"]),
    ],
)
def test_names_reads_the_readers_argument(text: str, expected: list[str]) -> None:
    """The readers argument gives each name once, sorted; `none` gives none."""
    assert names(text) == expected


@pytest.mark.parametrize("text", ["", " ", ",", "none,reader_a", "reader_a,none"])
def test_names_refuses_a_readers_argument_that_names_no_role(text: str) -> None:
    """An empty readers argument, or `none` beside a role, is a mistake in what Terraform
    wrote; reading it as no readers would take every reader's access away."""
    with pytest.raises(ValueError, match="must name the reader roles, separated by commas"):
        names(text)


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


def fake_database(
    monkeypatch: pytest.MonkeyPatch, holding: dict[str, list[tuple[str | None, ...]]]
) -> list[str]:
    """Replace the load's SQL calls with ones that record each statement and answer queries:
    whether the table exists, who holds its `SELECT` or the schema's `USAGE`, and who passed
    such a right on; nobody did, unless `holding` says so."""
    statements: list[str] = []

    def query(connection: Any, sql: str) -> list[tuple[str | None, ...]]:
        if "acl.grantor" in sql:
            return holding.get("passed on", [])
        kind = "exists" if "IS NOT NULL" in sql else "schema" if "pg_namespace" in sql else "table"
        statements.append("query " + kind)
        return holding[kind]

    monkeypatch.setattr(load_module, "query", query)
    monkeypatch.setattr(load_module, "execute", lambda connection, sql: statements.append(sql))
    return statements


def test_grant_readers_takes_the_schema_lock_before_changing_the_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two loads into one schema never change its rights at once: each takes the schema's
    advisory lock before it reads or changes them. Unlisted roles lose their rights first;
    PUBLIC is revoked as the keyword."""
    holding: dict[str, list[tuple[str | None, ...]]] = {
        "exists": [("t",)],
        "table": [("old_reader",), ("PUBLIC",)],
        "schema": [("PUBLIC",)],
    }
    statements = fake_database(monkeypatch, holding)

    grant_readers(None, "serving_dev", "daily", ["reader_a"])

    assert statements == [
        "query exists",
        "query table",
        'REVOKE SELECT ON "serving_dev"."daily" FROM PUBLIC',
        'REVOKE SELECT ON "serving_dev"."daily" FROM "old_reader"',
        grants_lock_sql("serving_dev"),
        "query schema",
        'REVOKE USAGE ON SCHEMA "serving_dev" FROM PUBLIC',
        "query table",
        'GRANT SELECT ON "serving_dev"."daily" TO "reader_a"',
        "query schema",
        'GRANT USAGE ON SCHEMA "serving_dev" TO "reader_a"',
    ]
    assert grants_lock_sql("serving_dev") == (
        "SELECT pg_advisory_xact_lock(hashtext('load grants on schema serving_dev'))"
    )


def test_revoke_unlisted_leaves_a_missing_table_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    """Before the first run builds the table, only the schema's rights can be taken away."""
    holding: dict[str, list[tuple[str | None, ...]]] = {
        "exists": [("f",)],
        "table": [],
        "schema": [("old_reader",)],
    }
    statements = fake_database(monkeypatch, holding)

    load_module.revoke_unlisted(None, "serving_dev", "daily", [])

    assert statements == [
        "query exists",
        grants_lock_sql("serving_dev"),
        "query schema",
        'REVOKE USAGE ON SCHEMA "serving_dev" FROM "old_reader"',
    ]


def test_check_passed_on_names_each_right_an_unlisted_role_gave_or_got() -> None:
    """A right one listed reader passed on to another changes nothing the list doesn't allow;
    one passed on from or to any other role is refused, naming both."""
    check_passed_on([("reader_a", "reader_b")], ["reader_a", "reader_b"], "serving_dev")
    for readers in (["reader_a"], ["reader_b"], []):
        with pytest.raises(ValueError, match="isn't a listed reader: reader_a to reader_b"):
            check_passed_on([("reader_a", "reader_b")], readers, "serving_dev")


def test_check_schema_owner_refuses_a_schema_another_role_owns() -> None:
    """Only a schema's owner can change its rights; anyone else gets a warning, not an error,
    so the load refuses a schema it doesn't own, naming both roles."""
    check_schema_owner("serving_dev", "load_dev", "load_dev")
    with pytest.raises(ValueError, match="serving_dev is owned by admin, not by this load's") as e:
        check_schema_owner("serving_dev", "admin", "load_dev")
    # Neither ALTER SCHEMA nor the membership it needs is ever suggested.
    assert "another schema name in destination_servers.yaml" in str(e.value)
    assert "ALTER" not in str(e.value)


# --- the entry scripts --------------------------------------------------------------------


@pytest.mark.parametrize(
    "entry", [kpi_daily_sales, kpi_channel_performance, kpi_return_rate], ids=lambda m: m.__name__
)
def test_each_entry_script_names_a_loadable_table(entry: Any) -> None:
    """Each load's table name fits beside its staging and new tables, doesn't end as a name
    the load gives its own tables and keys, and its StructType holds its date column, as part
    of a primary key."""
    load: Load = entry.LOAD
    assert load.table == load.contract
    assert len(load.table) <= 54
    for ending in (STAGING_SUFFIX, NEW_SUFFIX, KEY_SUFFIX, NEW_KEY_SUFFIX):
        assert not load.table.endswith(ending)
    assert load.partition_column in load.schema.fieldNames()
    key = [field for field in load.schema.fields if field.metadata.get("primaryKey")]
    assert key
    assert load.partition_column in [field.name for field in key]


# --- folders written before a change to the contract's columns ---------------------------


@pytest.mark.parametrize(
    ("old", "new"),
    [
        (IntegerType(), IntegerType()),
        (ByteType(), ShortType()),
        (ShortType(), IntegerType()),
        (IntegerType(), LongType()),
        (ByteType(), LongType()),
        (IntegerType(), DecimalType(10, 0)),
        (IntegerType(), DecimalType(12, 2)),
        (LongType(), DecimalType(19, 0)),
        (DecimalType(12, 2), DecimalType(14, 2)),
        (DecimalType(12, 2), DecimalType(13, 3)),
        (FloatType(), DoubleType()),
    ],
)
def test_converts_exactly_takes_the_widenings_that_keep_every_value(
    old: DataType, new: DataType
) -> None:
    """A wider whole number, a decimal with as many digits on either side of its point, a
    double for a float: every value of the old type is one of the new."""
    assert converts_exactly(old, new)


@pytest.mark.parametrize(
    ("old", "new"),
    [
        (LongType(), IntegerType()),
        (IntegerType(), ShortType()),
        (IntegerType(), DecimalType(9, 0)),
        (IntegerType(), DecimalType(11, 2)),
        (DecimalType(12, 2), DecimalType(12, 3)),
        (DecimalType(12, 2), DecimalType(12, 1)),
        (DoubleType(), FloatType()),
        (LongType(), DoubleType()),
        (IntegerType(), StringType()),
        (StringType(), IntegerType()),
        (DateType(), StringType()),
    ],
)
def test_converts_exactly_refuses_a_change_that_may_alter_a_value(
    old: DataType, new: DataType
) -> None:
    """A narrower type, a decimal losing digits, or a change of kind may change a value."""
    assert not converts_exactly(old, new)


def test_named_dates_names_the_first_few_and_counts_them() -> None:
    """An error names at most five folders, then how many there are."""
    assert named_dates(["2026-01-01"]) == "2026-01-01 (1 folder)"
    days = [f"2026-01-0{day}" for day in range(1, 8)]
    assert named_dates(days) == (
        "2026-01-01, 2026-01-02, 2026-01-03, 2026-01-04, 2026-01-05, ... (7 folders)"
    )


def test_check_dataset_refuses_a_missing_folder_only_when_the_table_exists() -> None:
    """A dataset no job has written yet gets an empty table; a missing folder behind a table
    that exists means a wrong path, which a rebuild would turn into an empty table, or an ETL
    job that hasn't run since the table was created. The error names both."""
    check_dataset("s3://processed/daily/", found=False, table_found=False, table="s.daily")
    check_dataset("s3://processed/daily/", found=True, table_found=True, table="s.daily")
    with pytest.raises(
        ValueError,
        match=r"s3://processed/daily/ doesn't exist, but the table s\.daily does\. Either "
        "--INPUT_PATH is wrong, or an earlier load created the table before the ETL job",
    ):
        check_dataset("s3://processed/daily/", found=False, table_found=True, table="s.daily")


OLD_LAYOUT = StructType(
    [
        StructField("order_date", DateType()),
        StructField("orders", IntegerType()),
        StructField("dropped", StringType()),
    ]
)


def write_folder(spark: SparkSession, root: Path, layout: StructType, rows: list[Row]) -> None:
    """Write rows in a layout, partitioned by order_date, as an ETL job's run wrote them."""
    frame = spark.createDataFrame([row.asDict() for row in rows], layout)
    frame.write.mode("append").partitionBy("order_date").parquet(str(root))


def test_read_rows_turns_older_folders_into_the_contract_columns(
    spark: SparkSession, tmp_path: Path
) -> None:
    """After the contract dropped a column, widened `orders` to bigint and added an optional
    `gmv_eur`, folders written before and after the change load together: the dropped column
    is left out, `orders` converted and `gmv_eur` null in the older folder. Nothing is
    written to the folders."""
    write_folder(
        spark,
        tmp_path,
        OLD_LAYOUT,
        [Row(order_date=date(2026, 11, 1), orders=3, dropped="x")],
    )
    contract = StructType(
        [
            StructField("order_date", DateType(), nullable=False, metadata={"primaryKey": True}),
            StructField("orders", LongType(), nullable=False),
            StructField("gmv_eur", DecimalType(12, 2), nullable=True),
        ]
    )
    write_folder(
        spark,
        tmp_path,
        contract,
        [Row(order_date=date(2026, 11, 2), orders=4, gmv_eur=Decimal("9.50"))],
    )
    load = Load(contract="daily", table="daily", schema=contract, partition_column="order_date")
    before = sorted(path.name for path in tmp_path.rglob("*"))

    rows = read_rows(spark, load, str(tmp_path), ["2026-11-01", "2026-11-02"])

    assert rows.columns == ["order_date", "orders", "gmv_eur"]
    assert [field.dataType for field in rows.schema.fields] == [
        DateType(),
        LongType(),
        DecimalType(12, 2),
    ]
    assert sorted(rows.collect()) == [
        Row(order_date=date(2026, 11, 1), orders=3, gmv_eur=None),
        Row(order_date=date(2026, 11, 2), orders=4, gmv_eur=Decimal("9.50")),
    ]
    assert sorted(path.name for path in tmp_path.rglob("*")) == before


@pytest.mark.parametrize(
    ("field", "message"),
    [
        (
            StructField("units", IntegerType(), nullable=False),
            "were written without the column units, which the contract now makes required",
        ),
        (
            StructField("orders", ShortType(), nullable=False),
            "were written with the column orders as int, which doesn't convert to the "
            "contract's smallint",
        ),
    ],
    ids=["new required column", "narrowed type"],
)
def test_read_rows_refuses_older_folders_the_contract_cannot_hold(
    spark: SparkSession, tmp_path: Path, field: StructField, message: str
) -> None:
    """A required column the older folders lack, or a type their values may not fit, can't be
    loaded: the error names the column and the folders."""
    write_folder(
        spark,
        tmp_path,
        OLD_LAYOUT,
        [Row(order_date=date(2026, 11, 1), orders=3, dropped="x")],
    )
    fields = [StructField("order_date", DateType(), nullable=False), field]
    if field.name != "orders":
        fields.insert(1, StructField("orders", IntegerType(), nullable=False))
    load = Load(
        contract="daily", table="daily", schema=StructType(fields), partition_column="order_date"
    )

    with pytest.raises(ValueError, match=message + ".*") as raised:
        read_rows(spark, load, str(tmp_path), ["2026-11-01"])

    assert "The folders 2026-11-01 (1 folder)" in str(raised.value)


def test_read_rows_keeps_the_values_of_a_file_put_by_hand_in_another_layout(
    spark: SparkSession, tmp_path: Path
) -> None:
    """A folder the job wrote in the old layout, beside a file put there by hand in the
    contract's layout: the folder's layout merges every file's columns, so the later file's
    value of the new column is kept, not read as null."""
    old = StructType([StructField("order_date", DateType()), StructField("orders", IntegerType())])
    contract = StructType(
        [
            StructField("order_date", DateType(), nullable=False, metadata={"primaryKey": True}),
            StructField("orders", IntegerType(), nullable=False),
            StructField("gmv_eur", DecimalType(12, 2), nullable=True),
        ]
    )
    write_folder(spark, tmp_path, old, [Row(order_date=date(2026, 11, 1), orders=1)])
    write_folder(
        spark,
        tmp_path,
        contract,
        [Row(order_date=date(2026, 11, 1), orders=2, gmv_eur=Decimal("5.00"))],
    )
    load = Load(contract="daily", table="daily", schema=contract, partition_column="order_date")

    rows = read_rows(spark, load, str(tmp_path), ["2026-11-01"])

    assert sorted(rows.collect()) == [
        Row(order_date=date(2026, 11, 1), orders=1, gmv_eur=None),
        Row(order_date=date(2026, 11, 1), orders=2, gmv_eur=Decimal("5.00")),
    ]


OWN = load_module.stamp("kpi_lakehouse", "dev")


class FakeConnection:
    """A JDBC connection that records how the load uses its transactions."""

    def __init__(self, statements: list[str]) -> None:
        self.statements = statements

    def setAutoCommit(self, value: bool) -> None:  # noqa: N802 -- JDBC's name
        self.statements.append(f"autocommit {value}")

    def commit(self) -> None:
        self.statements.append("commit")

    def rollback(self) -> None:
        self.statements.append("rollback")


def fake_prepare_database(
    monkeypatch: pytest.MonkeyPatch, owner: str, roles: list[str], comment: str | None = None
) -> list[str]:
    """Replace prepare's SQL calls: the schema's owner and comment, the login `load_dev`, the
    roles that exist, the table existing, no role holding any right or passing one on."""
    statements: list[str] = []

    def query(connection: Any, sql: str) -> list[tuple[str | None, ...]]:
        if "acl.grantor" in sql:
            statements.append("query passed on")
            return []
        if "pg_get_userbyid" in sql:
            statements.append("query owner")
            return [(owner, "load_dev")]
        if "to_regnamespace" in sql:
            statements.append("query stamp")
            return [(comment,)]
        if "pg_roles WHERE rolname IN" in sql:
            statements.append("query roles")
            return [(role,) for role in roles]
        if "IS NOT NULL" in sql:
            statements.append("query exists")
            return [("t",)]
        statements.append("query holders")
        return []

    monkeypatch.setattr(load_module, "query", query)
    monkeypatch.setattr(load_module, "execute", lambda connection, sql: statements.append(sql))
    return statements


def test_prepare_creates_the_schema_and_takes_rights_away_under_the_lock_then_commits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The schema's lock is taken inside the transaction, before CREATE SCHEMA, so it holds
    until the schema is committed; the rights are taken away in the same transaction, which
    commits before the reader roles are checked."""
    statements = fake_prepare_database(monkeypatch, "load_dev", ["reader_a"])

    load_module.prepare(FakeConnection(statements), "serving_dev", LOAD, ["reader_a"], OWN)

    lock = grants_lock_sql("serving_dev")
    assert statements[:6] == [
        "autocommit False",
        lock,
        'CREATE SCHEMA IF NOT EXISTS "serving_dev"',
        "query owner",
        "query stamp",
        """COMMENT ON SCHEMA "serving_dev" IS 'loads of kpi_lakehouse dev'""",
    ]
    commit = statements.index("commit")
    assert statements.index("query exists") < commit < statements.index("query roles")
    assert "query passed on" in statements[commit:]
    assert statements[-2:] == [
        'DROP TABLE IF EXISTS "serving_dev"."daily__staging"',
        'DROP TABLE IF EXISTS "serving_dev"."daily__new"',
    ]


def test_prepare_rolls_back_when_another_role_owns_the_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A schema another role owns fails the run before any right is touched, and the
    transaction is rolled back."""
    statements = fake_prepare_database(monkeypatch, "admin", ["reader_a"])

    with pytest.raises(ValueError, match="is owned by admin"):
        load_module.prepare(FakeConnection(statements), "serving_dev", LOAD, ["reader_a"], OWN)

    assert "rollback" in statements and "commit" not in statements
    assert not any(sql.startswith("REVOKE") for sql in statements)


def test_prepare_refuses_another_projects_schema_before_it_changes_anything(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One login may own both projects' schemas, so only the stamp tells them apart."""
    statements = fake_prepare_database(monkeypatch, "load_dev", [], "loads of web dev")

    with pytest.raises(ValueError, match="belongs to the loads of web dev"):
        load_module.prepare(FakeConnection(statements), "serving_dev", LOAD, [], OWN)

    assert "rollback" in statements and "commit" not in statements
    assert not any(sql.startswith(("REVOKE", "COMMENT", "DROP")) for sql in statements)


@pytest.mark.parametrize(
    ("comment", "expected"),
    [
        (None, OWN),
        ("Tables for Tableau", f"Tables for Tableau\n{OWN}"),
        (OWN, None),
        (f"Tables for Tableau\n{OWN}", None),
    ],
)
def test_check_stamp_marks_a_schema_once_and_keeps_its_comment(
    comment: str | None, expected: str | None
) -> None:
    """A comment someone wrote on the schema stays; a schema already marked isn't written again."""
    assert load_module.check_stamp("serving_dev", comment, OWN) == expected


@pytest.mark.parametrize("other", ["loads of web dev", "loads of kpi_lakehouse prod"])
def test_check_stamp_refuses_another_project_or_environment(other: str) -> None:
    with pytest.raises(ValueError, match="a schema name of its own in destination_servers.yaml"):
        load_module.check_stamp("serving_dev", other, OWN)


PLACE = {"host": "shop-sim.cluster", "database": "shop", "schema": "serving_dev"}
SAVED = {"watermark": "2026-12-04T06:28:00.000000Z"}


@pytest.mark.parametrize("state", [SAVED, {**SAVED, **PLACE}])
def test_table_watermark_reads_a_file_saved_for_this_place_or_before_places_were(
    state: dict[str, str],
) -> None:
    """The files saved before the place was kept must not make every table rebuild."""
    expected = datetime(2026, 12, 4, 6, 28, tzinfo=UTC)
    assert load_module.table_watermark(state, PLACE) == expected


@pytest.mark.parametrize("changed", sorted(PLACE))
def test_table_watermark_is_none_for_another_place(changed: str) -> None:
    assert load_module.table_watermark({**SAVED, **PLACE, changed: "other"}, PLACE) is None
    assert load_module.table_watermark(None, PLACE) is None


def test_prepare_commits_the_rights_taken_away_before_refusing_an_unknown_reader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reader role that doesn't exist fails the run after the rights of the roles no longer
    listed have been taken away and committed."""
    statements = fake_prepare_database(monkeypatch, "load_dev", ["reader_a"])

    with pytest.raises(ValueError, match="don't exist in the database: nobody"):
        load_module.prepare(
            FakeConnection(statements), "serving_dev", LOAD, ["nobody", "reader_a"], OWN
        )

    assert "commit" in statements and "rollback" not in statements
