"""The load of one output into its table in a Postgres database: a Glue job per output contract.

Every load runs this module, started by its entry script under `loads/`, which holds the values
of its contract and imports its StructType. A run loads every date folder of the output written
since its last successful run into the table named after the contract's `physicalName`, in the
schema `--DB_SCHEMA`, with exactly the contract's columns:

    connect    sign a login token from the job's role (`runtime/extract.py`'s)
    prepare    read the schema's keep list and check it holds the load's own table, create
               the schema if it is missing, check every reader role exists, and drop the
               load's own staging and new tables an earlier run left
    compare    work out the code of the contract's column list and read the table's comment;
               the run rebuilds when the table is missing, its comment differs, or there is no
               watermark file
    read       list the dataset's date folders with the time each file was written: a rebuild
               reads them all, a normal run those holding a file written after the watermark
    write      a normal run: Spark writes the rows into `<table>__staging`, then one
               transaction deletes their dates from the table and inserts them. A rebuild:
               Spark writes every row into `<table>__new`, the load sets `NOT NULL` and the
               primary key, then one transaction drops the old table with `CASCADE`, renames
               the new one, names its key `<table>_pkey`, sets its comment and grants its readers
    grant      make the schema's `USAGE` and the table's `SELECT` match `--READERS`
    clean_up   drop the staging table; read the keep list again, the one the latest apply
               wrote, and drop each table of the schema that carries a load's comment and
               isn't in it, with `CASCADE`
    watermark  save the time the run started, less 2 minutes

Readers never see missing days, and a failed run leaves the table and the watermark as they
were. Dropping a table waits at most `LOCK_TIMEOUT_SECONDS` for the queries reading it, in up
to `LOCK_ATTEMPTS` attempts `LOCK_PAUSE_SECONDS` apart; an attempt Postgres ends to break a
deadlock with a reader is tried again the same way. Before each drop the load reads the
views and materialized views `CASCADE` takes with it; the run record lists them, and a run
that dropped anything prints one `LOAD_DROPPED` line, which the dropped-objects alarm matches.

The run record is the ETL jobs' (`runtime/job_settings.py`), with the job named
`load-<contract>`. A load is given no `--ALERT_TOPIC_ARN`: it runs in the database's network,
which may not reach SNS or Glue's API, so its alarms count its run records instead.
"""

import argparse
import hashlib
import json
import re
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, TypeVar

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from kpi_lakehouse.runtime.extract import (
    connection_options,
    cut_off,
    hadoop_file,
    read_watermark,
    save_watermark,
    utc_now,
)
from kpi_lakehouse.runtime.job_settings import job_run, phase
from kpi_lakehouse.utils.dataframes import create_pyspark_dataframe, primary_key
from kpi_lakehouse.utils.spark import spark_session

# The most connections Spark writes with (the JDBC writer's `numPartitions`): what the default
# 2 G.1X workers open anyway, so a load on more workers puts no more on the database.
WRITE_CONNECTIONS = 4

# How long dropping a table waits for the queries reading it, and how often it tries. A drop
# needs a lock no running query allows, and every query arriving meanwhile waits behind it.
LOCK_TIMEOUT_SECONDS = 60
LOCK_ATTEMPTS = 5
LOCK_PAUSE_SECONDS = 60

# Postgres's SQLSTATEs: a lock not granted within `lock_timeout`; a deadlock Postgres broke by
# failing this transaction; a table that doesn't exist. The first two leave the table as it was,
# so a drop is tried again after either.
LOCK_NOT_AVAILABLE = "55P03"
DEADLOCK_DETECTED = "40P01"
UNDEFINED_TABLE = "42P01"
RETRIED_STATES = (LOCK_NOT_AVAILABLE, DEADLOCK_DETECTED)

# The grantee that stands for every role, which has no row of its own in `pg_roles`.
PUBLIC = "PUBLIC"

# Taken by every change to a schema's rights, so two loads into the schema never change them
# at the same moment, which Postgres refuses with "tuple concurrently updated".
GRANTS_LOCK = "load grants on schema "

# A finished table's comment: the code of the contract's column list it was built from. The
# clean-up drops only tables carrying such a comment; a rebuild's switch drops the load's own
# table, whatever its comment.
COMMENT_PREFIX = "columns "
LOAD_COMMENT = re.compile(r"^columns [0-9a-f]{12}$")

STAGING_SUFFIX = "__staging"
NEW_SUFFIX = "__new"
NEW_KEY_SUFFIX = "__new_pk"
KEY_SUFFIX = "_pkey"

# The line a run that dropped a table or a view prints, which the dropped-objects alarm matches.
DROPPED_PREFIX = "LOAD_DROPPED"

T = TypeVar("T")


@dataclass(frozen=True)
class Load:
    """One output contract's table, as its load writes it.

    Attributes:
        contract: The contract's name, e.g. "kpi_daily_sales"; the job is named
            `load-<contract>`.
        table: The table written, the contract's `physicalName`, which also names its folder.
        schema: The contract's StructType: its columns, in order, with `nullable` from
            `required` and `primaryKey` in each field's metadata.
        partition_column: The job's `sink.partition_key`, the date the folders are named after.
    """

    contract: str
    table: str
    schema: StructType
    partition_column: str


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse a load's Glue arguments, the same for every load, ignoring Glue's own.

    Terraform sets them all; `--JOB_NAME`, `--JOB_RUN_ID` and `--environment` go into the run
    record. `--READERS` is a list of names separated by commas; `--KEEP_TABLES_PATH` is the
    schema's keep list, a file Terraform writes.

    Args:
        argv: The arguments to read; the process's own when None.

    Returns:
        The parsed arguments; one not given is None.
    """
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--INPUT_PATH", type=str)
    parser.add_argument("--STATE_PATH", type=str)
    parser.add_argument("--DB_HOST", type=str)
    parser.add_argument("--DB_PORT", type=int)
    parser.add_argument("--DB_NAME", type=str)
    parser.add_argument("--DB_USER", type=str)
    parser.add_argument("--DB_SCHEMA", type=str)
    parser.add_argument("--READERS", type=str)
    parser.add_argument("--KEEP_TABLES_PATH", type=str)
    parser.add_argument("--JOB_NAME", type=str)
    parser.add_argument("--JOB_RUN_ID", type=str)
    parser.add_argument("--environment", type=str)
    return parser.parse_known_args(argv)[0]


def names(text: str | None) -> list[str]:
    """Read a list argument, `--READERS`, into its names.

    Args:
        text: Names separated by commas; None or empty for none.

    Returns:
        The names, each once, sorted.
    """
    return sorted({name.strip() for name in (text or "").split(",") if name.strip()})


def check_keep(load: Load, keep: list[str], path: str) -> None:
    """Refuse a keep list that leaves out the load's own table, before anything is dropped.

    Every run drops each table of its schema that carries a load's comment and isn't in the
    keep list. A list without the load's own table is a mistake in whatever built it, and
    would drop the other loads' tables with their views. Checked when the run starts, before
    it changes anything, and again before the clean-up drops anything.

    Args:
        load: The load's table.
        keep: The tables to keep, from `read_keep`.
        path: The keep list's file, `--KEEP_TABLES_PATH`, to name in the error.

    Raises:
        ValueError: If the load's own table isn't in the list.
    """
    if load.table not in keep:
        raise ValueError(
            f"The keep list {path} doesn't hold this load's own table, {load.table}, so the "
            "list is wrong; the run stops before dropping anything. It holds: "
            + (", ".join(keep) or "nothing")
            + "."
        )


def read_keep(spark: SparkSession, path: str) -> list[str]:
    """Read the schema's keep list: the tables of every load into the schema.

    Terraform writes it, `{"tables": [...]}`, whenever an apply changes the loads into the
    schema. A run reads it when it starts and again when it cleans up, so a table that an
    apply made during the run added to the schema is never dropped as no contract's.

    Args:
        spark: The active SparkSession, whose file system reads S3 in Glue.
        path: The keep list's file, `--KEEP_TABLES_PATH`.

    Returns:
        The tables to keep, each once, sorted.

    Raises:
        ValueError: If the file is missing or isn't such an object.
    """
    file_system, hadoop_path = hadoop_file(spark, path)
    if not file_system.exists(hadoop_path):
        raise ValueError(
            f"The keep list {path} doesn't exist; Terraform writes it with the loads into the "
            "schema."
        )
    jvm = spark._jvm
    # Set whenever the session runs on a JVM, which every session here does.
    assert jvm is not None
    stream = file_system.open(hadoop_path)
    try:
        text: str = jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
    finally:
        stream.close()
    try:
        tables = json.loads(text)["tables"]
    except (ValueError, KeyError, TypeError):
        tables = None
    if not isinstance(tables, list) or not all(isinstance(table, str) for table in tables):
        raise ValueError(f'The keep list {path} isn\'t {{"tables": [...]}} with table names.')
    return sorted(set(tables))


def column_code(schema: StructType) -> str:
    """Work out the code of a contract's column list, which decides when a table is rebuilt.

    The code covers each column's name, type, whether it is required and whether it is part of
    the primary key, in column order. A description or a rule (allowed values, bounds) isn't
    part of it, so changing one doesn't rebuild the table.

    Args:
        schema: The contract's StructType.

    Returns:
        The first 12 hex characters of a SHA-256 of the list.
    """
    columns = [
        [
            field.name,
            field.dataType.simpleString(),
            not field.nullable,
            bool(field.metadata.get("primaryKey")),
        ]
        for field in schema.fields
    ]
    return hashlib.sha256(json.dumps(columns).encode("utf-8")).hexdigest()[:12]


def table_comment(schema: StructType) -> str:
    """Return the comment a table built from the contract's column list carries.

    Args:
        schema: The contract's StructType.

    Returns:
        "columns " followed by the column list's code.
    """
    return COMMENT_PREFIX + column_code(schema)


def ident(name: str) -> str:
    """Quote a name for Postgres, so it is read exactly as written.

    Args:
        name: A schema, table, column, constraint or role name.

    Returns:
        The name in double quotes.
    """
    return '"' + name.replace('"', '""') + '"'


def qualified(schema: str, table: str) -> str:
    """Quote a table's name with its schema's.

    Args:
        schema: The schema, `--DB_SCHEMA`.
        table: The table.

    Returns:
        The qualified name, e.g. '"serving_dev"."kpi_daily_sales"'.
    """
    return f"{ident(schema)}.{ident(table)}"


def literal(text: str) -> str:
    """Quote a text as an SQL string literal.

    Args:
        text: The text.

    Returns:
        The text in single quotes.
    """
    return "'" + text.replace("'", "''") + "'"


def regclass(schema: str, table: str) -> str:
    """Return the SQL that finds a table's object id, null when the table doesn't exist.

    Args:
        schema: The schema.
        table: The table.

    Returns:
        A `to_regclass` call.
    """
    return f"to_regclass({literal(qualified(schema, table))})"


def missing_roles_sql(roles: list[str]) -> str:
    """Build the query that lists which of the reader roles the database has.

    Args:
        roles: The roles from `--READERS`; at least one.

    Returns:
        The SELECT statement.
    """
    listed = ", ".join(literal(role) for role in roles)
    return f"SELECT rolname FROM pg_roles WHERE rolname IN ({listed})"


def comment_sql(schema: str, table: str) -> str:
    """Build the query that reads a table's comment, null when the table or comment is missing.

    Args:
        schema: The schema.
        table: The table.

    Returns:
        The SELECT statement.
    """
    return f"SELECT obj_description({regclass(schema, table)}, 'pg_class')"


def constraints_sql(schema: str, table: str, required: list[str], key: list[str]) -> str:
    """Build the statement that sets `NOT NULL` and the primary key on a rebuild's new table.

    Spark creates every column of rows read from files as nullable, so the load sets the
    constraints itself. The key is named `<table>__new_pk` until the switch names it
    `<table>_pkey`, since the old table's key holds that name until then.

    Args:
        schema: The schema.
        table: The load's table; the statement changes `<table>__new`.
        required: The columns the contract makes required.
        key: The contract's primary key columns, in column order.

    Returns:
        The ALTER TABLE statement, or an empty string when there is nothing to set.
    """
    parts = [f"ALTER COLUMN {ident(column)} SET NOT NULL" for column in required]
    if key:
        columns = ", ".join(ident(column) for column in key)
        parts.append(f"ADD CONSTRAINT {ident(table + NEW_KEY_SUFFIX)} PRIMARY KEY ({columns})")
    if not parts:
        return ""
    return f"ALTER TABLE {qualified(schema, table + NEW_SUFFIX)} " + ", ".join(parts)


def replace_dates_sql(schema: str, load: Load) -> list[str]:
    """Build a normal run's transaction: delete the staging table's dates, insert its rows.

    Args:
        schema: The schema.
        load: The load's table.

    Returns:
        The DELETE and the INSERT, in order.
    """
    table = qualified(schema, load.table)
    staging = qualified(schema, load.table + STAGING_SUFFIX)
    date = ident(load.partition_column)
    columns = ", ".join(ident(name) for name in load.schema.fieldNames())
    return [
        f"DELETE FROM {table} WHERE {date} IN (SELECT DISTINCT {date} FROM {staging})",
        f"INSERT INTO {table} ({columns}) SELECT {columns} FROM {staging}",
    ]


def dependent_views_sql(schema: str, table: str) -> str:
    """Build the query that lists the views `DROP TABLE ... CASCADE` would drop with a table.

    Views and materialized views, in any schema, at any depth: a view built on a view built
    on the table goes too.

    Args:
        schema: The schema.
        table: The table about to be dropped.

    Returns:
        The SELECT statement, giving each view as `schema.view`, sorted.
    """
    return f"""
        WITH RECURSIVE dependents(oid) AS (
            SELECT rewrite.ev_class
            FROM pg_depend AS depend
            JOIN pg_rewrite AS rewrite ON rewrite.oid = depend.objid
            WHERE depend.classid = 'pg_rewrite'::regclass
              AND depend.refclassid = 'pg_class'::regclass
              AND depend.refobjid = {regclass(schema, table)}
              AND rewrite.ev_class <> depend.refobjid
            UNION
            SELECT rewrite.ev_class
            FROM dependents
            JOIN pg_depend AS depend
              ON depend.refobjid = dependents.oid
             AND depend.refclassid = 'pg_class'::regclass
             AND depend.classid = 'pg_rewrite'::regclass
            JOIN pg_rewrite AS rewrite ON rewrite.oid = depend.objid
            WHERE rewrite.ev_class <> depend.refobjid
        )
        SELECT DISTINCT namespace.nspname || '.' || class.relname
        FROM dependents
        JOIN pg_class AS class ON class.oid = dependents.oid
        JOIN pg_namespace AS namespace ON namespace.oid = class.relnamespace
        WHERE class.relkind IN ('v', 'm')
        ORDER BY 1
    """


def table_readers_sql(schema: str, table: str) -> str:
    """Build the query that lists the roles holding `SELECT` on a table, its owner left out.

    A grant to every role is listed as `PUBLIC`.

    Args:
        schema: The schema.
        table: The table.

    Returns:
        The SELECT statement.
    """
    return f"""
        SELECT DISTINCT CASE WHEN acl.grantee = 0 THEN {literal(PUBLIC)} ELSE role.rolname END
        FROM pg_class AS class, aclexplode(class.relacl) AS acl
        LEFT JOIN pg_roles AS role ON role.oid = acl.grantee
        WHERE class.oid = {regclass(schema, table)}
          AND acl.privilege_type = 'SELECT'
          AND acl.grantee <> class.relowner
    """


def schema_readers_sql(schema: str) -> str:
    """Build the query that lists the roles holding `USAGE` on a schema, its owner left out.

    A grant to every role is listed as `PUBLIC`.

    Args:
        schema: The schema.

    Returns:
        The SELECT statement.
    """
    return f"""
        SELECT DISTINCT CASE WHEN acl.grantee = 0 THEN {literal(PUBLIC)} ELSE role.rolname END
        FROM pg_namespace AS namespace, aclexplode(namespace.nspacl) AS acl
        LEFT JOIN pg_roles AS role ON role.oid = acl.grantee
        WHERE namespace.nspname = {literal(schema)}
          AND acl.privilege_type = 'USAGE'
          AND acl.grantee <> namespace.nspowner
    """


def schema_tables_sql(schema: str) -> str:
    """Build the query that lists a schema's tables with their comments.

    Args:
        schema: The schema.

    Returns:
        The SELECT statement, giving each table's name and comment (null without one).
    """
    return f"""
        SELECT class.relname, obj_description(class.oid, 'pg_class')
        FROM pg_class AS class
        JOIN pg_namespace AS namespace ON namespace.oid = class.relnamespace
        WHERE namespace.nspname = {literal(schema)} AND class.relkind IN ('r', 'p')
        ORDER BY 1
    """


def grants_lock_sql(schema: str) -> str:
    """Build the statement that makes one load at a time change a schema's rights.

    Every load into a schema makes its `USAGE` match the readers list, and Postgres refuses a
    change to a schema's rights while another transaction's change waits to commit. The lock
    is Postgres's transaction-level advisory lock, let go when the transaction ends.

    Args:
        schema: The schema.

    Returns:
        The SELECT statement taking the lock.
    """
    return f"SELECT pg_advisory_xact_lock(hashtext({literal(GRANTS_LOCK + schema)}))"


def grantee(role: str) -> str:
    """Write a role as GRANT and REVOKE name it: every role as the keyword PUBLIC.

    Args:
        role: A role's name, or `PUBLIC`, which no role can be named.

    Returns:
        The role, quoted, or PUBLIC.
    """
    return PUBLIC if role == PUBLIC else ident(role)


def lock_timeout_sql() -> str:
    """Build the statement that limits how long a transaction waits for a lock.

    Returns:
        The SET LOCAL statement, `LOCK_TIMEOUT_SECONDS` for the current transaction only.
    """
    return f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT_SECONDS}s'"


def orphan_tables(tables: list[tuple[str | None, ...]], keep: list[str]) -> list[str]:
    """Pick the tables of the schema that a load built and that no contract loads any more.

    Args:
        tables: Each table's name and comment, from `schema_tables_sql`.
        keep: The tables to keep, from `read_keep`.

    Returns:
        The tables carrying a load's comment and not in `keep`, sorted. A table without such a
        comment, a staging or half-built table included, is never picked.
    """
    return sorted(
        str(name)
        for name, comment in tables
        if name is not None
        and comment is not None
        and LOAD_COMMENT.match(comment)
        and name not in keep
    )


def folder_times(spark: SparkSession, input_path: str, column: str) -> dict[str, datetime]:
    """List the dataset's date folders with the time their latest data file was written.

    Names starting with `_` or `.`, such as Spark's `_SUCCESS`, are left out, as Spark leaves
    them out of a read; so is a folder holding no data file.

    Args:
        spark: The active SparkSession.
        input_path: The dataset's folder, `--INPUT_PATH`.
        column: The partition column the folders are named after.

    Returns:
        Each folder's date, as YYYY-MM-DD, with its latest file's time in UTC; empty when the
        dataset's folder doesn't exist.
    """
    file_system, base = hadoop_file(spark, input_path)
    if not file_system.exists(base):
        return {}
    prefix = f"{column}="
    times: dict[str, datetime] = {}
    for folder in file_system.listStatus(base):
        name = folder.getPath().getName()
        if not folder.isDirectory() or not name.startswith(prefix):
            continue
        written = [
            datetime.fromtimestamp(status.getModificationTime() / 1000, UTC)
            for status in file_system.listStatus(folder.getPath())
            if status.isFile() and not status.getPath().getName().startswith(("_", "."))
        ]
        if written:
            times[name.removeprefix(prefix)] = max(written)
    return times


def dates_to_load(
    times: dict[str, datetime], watermark: datetime | None, rebuild: bool
) -> list[str]:
    """Pick the date folders a run loads.

    Args:
        times: Each folder's date with its latest file's time, from `folder_times`.
        watermark: The saved watermark; None without a watermark file.
        rebuild: Whether the run rebuilds the table.

    Returns:
        Every date for a rebuild, else the dates holding a file written after the watermark;
        sorted.
    """
    if rebuild or watermark is None:
        return sorted(times)
    return sorted(day for day, written in times.items() if written > watermark)


def read_rows(spark: SparkSession, load: Load, input_path: str, dates: list[str]) -> DataFrame:
    """Read the rows of the date folders, in the contract's column order.

    The ETL job's `write()` checked the rows against the contract, so they aren't checked
    again here.

    Args:
        spark: The active SparkSession.
        load: The load's table.
        input_path: The dataset's folder, `--INPUT_PATH`.
        dates: The folders' dates; none reads no rows.

    Returns:
        The rows, with the contract's columns.
    """
    if not dates:
        return spark.createDataFrame([], load.schema)
    rows = create_pyspark_dataframe(
        spark, input_path, load.schema, "parquet", dates, load.partition_column
    )
    return rows.select(*load.schema.fieldNames())


def write_table(rows: DataFrame, args: argparse.Namespace, table: str) -> None:
    """Write rows into a new table of the schema with Spark, which creates the table.

    Spark's Postgres support chooses each column's type. It writes with at most
    `WRITE_CONNECTIONS` connections, each opened with a fresh login token.

    Args:
        rows: The rows to write.
        args: The load's parsed arguments, naming the database, login and schema.
        table: The table to create and fill: `<table>__staging` or `<table>__new`.
    """
    (
        rows.write.format("jdbc")
        .options(**connection_options(args))
        .option("dbtable", qualified(args.DB_SCHEMA, table))
        .option("numPartitions", str(WRITE_CONNECTIONS))
        .mode("overwrite")
        .save()
    )


@contextmanager
def database(spark: SparkSession, args: argparse.Namespace) -> Iterator[Any]:
    """Open one connection for the load's own SQL, through the driver Spark already holds.

    The connection uses the JDBC options Spark's reads and writes use (the login token, TLS,
    the raised timeouts), from the driver process, so no Python package is needed.

    Args:
        spark: The active SparkSession, holding the Postgres JDBC driver.
        args: The load's parsed arguments, naming the database and login.

    Yields:
        The JDBC connection, in autocommit mode; closed when the block ends.
    """
    options = connection_options(args)
    jvm = spark._jvm
    # Set whenever the session runs on a JVM, which every session here does.
    assert jvm is not None
    properties = jvm.java.util.Properties()
    for key, value in options.items():
        if key not in ("url", "driver"):
            properties.setProperty(key, value)
    connection = jvm.org.postgresql.Driver().connect(options["url"], properties)
    try:
        yield connection
    finally:
        connection.close()


def execute(connection: Any, sql: str) -> None:
    """Run one SQL statement that returns no rows.

    Args:
        connection: The JDBC connection.
        sql: The statement.
    """
    statement = connection.createStatement()
    try:
        statement.execute(sql)
    finally:
        statement.close()


def query(connection: Any, sql: str) -> list[tuple[str | None, ...]]:
    """Run one query and return its rows, each value as text.

    Args:
        connection: The JDBC connection.
        sql: The SELECT statement.

    Returns:
        The rows; a null value is None.
    """
    statement = connection.createStatement()
    try:
        result = statement.executeQuery(sql)
        width = result.getMetaData().getColumnCount()
        rows: list[tuple[str | None, ...]] = []
        while result.next():
            rows.append(tuple(result.getString(index) for index in range(1, width + 1)))
        return rows
    finally:
        statement.close()


@contextmanager
def transaction(connection: Any) -> Iterator[None]:
    """Run the block's statements as one transaction: all of them, or none if one fails.

    Args:
        connection: The JDBC connection.

    Yields:
        Nothing; the transaction commits when the block ends without an error.
    """
    connection.setAutoCommit(False)
    try:
        yield
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.setAutoCommit(True)


def sql_state(error: BaseException) -> str | None:
    """Read the SQLSTATE of an error from a JDBC call.

    Args:
        error: An error, which py4j raises with the Java exception inside.

    Returns:
        Postgres's SQLSTATE, or None for an error that carries none.
    """
    java_exception = getattr(error, "java_exception", None)
    if java_exception is None:
        return None
    try:
        state = java_exception.getSQLState()
    except Exception:
        return None
    return None if state is None else str(state)


def is_lock_conflict(error: BaseException) -> bool:
    """Tell whether an error is Postgres giving up on a lock, which a later attempt may get.

    Either the lock wasn't granted within `lock_timeout`, or Postgres broke a deadlock with a
    reader (one waiting for the table while holding a view on it) by failing this transaction.
    Both roll the transaction back, leaving the table as it was.

    Args:
        error: An error from a JDBC call.

    Returns:
        True when the SQLSTATE is one of `RETRIED_STATES`.
    """
    return sql_state(error) in RETRIED_STATES


def with_lock_retries(
    attempt: Callable[[], T],
    attempts: int | None = None,
    pause_seconds: float | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Run a transaction that drops a table, again while readers keep it from the lock.

    Each attempt waits at most `LOCK_TIMEOUT_SECONDS` for the lock, and an attempt that times
    out or that Postgres fails to break a deadlock is tried again; a run that can't get the
    lock in any attempt fails, leaving the table as it was.

    Args:
        attempt: The transaction, which sets `lock_timeout_sql` first.
        attempts: How many attempts; `LOCK_ATTEMPTS` when None.
        pause_seconds: The pause between attempts; `LOCK_PAUSE_SECONDS` when None.
        sleep: The pause itself; replaced in tests.

    Returns:
        What the successful attempt returned.

    Raises:
        Exception: The last attempt's error, when no attempt got the lock, or the first error
            that isn't a lock conflict.
    """
    total = LOCK_ATTEMPTS if attempts is None else attempts
    pause = LOCK_PAUSE_SECONDS if pause_seconds is None else pause_seconds
    for number in range(1, total + 1):
        try:
            return attempt()
        except Exception as error:
            if number == total or not is_lock_conflict(error):
                raise
            sleep(pause)
    raise AssertionError("unreachable: the last attempt returns or raises")


def prepare(connection: Any, schema: str, load: Load, readers: list[str]) -> None:
    """Create the schema if it is missing, check the readers exist, drop leftover tables.

    Args:
        connection: The JDBC connection.
        schema: The schema, `--DB_SCHEMA`.
        load: The load's table.
        readers: The reader roles, from `--READERS`.

    Raises:
        ValueError: If a reader role doesn't exist in the database, naming each; nothing has
            been loaded then.
    """
    execute(connection, f"CREATE SCHEMA IF NOT EXISTS {ident(schema)}")
    if readers:
        found = {row[0] for row in query(connection, missing_roles_sql(readers))}
        missing = [role for role in readers if role not in found]
        if missing:
            raise ValueError(
                "These reader roles don't exist in the database: "
                + ", ".join(missing)
                + ". The database's owner creates them; the load creates no role."
            )
    for suffix in (STAGING_SUFFIX, NEW_SUFFIX):
        execute(connection, f"DROP TABLE IF EXISTS {qualified(schema, load.table + suffix)}")


def grant_readers(connection: Any, schema: str, table: str, readers: list[str]) -> None:
    """Make the schema's `USAGE` and the table's `SELECT` match the readers list.

    A role no longer listed loses both, and so does `PUBLIC`, every role, if an admin granted
    it either; the owner, the load's own login, is left alone. The schema's rights are changed
    under `grants_lock_sql`, held until the caller's transaction ends.

    Args:
        connection: The JDBC connection, inside the caller's transaction.
        schema: The schema.
        table: The load's table.
        readers: The reader roles, from `--READERS`.
    """
    target = qualified(schema, table)
    holding = {row[0] for row in query(connection, table_readers_sql(schema, table))}
    for role in sorted(name for name in holding if name and name not in readers):
        execute(connection, f"REVOKE SELECT ON {target} FROM {grantee(role)}")
    for role in readers:
        if role not in holding:
            execute(connection, f"GRANT SELECT ON {target} TO {ident(role)}")
    execute(connection, grants_lock_sql(schema))
    holding = {row[0] for row in query(connection, schema_readers_sql(schema))}
    for role in sorted(name for name in holding if name and name not in readers):
        execute(connection, f"REVOKE USAGE ON SCHEMA {ident(schema)} FROM {grantee(role)}")
    for role in readers:
        if role not in holding:
            execute(connection, f"GRANT USAGE ON SCHEMA {ident(schema)} TO {ident(role)}")


def drop_table(connection: Any, schema: str, table: str) -> list[str]:
    """Drop a table with `CASCADE`, first reading the views that go with it.

    Runs inside the caller's transaction, after `lock_timeout_sql`: the lock is taken before
    the views are read, so no view built meanwhile is missed.

    Args:
        connection: The JDBC connection.
        schema: The schema.
        table: The table to drop.

    Returns:
        The views and materialized views dropped with it, as `schema.view`.
    """
    target = qualified(schema, table)
    execute(connection, f"LOCK TABLE {target} IN ACCESS EXCLUSIVE MODE")
    views = [str(row[0]) for row in query(connection, dependent_views_sql(schema, table))]
    execute(connection, f"DROP TABLE {target} CASCADE")
    return views


def table_exists(connection: Any, schema: str, table: str) -> bool:
    """Tell whether a table exists in the schema.

    Args:
        connection: The JDBC connection.
        schema: The schema.
        table: The table.

    Returns:
        True when it exists.
    """
    return query(connection, f"SELECT {regclass(schema, table)} IS NOT NULL")[0][0] == "t"


def build_new_table(
    spark: SparkSession, rows: DataFrame, args: argparse.Namespace, load: Load
) -> None:
    """Fill `<table>__new` with every row, then set its `NOT NULL` columns and primary key.

    Readers keep seeing the old table meanwhile.

    Args:
        spark: The active SparkSession.
        rows: Every row of the dataset.
        args: The load's parsed arguments.
        load: The load's table.
    """
    write_table(rows, args, load.table + NEW_SUFFIX)
    required = [field.name for field in load.schema.fields if not field.nullable]
    sql = constraints_sql(args.DB_SCHEMA, load.table, required, primary_key(load.schema))
    if sql:
        with database(spark, args) as connection:
            execute(connection, sql)


def switch(
    spark: SparkSession, args: argparse.Namespace, load: Load, readers: list[str]
) -> list[str]:
    """Put a rebuild's new table in place of the old one, in one transaction.

    Drops the old table with `CASCADE`, renames the new one and its key, sets its comment and
    grants its readers, so readers see the old table until the moment the new one is there,
    and never a table without its rights.

    Args:
        spark: The active SparkSession.
        args: The load's parsed arguments.
        load: The load's table.
        readers: The reader roles, from `--READERS`.

    Returns:
        The views dropped with the old table, as `schema.view`.
    """
    schema = args.DB_SCHEMA
    target = qualified(schema, load.table)
    has_key = bool(primary_key(load.schema))

    def attempt() -> list[str]:
        with database(spark, args) as connection, transaction(connection):
            execute(connection, lock_timeout_sql())
            views: list[str] = []
            if table_exists(connection, schema, load.table):
                views = drop_table(connection, schema, load.table)
            execute(
                connection,
                f"ALTER TABLE {qualified(schema, load.table + NEW_SUFFIX)} "
                f"RENAME TO {ident(load.table)}",
            )
            if has_key:
                execute(
                    connection,
                    f"ALTER TABLE {target} RENAME CONSTRAINT "
                    f"{ident(load.table + NEW_KEY_SUFFIX)} TO {ident(load.table + KEY_SUFFIX)}",
                )
            comment = literal(table_comment(load.schema))
            execute(connection, f"COMMENT ON TABLE {target} IS {comment}")
            grant_readers(connection, schema, load.table, readers)
            return views

    return with_lock_retries(attempt)


def replace_dates(
    spark: SparkSession, rows: DataFrame, args: argparse.Namespace, load: Load
) -> None:
    """Write a normal run's rows through the staging table into the table, in one transaction.

    Spark writes the rows into `<table>__staging`; then one transaction deletes from the table
    every date the staging table holds and inserts its rows. A failure leaves the table as it
    was.

    Args:
        spark: The active SparkSession.
        rows: The rows of the folders read.
        args: The load's parsed arguments.
        load: The load's table.
    """
    write_table(rows, args, load.table + STAGING_SUFFIX)
    with database(spark, args) as connection, transaction(connection):
        for sql in replace_dates_sql(args.DB_SCHEMA, load):
            execute(connection, sql)


def clean_up(
    spark: SparkSession,
    args: argparse.Namespace,
    load: Load,
    dropped_tables: list[str],
    dropped_views: list[str],
) -> None:
    """Drop the staging table, and the tables of the schema no contract loads any more.

    The keep list is read again here, so it is the one the latest apply wrote, not the one
    there was when the run started. Each table carrying a load's comment that isn't in it is
    dropped with `CASCADE`, with any staging or new table left beside it, in a transaction of
    its own. A table without a load's comment is never touched, and a table another load's
    clean-up dropped first, before this one reached it or while it waited for it, is passed
    over.

    Args:
        spark: The active SparkSession.
        args: The load's parsed arguments.
        load: The load's table.
        dropped_tables: The run record's tables dropped, as `schema.table`; each drop joins
            it as soon as it commits, so a later drop that fails doesn't lose it.
        dropped_views: The run record's views dropped, joined in the same way.

    Raises:
        ValueError: If the keep list is missing, unreadable or leaves out the load's own
            table; nothing is dropped then.
    """
    schema = args.DB_SCHEMA
    keep = read_keep(spark, args.KEEP_TABLES_PATH)
    check_keep(load, keep, args.KEEP_TABLES_PATH)
    with database(spark, args) as connection:
        staging = qualified(schema, load.table + STAGING_SUFFIX)
        execute(connection, f"DROP TABLE IF EXISTS {staging}")
        orphans = orphan_tables(query(connection, schema_tables_sql(schema)), keep)
    for table in orphans:

        def attempt(table: str = table) -> list[str] | None:
            try:
                with database(spark, args) as connection, transaction(connection):
                    execute(connection, lock_timeout_sql())
                    if not table_exists(connection, schema, table):
                        return None
                    views = drop_table(connection, schema, table)
                    for suffix in (STAGING_SUFFIX, NEW_SUFFIX):
                        leftover = qualified(schema, table + suffix)
                        execute(connection, f"DROP TABLE IF EXISTS {leftover} CASCADE")
                    return views
            except Exception as error:
                # Another load's clean-up dropped it while this one waited for its lock.
                if sql_state(error) == UNDEFINED_TABLE:
                    return None
                raise

        views = with_lock_retries(attempt)
        if views is not None:
            dropped_tables.append(f"{schema}.{table}")
            dropped_views.extend(views)


def dropped_line(job_name: str, tables: list[str], views: list[str]) -> str:
    """Write the line a run that dropped anything prints, for the dropped-objects alarm.

    Args:
        job_name: The Glue job's name, `--JOB_NAME`.
        tables: The tables dropped.
        views: The views dropped.

    Returns:
        "LOAD_DROPPED <job> tables=<count> views=<count>".
    """
    return f"{DROPPED_PREFIX} {job_name} tables={len(tables)} views={len(views)}"


def run(load: Load) -> None:
    """Run one load: bring the table up to date with its dataset, then save the watermark.

    The run record's `metrics` gets the rows loaded, the dates loaded, whether the run rebuilt
    the table, and the tables and views it dropped.

    Args:
        load: The load's table, from its entry script.

    Raises:
        ValueError: If the keep list is missing, unreadable or leaves out the load's own
            table, or a reader role doesn't exist.
    """
    args = parse_arguments()
    readers = names(args.READERS)
    started = utc_now()
    schema = args.DB_SCHEMA
    dropped_tables: list[str] = []
    dropped_views: list[str] = []
    with job_run(f"load-{load.contract}", args, {}) as record:
        record.metrics.update(tables_dropped=dropped_tables, views_dropped=dropped_views)
        try:
            with phase(record, "connect"):
                spark = spark_session()
            with phase(record, "prepare"):
                keep = read_keep(spark, args.KEEP_TABLES_PATH)
                check_keep(load, keep, args.KEEP_TABLES_PATH)
                with database(spark, args) as connection:
                    prepare(connection, schema, load, readers)
            with phase(record, "compare"):
                with database(spark, args) as connection:
                    comment = query(connection, comment_sql(schema, load.table))[0][0]
                watermark = read_watermark(spark, args.STATE_PATH)
                rebuild = comment != table_comment(load.schema) or watermark is None
            record.metrics["rebuilt"] = rebuild
            with phase(record, "read"):
                times = folder_times(spark, args.INPUT_PATH, load.partition_column)
                dates = dates_to_load(times, watermark, rebuild)
                rows = read_rows(spark, load, args.INPUT_PATH, dates).persist()
                count = rows.count()
            try:
                with phase(record, "write"):
                    if rebuild:
                        build_new_table(spark, rows, args, load)
                        dropped_views += switch(spark, args, load, readers)
                    elif dates:
                        replace_dates(spark, rows, args, load)
            finally:
                rows.unpersist()
            record.metrics["rows_loaded"] = count
            record.metrics["dates_loaded"] = dates
            if not rebuild:
                with (
                    phase(record, "grant"),
                    database(spark, args) as connection,
                    transaction(connection),
                ):
                    grant_readers(connection, schema, load.table, readers)
            with phase(record, "clean_up"):
                clean_up(spark, args, load, dropped_tables, dropped_views)
            with phase(record, "watermark"):
                save_watermark(spark, args.STATE_PATH, cut_off(started))
        finally:
            if dropped_tables or dropped_views:
                job_name = args.JOB_NAME or f"load-{load.contract}"
                print(dropped_line(job_name, dropped_tables, dropped_views), flush=True)
