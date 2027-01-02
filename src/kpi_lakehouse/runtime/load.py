"""The load of one output into its table in a Postgres database: a Glue job per output contract.

Every load runs this module, started by its entry script under `loads/`, which holds the values
of its contract and imports its StructType. A run loads every date folder of the output written
since its last successful run into the table named after the contract's `physicalName`, in the
schema `--DB_SCHEMA`, with exactly the contract's columns:

    connect    sign a login token from the job's role (`runtime/extract.py`'s), so a login
               that can't be signed fails here; each later step that connects signs its own
    prepare    read the schema's keep list and check it holds the load's own table; then, in
               one transaction under the schema's lock: create the schema if it is missing,
               check the load's login owns it and no other project's loads write it, mark it
               as this project's, and take `SELECT` and `USAGE` away from every role no
               longer listed; then check that no unlisted role is left with a right
               another role passed on, and that every reader role exists, and drop the load's
               own staging and new tables an earlier run left
    compare    work out the code of the contract's column list and read the table's comment;
               the run rebuilds when the table is missing, its comment differs, there is no
               watermark file or it was saved for another place, or `--REBUILD true` was given
    read       list the dataset's date folders with the time each file was written: a rebuild
               reads them all, a normal run those holding a file written after the watermark.
               Each folder is read in the column layout it was written in and turned into the
               contract's current one, where that loses nothing
    write      a normal run: Spark writes the rows into `<table>__staging`, then one
               transaction deletes their dates from the table, inserts them and grants the
               readers. A rebuild: Spark writes every row into `<table>__new`, the load sets
               `NOT NULL` and the primary key, then one transaction drops the old table with
               `CASCADE`, renames the new one, names its key `<table>_pkey`, sets its comment
               and grants its readers
    grant      in a run that wrote nothing, make the schema's `USAGE` and the table's `SELECT`
               match `--READERS`
    clean_up   drop the staging table; read the keep list again, the one the latest apply
               wrote, and drop each table of the schema that carries a load's comment and
               isn't in it, with `CASCADE`
    watermark  save the time the run started, less 2 minutes, and the place written to

A deployment that deletes a load, or moves it to another place, first drops its table (`drop`,
through `runtime/drop_table.py`), since nothing could reach the table afterwards: CI runs that
script as a run of the load's own Glue job (`scripts/deploy_loads.py`). The drop leaves its time
and place in the watermark file, so a run its ETL job starts before Terraform has changed the
load ends without building the table again (`dropped_lately`).

Readers never see missing days. A run that fails in or before its write step leaves the table
as it was; a run that fails after it has already written the table, and dropped what a
rebuild's switch drops, but saves no watermark, so the next run loads the same folders again.
A reader taken off the list loses its access in the prepare step, so even a run that fails
later takes it away. Dropping a table waits at most `LOCK_TIMEOUT_SECONDS` for the queries
reading it, in up to `LOCK_ATTEMPTS` attempts `LOCK_PAUSE_SECONDS` apart; an attempt Postgres
ends to break a deadlock with a reader is tried again the same way. Before each drop the load
reads the views and materialized views `CASCADE` takes with it; the run record lists them, and
a run that dropped anything prints one `LOAD_DROPPED` line, which the dropped-objects alarm
matches.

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
from datetime import UTC, datetime, timedelta
from functools import reduce
from typing import Any, TypeVar

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ByteType,
    DataType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StructField,
    StructType,
)

from kpi_lakehouse.runtime.extract import (
    connection_options,
    cut_off,
    format_time,
    hadoop_file,
    parse_time,
    read_state,
    save_watermark,
    utc_now,
    write_state,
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
# Postgres's SQLSTATE for a database that doesn't exist.
NO_DATABASE = "3D000"
RETRIED_STATES = (LOCK_NOT_AVAILABLE, DEADLOCK_DETECTED)

# The grantee that stands for every role, which has no row of its own in `pg_roles`.
PUBLIC = "PUBLIC"

# Taken by every load before it creates its schema or changes the schema's rights, so two loads
# into the schema never do either at the same moment, which Postgres refuses: a duplicate key
# when both create it, "tuple concurrently updated" when both change its rights.
GRANTS_LOCK = "load grants on schema "

# A finished table's comment: the code of the contract's column list it was built from. The
# clean-up drops only tables carrying such a comment; a rebuild's switch drops the load's own
# table, whatever its comment.
COMMENT_PREFIX = "columns "
LOAD_COMMENT = re.compile(r"^columns [0-9a-f]{12}$")

# The line of a schema's comment that names the project and environment whose loads write it.
# Each project's keep lists hold its own tables only, so two projects in one schema would drop
# each other's.
STAMP_PREFIX = "loads of "
STAMP = re.compile(rf"^{STAMP_PREFIX}(.+)$", re.MULTILINE)

STAGING_SUFFIX = "__staging"
NEW_SUFFIX = "__new"
NEW_KEY_SUFFIX = "__new_pk"
KEY_SUFFIX = "_pkey"

# The line a run that dropped a table or a view prints, which the dropped-objects alarm matches.
DROPPED_PREFIX = "LOAD_DROPPED"

# `--READERS`' value for an empty readers list: Terraform writes it, so a readers argument left
# out or misspelt fails the run instead of reading as no readers. No reader role may take it.
NO_READERS = "none"

# The whole-number types, each with the most decimal digits its values hold, in widening order:
# a column whose type moves later in the list, or to a decimal with as many digits before its
# point, keeps every value it held.
WHOLE_NUMBER_DIGITS: tuple[tuple[type[DataType], int], ...] = (
    (ByteType, 3),
    (ShortType, 5),
    (IntegerType, 10),
    (LongType, 19),
)

# How long after a drop a run of the same place builds nothing, when no apply has written the
# keep list since: longer than the apply that follows a drop takes, and short enough that a
# deployment abandoned after the drop gets its table back with a later run.
DROP_HOLDS = timedelta(hours=1)

# How many dates an error about old folders names before it gives only their count.
DATES_NAMED = 5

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

    Every argument Terraform sets is required, so one left out of the job's definition, or
    misspelt there, fails the run before it starts, naming it; Glue's run ignores a name it
    doesn't declare. `--JOB_NAME` and `--JOB_RUN_ID`, which Glue sets, and `--environment`,
    which Terraform sets, go into the run record. `--READERS` is a list of names separated by
    commas, or `none`; `--KEEP_TABLES_PATH` is the schema's keep list, a file Terraform writes;
    `--PROJECT`, with `--environment`, is the mark the schema carries (`check_stamp`).

    `--REBUILD true` is given only to a run started for it, by hand: it fills the table again
    from every date folder.

    Args:
        argv: The arguments to read; the process's own when None.

    Returns:
        The parsed arguments; `--JOB_NAME` and `--JOB_RUN_ID` are None when not given.
    """
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--INPUT_PATH", type=str, required=True)
    parser.add_argument("--STATE_PATH", type=str, required=True)
    parser.add_argument("--DB_HOST", type=str, required=True)
    parser.add_argument("--DB_PORT", type=int, required=True)
    parser.add_argument("--DB_NAME", type=str, required=True)
    parser.add_argument("--DB_USER", type=str, required=True)
    parser.add_argument("--DB_SCHEMA", type=str, required=True)
    parser.add_argument("--READERS", type=str, required=True)
    parser.add_argument("--KEEP_TABLES_PATH", type=str, required=True)
    parser.add_argument("--PROJECT", type=str, required=True)
    parser.add_argument("--environment", type=str, required=True)
    parser.add_argument("--REBUILD", choices=("true", "false"), default="false")
    parser.add_argument("--JOB_NAME", type=str)
    parser.add_argument("--JOB_RUN_ID", type=str)
    return parser.parse_known_args(argv)[0]


def names(text: str) -> list[str]:
    """Read `--READERS` into the reader roles' names.

    Args:
        text: Names separated by commas, or `none` for no reader.

    Returns:
        The names, each once, sorted; none for `none`.

    Raises:
        ValueError: If the text names no role and isn't `none`, or names `none` beside other
            roles, so a list Terraform wrote wrongly never reads as no readers.
    """
    if text.strip() == NO_READERS:
        return []
    listed = sorted({name.strip() for name in text.split(",") if name.strip()})
    if not listed or NO_READERS in listed:
        raise ValueError(
            f"--READERS is {text!r}: it must name the reader roles, separated by commas, or "
            f"be {NO_READERS!r} for no reader."
        )
    return listed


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


def passed_on_sql(schema: str, table: str) -> str:
    """Build the query that lists the reading rights one role passed on to another.

    Only an admin can start this, by giving a reader its right `WITH GRANT OPTION`; the load
    never does. The load owns the schema and the table, so a right it gave names it as grantor.

    Args:
        schema: The schema.
        table: The table; one that doesn't exist yet has no rights.

    Returns:
        The SELECT statement, giving the role that passed the right on and the role it went to.
    """
    return f"""
        SELECT DISTINCT pg_get_userbyid(acl.grantor),
               CASE WHEN acl.grantee = 0 THEN {literal(PUBLIC)}
                    ELSE pg_get_userbyid(acl.grantee) END
        FROM (
            SELECT relacl AS rights, relowner AS owner
            FROM pg_class WHERE oid = {regclass(schema, table)}
            UNION ALL
            SELECT nspacl, nspowner FROM pg_namespace WHERE nspname = {literal(schema)}
        ) AS object, aclexplode(object.rights) AS acl
        WHERE acl.privilege_type IN ('SELECT', 'USAGE')
          AND acl.grantor <> object.owner
        ORDER BY 1, 2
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


def schema_comment_sql(schema: str) -> str:
    """Build the query that reads a schema's comment, which holds its stamp (`check_stamp`).

    Args:
        schema: The schema.

    Returns:
        The SELECT statement, giving one row: the comment, null without one or without the
        schema.
    """
    return f"SELECT obj_description(to_regnamespace({literal(ident(schema))}), 'pg_namespace')"


def grants_lock_sql(schema: str) -> str:
    """Build the statement that makes one load at a time create a schema or change its rights.

    Every load into a schema creates it when it is missing and makes its `USAGE` match the
    readers list. Postgres refuses a second `CREATE SCHEMA IF NOT EXISTS` while the first waits
    to commit, and a change to a schema's rights while another transaction's change does. The
    lock is Postgres's transaction-level advisory lock, let go when the transaction ends.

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


def dataset_exists(spark: SparkSession, input_path: str) -> bool:
    """Tell whether the dataset's folder exists.

    Args:
        spark: The active SparkSession.
        input_path: The dataset's folder, `--INPUT_PATH`.

    Returns:
        True when it exists.
    """
    file_system, base = hadoop_file(spark, input_path)
    return bool(file_system.exists(base))


def check_dataset(input_path: str, found: bool, table_found: bool, table: str) -> None:
    """Refuse a run whose dataset folder is missing while its table exists.

    A dataset no job has written yet gets an empty table. A missing folder behind a table that
    exists means one of two things: `--INPUT_PATH` is wrong, and a rebuild would replace the
    table with an empty one and drop its views; or an earlier load created the table empty, and
    no run of the ETL job has written the dataset since.

    Args:
        input_path: The dataset's folder, `--INPUT_PATH`.
        found: Whether the folder exists.
        table_found: Whether the load's table exists.
        table: The table, as `schema.table`, to name in the error.

    Raises:
        ValueError: If the folder is missing and the table exists.
    """
    if table_found and not found:
        raise ValueError(
            f"The dataset folder {input_path} doesn't exist, but the table {table} does. Either "
            "--INPUT_PATH is wrong, or an earlier load created the table before the ETL job had "
            "written the dataset; then run the ETL job first. The run stops before changing the "
            "table."
        )


def folder_layout(spark: SparkSession, input_path: str, column: str, day: str) -> StructType:
    """Read the column layout one date folder was written in, from all of its parquet files.

    An ETL job's run writes a folder whole, so it holds one layout: the contract's columns when
    that run wrote it. The footers of all its files are merged all the same, so a file put
    there by hand in another layout keeps its values: one that adds a column brings it into
    the layout, and one whose column types conflict with the others' fails the read. The date
    column is in the folder's name, not in its files, so it isn't part of the layout.

    Args:
        spark: The active SparkSession.
        input_path: The dataset's folder, `--INPUT_PATH`.
        column: The partition column the folders are named after.
        day: The folder's date, YYYY-MM-DD.

    Returns:
        The columns of the folder's files, merged, each nullable.
    """
    folder = f"{input_path.rstrip('/')}/{column}={day}"
    return spark.read.option("mergeSchema", "true").parquet(folder).schema


def same_columns(layout: StructType, schema: StructType) -> bool:
    """Tell whether a layout has exactly the schema's columns, by name, type and order.

    Args:
        layout: A folder's layout, from `folder_layout`.
        schema: The contract's columns, the date column left out.

    Returns:
        True when names and types agree, whatever each column's nullability.
    """
    return [(field.name, field.dataType) for field in layout.fields] == [
        (field.name, field.dataType) for field in schema.fields
    ]


def whole_number_digits(data_type: DataType) -> tuple[int, int] | None:
    """Give a whole-number type's place in the widening order and its digits.

    Args:
        data_type: A column's type.

    Returns:
        The type's place in `WHOLE_NUMBER_DIGITS` and its digits; None for any other type.
    """
    for place, (kind, digits) in enumerate(WHOLE_NUMBER_DIGITS):
        if isinstance(data_type, kind):
            return place, digits
    return None


def converts_exactly(old: DataType, new: DataType) -> bool:
    """Tell whether every value of one type converts to another unchanged.

    The conversions that keep every value: a whole number to a wider whole number, or to a
    decimal with as many digits before its point; a decimal to one with as many digits on
    either side of its point; a float to a double. Any other change may lose or alter a value.

    Args:
        old: The type a folder was written with.
        new: The contract's type now.

    Returns:
        True when the types are equal or the conversion keeps every value.
    """
    if old == new:
        return True
    whole_old, whole_new = whole_number_digits(old), whole_number_digits(new)
    if whole_old is not None and whole_new is not None:
        return whole_new[0] >= whole_old[0]
    if whole_old is not None and isinstance(new, DecimalType):
        return new.precision - new.scale >= whole_old[1]
    if isinstance(old, DecimalType) and isinstance(new, DecimalType):
        return new.scale >= old.scale and new.precision - new.scale >= old.precision - old.scale
    return isinstance(old, FloatType) and isinstance(new, DoubleType)


def named_dates(dates: list[str]) -> str:
    """Name a list of dates in an error, the first few and how many there are.

    Args:
        dates: The dates, sorted.

    Returns:
        E.g. "2026-01-01, 2026-01-02 (2 folders)".
    """
    shown = ", ".join(dates[:DATES_NAMED])
    more = ", ..." if len(dates) > DATES_NAMED else ""
    return f"{shown}{more} ({len(dates)} folder{'s' if len(dates) != 1 else ''})"


def conversion(layout: StructType, field: StructField, dates: list[str]) -> Column:
    """Build the column that turns a layout's values of one contract column into its own.

    A column the layout lacks is null, when the contract lets it be; a column of another type
    is converted, when that keeps every value.

    Args:
        layout: The layout the folders were written in.
        field: One column of the contract, other than the date column.
        dates: The folders written in the layout, to name in an error.

    Returns:
        The column, named and typed as the contract's.

    Raises:
        ValueError: If the layout lacks a column the contract makes required, or holds it in a
            type that doesn't convert exactly, naming the column and the folders.
    """
    old = {column.name: column.dataType for column in layout.fields}.get(field.name)
    if old is None:
        if not field.nullable:
            raise ValueError(
                f"The folders {named_dates(dates)} were written without the column "
                f"{field.name}, which the contract now makes required, so their rows can't be "
                "loaded. A loaded output's contract can't make a column required that its older "
                "folders lack: add the column with required: false, or put the contract back."
            )
        return F.lit(None).cast(field.dataType).alias(field.name)
    if not converts_exactly(old, field.dataType):
        raise ValueError(
            f"The folders {named_dates(dates)} were written with the column {field.name} as "
            f"{old.simpleString()}, which doesn't convert to the contract's "
            f"{field.dataType.simpleString()} without changing values, so their rows can't be "
            "loaded."
        )
    return F.col(field.name).cast(field.dataType).alias(field.name)


def read_rows(spark: SparkSession, load: Load, input_path: str, dates: list[str]) -> DataFrame:
    """Read the rows of the date folders, in the contract's columns and their order.

    A job rewrites only the folders of its run, so after a change to the contract's columns
    older folders keep the layout they were written in. The folders are read in groups of one
    layout, each in its own, then turned into the contract's: a column the contract no longer
    has is left out, a column it added is null, and a type it widened is converted, which
    keeps every value. The files are never changed. The ETL job's `write()` checked the rows
    against the contract, so they aren't checked again here.

    Args:
        spark: The active SparkSession.
        load: The load's table.
        input_path: The dataset's folder, `--INPUT_PATH`.
        dates: The folders' dates; none reads no rows.

    Returns:
        The rows, with the contract's columns.

    Raises:
        ValueError: If folders lack a column the contract makes required, or hold a column in
            a type that doesn't convert exactly, naming them (`conversion`).
    """
    if not dates:
        return spark.createDataFrame([], load.schema)
    date_field = load.schema[load.partition_column]
    columns = StructType(
        [field for field in load.schema.fields if field.name != load.partition_column]
    )
    groups: dict[str, tuple[StructType, list[str]]] = {}
    for day in dates:
        layout = folder_layout(spark, input_path, load.partition_column, day)
        groups.setdefault(layout.json(), (layout, []))[1].append(day)
    frames: list[DataFrame] = []
    for layout, days in groups.values():
        if same_columns(layout, columns):
            rows = create_pyspark_dataframe(
                spark, input_path, load.schema, "parquet", days, load.partition_column
            )
            frames.append(rows.select(*load.schema.fieldNames()))
            continue
        written = StructType([*layout.fields, date_field])
        rows = create_pyspark_dataframe(
            spark, input_path, written, "parquet", days, load.partition_column
        )
        converted = [
            F.col(field.name)
            if field.name == load.partition_column
            else conversion(layout, field, days)
            for field in load.schema.fields
        ]
        frames.append(rows.select(*converted))
    return reduce(DataFrame.unionByName, frames)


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


def schema_owner_sql(schema: str) -> str:
    """Build the query that gives a schema's owner and the login the load runs as.

    Args:
        schema: The schema.

    Returns:
        The SELECT statement, giving the owner (null when the schema doesn't exist) and the
        current login.
    """
    return (
        "SELECT pg_get_userbyid(namespace.nspowner), current_user "
        f"FROM (SELECT {literal(schema)} AS name) AS wanted "
        "LEFT JOIN pg_namespace AS namespace ON namespace.nspname = wanted.name"
    )


def check_schema_owner(schema: str, owner: str | None, login: str | None) -> None:
    """Refuse a schema another role owns, whose rights the load could not change.

    Postgres lets only a schema's owner grant or revoke `USAGE` on it, and answers anyone else
    with a warning, not an error, so the readers list would silently not hold. The load creates
    its schema itself, and so owns it.

    Args:
        schema: The schema.
        owner: Its owner, from `schema_owner_sql`.
        login: The load's login.

    Raises:
        ValueError: If the owner isn't the load's login, naming both.
    """
    if owner != login:
        raise ValueError(
            f"The schema {schema} is owned by {owner}, not by this load's login {login}, so the "
            "load can't make its rights match the readers list. A load creates its schema "
            "itself: give this environment another schema name in destination_servers.yaml, or, "
            f"if {owner} is the login its loads had before, the login and the schema together."
        )


def stamp(project: str, environment: str) -> str:
    """Write the line that marks a schema as one project's loads' in one environment.

    Args:
        project: The project's name, `--PROJECT`.
        environment: The environment, `--environment`.

    Returns:
        The line, e.g. "loads of kpi_lakehouse prod".
    """
    return f"{STAMP_PREFIX}{project} {environment}"


def check_stamp(schema: str, comment: str | None, own: str) -> str | None:
    """Refuse a schema another project's loads write, or say what comment marks it as this one's.

    A load drops every table of its schema that carries a load's comment and isn't in its own
    project's keep list, so in a schema two projects share, each would drop the other's tables
    with their views. One login may own both projects' schemas, so the owner doesn't tell.

    Args:
        schema: The schema.
        comment: Its comment, from `schema_comment_sql`.
        own: This load's `stamp`.

    Returns:
        The comment to set, any text it already held kept above the stamp; None when the
        schema carries the stamp already.

    Raises:
        ValueError: If the schema carries another project's or environment's stamp, naming it.
    """
    found = STAMP.search(comment or "")
    if found is None:
        return f"{comment}\n{own}" if comment else own
    if found[0] != own:
        raise ValueError(
            f"The schema {schema} belongs to the {found[0]}, and this load is one of the {own}. "
            "Each would drop the other's tables: give this environment a schema name of its own "
            "in destination_servers.yaml."
        )
    return None


def check_passed_on(
    passed_on: list[tuple[str | None, ...]], readers: list[str], schema: str
) -> None:
    """Refuse a reading right passed on from or to a role that isn't a listed reader.

    A load can take away only the rights it gave itself, so it can't make these match the
    readers list.

    Args:
        passed_on: The rights passed on, from `passed_on_sql`.
        readers: The reader roles, from `--READERS`.
        schema: The schema, to name in the error.

    Raises:
        ValueError: Naming who passed a right on to whom.
    """
    unlisted = [
        f"{giver} to {taker}"
        for giver, taker in passed_on
        if giver not in readers or taker not in readers
    ]
    if unlisted:
        raise ValueError(
            f"A right to read the schema {schema} or this load's table was passed on from one "
            f"role to another, and one of the two isn't a listed reader: {', '.join(unlisted)}. "
            "The load can't take that right away, so the readers list doesn't hold. Revoke it, "
            "with CASCADE, from the role the load itself gave it to, the first that passed it "
            "on, as the load's login or an admin; the next run gives every listed reader its "
            "rights again."
        )


def prepare(connection: Any, schema: str, load: Load, readers: list[str], own_stamp: str) -> None:
    """Create the schema if it is missing, check it, take away unlisted readers' rights.

    First, in one transaction under the schema's lock, so two loads into a new schema never
    create it at the same moment, which Postgres refuses: create the schema if it is missing,
    check the load's login owns it and no other project's loads write it, mark it as this
    project's, and take `SELECT` on the table and `USAGE` on the schema away from every role no
    longer listed. That commits before anything else is checked, so a
    run that fails later, on a reader role that doesn't exist yet included, still takes them
    away. Then check that no unlisted role is left with a right another role passed on, and
    that every reader role exists, and drop the load's own staging and new tables an earlier
    run left.

    Args:
        connection: The JDBC connection.
        schema: The schema, `--DB_SCHEMA`.
        load: The load's table.
        readers: The reader roles, from `--READERS`.
        own_stamp: The line that marks the schema as this project's, from `stamp`.

    Raises:
        ValueError: If another role owns the schema, or another project's loads write it, when
            nothing has changed; or if a right
            was passed on from or to an unlisted role, or a reader role doesn't exist in the
            database, naming each, when only the schema and the rights taken away have changed
            and nothing has been loaded.
    """
    with transaction(connection):
        execute(connection, grants_lock_sql(schema))
        execute(connection, f"CREATE SCHEMA IF NOT EXISTS {ident(schema)}")
        owner, login = query(connection, schema_owner_sql(schema))[0]
        check_schema_owner(schema, owner, login)
        schema_comment = query(connection, schema_comment_sql(schema))[0][0]
        stamped = check_stamp(schema, schema_comment, own_stamp)
        if stamped is not None:
            execute(connection, f"COMMENT ON SCHEMA {ident(schema)} IS {literal(stamped)}")
        revoke_unlisted(connection, schema, load.table, readers)
    check_passed_on(query(connection, passed_on_sql(schema, load.table)), readers, schema)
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


def revoke_unlisted(connection: Any, schema: str, table: str, readers: list[str]) -> None:
    """Take `SELECT` on the table and `USAGE` on the schema away from every role not listed.

    `PUBLIC`, every role, loses both too if an admin granted it either; the owner, the load's
    own login, is left alone. A table that doesn't exist yet has no rights to take. The
    schema's rights are changed under `grants_lock_sql`, held until the caller's transaction
    ends. A role that passed a right on is left out: Postgres refuses that REVOKE, which would
    undo the others with it. The prepare step then fails the run, naming it (`check_passed_on`).

    Args:
        connection: The JDBC connection, inside the caller's transaction.
        schema: The schema.
        table: The load's table.
        readers: The reader roles, from `--READERS`.
    """
    givers = {row[0] for row in query(connection, passed_on_sql(schema, table))}
    left_alone = {*readers, *givers}
    if table_exists(connection, schema, table):
        target = qualified(schema, table)
        holding = {row[0] for row in query(connection, table_readers_sql(schema, table))}
        for role in sorted(name for name in holding if name and name not in left_alone):
            execute(connection, f"REVOKE SELECT ON {target} FROM {grantee(role)}")
    execute(connection, grants_lock_sql(schema))
    holding = {row[0] for row in query(connection, schema_readers_sql(schema))}
    for role in sorted(name for name in holding if name and name not in left_alone):
        execute(connection, f"REVOKE USAGE ON SCHEMA {ident(schema)} FROM {grantee(role)}")


def grant_readers(connection: Any, schema: str, table: str, readers: list[str]) -> None:
    """Make the schema's `USAGE` and the table's `SELECT` match the readers list.

    Takes the rights away from every role no longer listed (`revoke_unlisted`), then grants
    them to every listed role that lacks them, under the schema's lock.

    Args:
        connection: The JDBC connection, inside the caller's transaction.
        schema: The schema.
        table: The load's table, which exists.
        readers: The reader roles, from `--READERS`.
    """
    revoke_unlisted(connection, schema, table, readers)
    target = qualified(schema, table)
    holding = {row[0] for row in query(connection, table_readers_sql(schema, table))}
    for role in readers:
        if role not in holding:
            execute(connection, f"GRANT SELECT ON {target} TO {ident(role)}")
    holding = {row[0] for row in query(connection, schema_readers_sql(schema))}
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
    spark: SparkSession,
    rows: DataFrame,
    args: argparse.Namespace,
    load: Load,
    readers: list[str],
) -> None:
    """Write a normal run's rows through the staging table into the table, in one transaction.

    Spark writes the rows into `<table>__staging`; then one transaction deletes from the table
    every date the staging table holds, inserts its rows and makes the rights match the
    readers list, so the rows and the rights commit together. A failure leaves the table as it
    was.

    Args:
        spark: The active SparkSession.
        rows: The rows of the folders read.
        args: The load's parsed arguments.
        load: The load's table.
        readers: The reader roles, from `--READERS`.
    """
    write_table(rows, args, load.table + STAGING_SUFFIX)
    with database(spark, args) as connection, transaction(connection):
        for sql in replace_dates_sql(args.DB_SCHEMA, load):
            execute(connection, sql)
        grant_readers(connection, args.DB_SCHEMA, load.table, readers)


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


def written_to(args: argparse.Namespace) -> dict[str, str]:
    """Name the place a load writes its table to, which its watermark file keeps.

    The watermark file is named after the dataset alone, so without the place, a table left in
    an earlier schema would count as up to date once its contract named that schema again.

    Args:
        args: The load's parsed arguments.

    Returns:
        The cluster's endpoint, the database and the schema.
    """
    return {"host": args.DB_HOST, "database": args.DB_NAME, "schema": args.DB_SCHEMA}


def table_watermark(state: dict[str, str] | None, place: dict[str, str]) -> datetime | None:
    """Read the watermark of the table in one place from the watermark file's fields.

    Args:
        state: The file's fields, from `read_state`.
        place: The place this run writes to, from `written_to`.

    Returns:
        The watermark, or None without a file, after a drop, or when it was saved for another
        place, so the run rebuilds. A file saved before the place was kept counts as this
        place's.
    """
    if state is None or any(state.get(name, value) != value for name, value in place.items()):
        return None
    return parse_time(state["watermark"]) if "watermark" in state else None


def dropped_lately(spark: SparkSession, args: argparse.Namespace, now: datetime) -> bool:
    """Tell whether a deployment has just dropped this run's table and hasn't changed the load yet.

    Until Terraform deletes or moves the load, its ETL job can still start it, and it would
    build the table again in the old place, where nothing would ever drop it. An apply that
    adds the table to the schema or takes it out writes the keep list, so a keep list written
    after the drop means the deployment got there: the run is the load's as it is now.

    Args:
        spark: The active SparkSession.
        args: The load's parsed arguments.
        now: When this run started.

    Returns:
        True when the table was dropped here less than `DROP_HOLDS` ago and the keep list is
        older than the drop.
    """
    state = read_state(spark, args.STATE_PATH)
    if state is None or "dropped" not in state:
        return False
    if any(state.get(name) != value for name, value in written_to(args).items()):
        return False
    dropped = parse_time(state["dropped"])
    if now - dropped >= DROP_HOLDS:
        return False
    file_system, path = hadoop_file(spark, args.KEEP_TABLES_PATH)
    written = file_system.getFileStatus(path).getModificationTime() / 1000
    return datetime.fromtimestamp(written, UTC) <= dropped


def parse_drop_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the arguments of a run that drops a load's table.

    The run is one of the load's own Glue job, so Terraform's arguments name the database; CI
    adds the table, the contract and the project, so a job deployed before any of them was an
    argument is dropped all the same.

    Args:
        argv: The arguments to read; the process's own when None.

    Returns:
        The parsed arguments; `--JOB_NAME` and `--JOB_RUN_ID` are None when not given.
    """
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--STATE_PATH", type=str, required=True)
    parser.add_argument("--DB_HOST", type=str, required=True)
    parser.add_argument("--DB_PORT", type=int, required=True)
    parser.add_argument("--DB_NAME", type=str, required=True)
    parser.add_argument("--DB_USER", type=str, required=True)
    parser.add_argument("--DB_SCHEMA", type=str, required=True)
    parser.add_argument("--TABLE", type=str, required=True)
    parser.add_argument("--CONTRACT", type=str, required=True)
    parser.add_argument("--PROJECT", type=str, required=True)
    parser.add_argument("--environment", type=str, required=True)
    parser.add_argument("--JOB_NAME", type=str)
    parser.add_argument("--JOB_RUN_ID", type=str)
    return parser.parse_known_args(argv)[0]


def drop_built_table(spark: SparkSession, args: argparse.Namespace) -> list[str] | None:
    """Drop a load's table, with the staging and new tables a failed run may have left.

    Only a table carrying a load's comment is dropped, as in the clean-up. A table already gone,
    or a schema that never existed, is no error, so a deployment that stopped after the drop can
    be run again. Nor is a database that doesn't exist, or a schema another project's loads
    write: every run of this load failed there before it built anything, and a drop that failed
    too would stop the very deployment that corrects the name.

    Args:
        spark: The active SparkSession.
        args: The run's arguments, from `parse_drop_arguments`.

    Returns:
        The views dropped with the table, as `schema.view`; None when there was no such table.
    """
    schema, table = args.DB_SCHEMA, args.TABLE
    own = stamp(args.PROJECT, args.environment)

    def attempt() -> list[str] | None:
        with database(spark, args) as connection, transaction(connection):
            execute(connection, lock_timeout_sql())
            schema_comment = query(connection, schema_comment_sql(schema))[0][0]
            found = STAMP.search(schema_comment or "")
            if found is not None and found[0] != own:
                print(f"Nothing to drop: the schema {schema} belongs to the {found[0]}.")
                return None
            comments = {str(row[0]): row[1] for row in query(connection, schema_tables_sql(schema))}
            views = None
            if LOAD_COMMENT.match(comments.get(table) or ""):
                views = drop_table(connection, schema, table)
            for suffix in (STAGING_SUFFIX, NEW_SUFFIX):
                if table + suffix in comments:
                    execute(connection, f"DROP TABLE {qualified(schema, table + suffix)}")
            return views

    try:
        return with_lock_retries(attempt)
    except Exception as error:
        if sql_state(error) != NO_DATABASE:
            raise
        print(f"Nothing to drop: the database {args.DB_NAME} doesn't exist.")
        return None


def drop_where_loaded(spark: SparkSession, args: argparse.Namespace) -> list[str] | None:
    """Drop a load's table, or accept that it can't be dropped where no load ever finished.

    A load whose login or schema was never right fails in every run, and so does its drop. The
    deployment that takes such a load away, or puts it right, must not wait for a drop that can
    never succeed. A load that has finished here saved its watermark, so then a failed drop is
    an error, as is one that waited in vain for a table's readers: that table is there.

    Args:
        spark: The active SparkSession.
        args: The run's arguments, from `parse_drop_arguments`.

    Returns:
        What `drop_built_table` returns; None when the drop failed and nothing was ever loaded.
    """
    finished = table_watermark(read_state(spark, args.STATE_PATH), written_to(args)) is not None
    try:
        return drop_built_table(spark, args)
    except Exception as error:
        if finished or is_lock_conflict(error):
            raise
        print(
            f"The drop failed, but no load ever finished in {args.DB_NAME}.{args.DB_SCHEMA}, so "
            f"there is no table to drop: {error}"
        )
        return None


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
    the table, and the tables and views it dropped. A run started between a deployment's drop
    of its table and the change that follows ends at once, with `skipped_after_drop` there
    (`dropped_lately`), unless it was given `--REBUILD true`.

    Args:
        load: The load's table, from its entry script.

    Raises:
        ValueError: If `--READERS` names no role and isn't `none`, before the run record
            opens; or, inside it, if the keep list is missing, unreadable or leaves out the
            load's own table, another role owns the schema, another project's loads write it, a
            right was passed on from or to
            an unlisted role, a reader role doesn't exist, the dataset folder is missing while
            the table exists, or folders can't be turned into the contract's columns.
    """
    args = parse_arguments()
    readers = names(args.READERS)
    started = utc_now()
    schema = args.DB_SCHEMA
    own_stamp = stamp(args.PROJECT, args.environment)
    dropped_tables: list[str] = []
    dropped_views: list[str] = []
    with job_run(f"load-{load.contract}", args, {}) as record:
        record.metrics.update(tables_dropped=dropped_tables, views_dropped=dropped_views)
        try:
            with phase(record, "connect"):
                spark = spark_session()
                # Signed only so that a login that can't be signed fails in this step: each later
                # step that connects signs its own, since a token is valid for 15 minutes.
                connection_options(args)
            if args.REBUILD != "true" and dropped_lately(spark, args, started):
                record.metrics["skipped_after_drop"] = True
                return
            with phase(record, "prepare"):
                keep = read_keep(spark, args.KEEP_TABLES_PATH)
                check_keep(load, keep, args.KEEP_TABLES_PATH)
                with database(spark, args) as connection:
                    prepare(connection, schema, load, readers, own_stamp)
            with phase(record, "compare"):
                with database(spark, args) as connection:
                    comment = query(connection, comment_sql(schema, load.table))[0][0]
                    table_found = table_exists(connection, schema, load.table)
                watermark = table_watermark(read_state(spark, args.STATE_PATH), written_to(args))
                rebuild = (
                    args.REBUILD == "true"
                    or comment != table_comment(load.schema)
                    or watermark is None
                )
            record.metrics["rebuilt"] = rebuild
            with phase(record, "read"):
                found = dataset_exists(spark, args.INPUT_PATH)
                check_dataset(args.INPUT_PATH, found, table_found, f"{schema}.{load.table}")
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
                        replace_dates(spark, rows, args, load, readers)
            finally:
                rows.unpersist()
            record.metrics["rows_loaded"] = count
            record.metrics["dates_loaded"] = dates
            if not rebuild and not dates:
                with (
                    phase(record, "grant"),
                    database(spark, args) as connection,
                    transaction(connection),
                ):
                    grant_readers(connection, schema, load.table, readers)
            with phase(record, "clean_up"):
                clean_up(spark, args, load, dropped_tables, dropped_views)
            with phase(record, "watermark"):
                save_watermark(spark, args.STATE_PATH, cut_off(started), written_to(args))
        finally:
            if dropped_tables or dropped_views:
                job_name = args.JOB_NAME or f"load-{load.contract}"
                print(dropped_line(job_name, dropped_tables, dropped_views), flush=True)


def drop() -> None:
    """Run the drop of one load's table, before Terraform deletes the load or moves it.

    Its run record is the load's, `load-<contract>`, with the table and the views dropped in
    `metrics`, and it prints the `LOAD_DROPPED` line as any run that drops something does. It
    then leaves its time and place in the watermark file, for `dropped_lately`.
    """
    args = parse_drop_arguments()
    dropped_tables: list[str] = []
    dropped_views: list[str] = []
    job_name = f"load-{args.CONTRACT}"
    with job_run(job_name, args, {}) as record:
        record.metrics.update(tables_dropped=dropped_tables, views_dropped=dropped_views)
        spark = spark_session()
        with phase(record, "drop"):
            views = drop_where_loaded(spark, args)
            note = {"dropped": format_time(utc_now()), **written_to(args)}
            write_state(spark, args.STATE_PATH, note)
        if views is not None:
            dropped_tables.append(f"{args.DB_SCHEMA}.{args.TABLE}")
            dropped_views += views
            print(dropped_line(args.JOB_NAME or job_name, dropped_tables, views), flush=True)
