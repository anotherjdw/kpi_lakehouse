"""The extract of one database table into the raw layer: a Glue job per source contract.

Every extract runs this module, started by its entry script under `extracts/`, which holds the
values of its contract and imports its StructType. A run reads the table over JDBC, checks every
row against the contract, and writes the rows as JSON Lines into the contract's folder in the raw
bucket. How it reads is the contract's `readMode`:

    incremental  the rows whose `changedColumn` is after the watermark and up to the cut-off, 2
                 minutes before the run started; each row goes into the folder of its
                 `partitionColumn`'s date, as a new file beside the files already there. The
                 cut-off is then saved as the watermark, where the next run starts.
    snapshot     every row, into the folder of yesterday's date in UTC, replacing its files
    full         every row, into the dataset's folder, replacing its files

A re-import is an incremental extract started with `--START_DATE` and `--END_DATE`: it reads
every row whose `partitionColumn` falls on a date from the first to the last, replaces the files
of each date folder it has rows for, leaves a date without rows as it is, and leaves the
watermark alone.

A folder's files are replaced only after every row passed the check: its files are listed, the
new file is written, then the listed files are deleted. A run that fails between the write and
the deletion leaves the old files beside the new ones; running it again replaces both. A run that
reads no rows writes no file and deletes none.

The run record is the ETL jobs' (`runtime/job_settings.py`), with the job named
`extract-<contract>`. An extract is given no `--ALERT_TOPIC_ARN`: it runs in the database's
network, which may not reach SNS or Glue's API, so its alarms count its run records instead.
"""

import argparse
import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from kpi_lakehouse.runtime.job_settings import job_run, phase
from kpi_lakehouse.utils.dataframes import validate_pyspark_dataframe, write_pyspark_dataframe
from kpi_lakehouse.utils.python import generate_backfill_date_range
from kpi_lakehouse.utils.spark import spark_session

# How far before the run's start an incremental run reads: a row still being committed when the
# run starts, with an earlier time in its changed column, is read by the next run instead.
CUT_OFF_LAG = timedelta(minutes=2)

# Where an incremental extract starts with no watermark and no `startAfter`: the whole table.
FIRST_START = datetime(1970, 1, 1, tzinfo=UTC)

JDBC_DRIVER = "org.postgresql.Driver"

# How long the driver waits to open a connection, in seconds. Aurora Serverless v2 pauses a
# cluster with no connections and resumes it on the next one, which takes about 15 seconds, and
# a resuming cluster answers the driver's first message, its request for TLS, only once it runs.
# The driver waits for that answer `sslResponseTimeout` (5 seconds by default), and never longer
# than `connectTimeout` (10 seconds by default), so both are raised.
CONNECT_TIMEOUT_SECONDS = 60

# The root certificate of the certificate authority the shop's cluster uses, `rds-ca-rsa2048-g1`
# ("Amazon RDS eu-central-1 Root CA RSA2048 G1"), copied from AWS's bundle of RDS root
# certificates (global-bundle.pem). The connection accepts only a server whose certificate leads
# back to it.
RDS_ROOT_CERTIFICATE = """\
-----BEGIN CERTIFICATE-----
MIIEBTCCAu2gAwIBAgIRAO8bekN7rUReuNPG8pSTKtEwDQYJKoZIhvcNAQELBQAw
gZoxCzAJBgNVBAYTAlVTMSIwIAYDVQQKDBlBbWF6b24gV2ViIFNlcnZpY2VzLCBJ
bmMuMRMwEQYDVQQLDApBbWF6b24gUkRTMQswCQYDVQQIDAJXQTEzMDEGA1UEAwwq
QW1hem9uIFJEUyBldS1jZW50cmFsLTEgUm9vdCBDQSBSU0EyMDQ4IEcxMRAwDgYD
VQQHDAdTZWF0dGxlMCAXDTIxMDUyMTIyMjM0N1oYDzIwNjEwNTIxMjMyMzQ3WjCB
mjELMAkGA1UEBhMCVVMxIjAgBgNVBAoMGUFtYXpvbiBXZWIgU2VydmljZXMsIElu
Yy4xEzARBgNVBAsMCkFtYXpvbiBSRFMxCzAJBgNVBAgMAldBMTMwMQYDVQQDDCpB
bWF6b24gUkRTIGV1LWNlbnRyYWwtMSBSb290IENBIFJTQTIwNDggRzExEDAOBgNV
BAcMB1NlYXR0bGUwggEiMA0GCSqGSIb3DQEBAQUAA4IBDwAwggEKAoIBAQCTTYds
Tray+Q9VA5j5jTh5TunHKFQzn68ZbOzdqaoi/Rq4ohfC0xdLrxCpfqn2TGDHN6Zi
2qGK1tWJZEd1H0trhzd9d1CtGK+3cjabUmz/TjSW/qBar7e9MA67/iJ74Gc+Ww43
A0xPNIWcL4aLrHaLm7sHgAO2UCKsrBUpxErOAACERScVYwPAfu79xeFcX7DmcX+e
lIqY16pQAvK2RIzrekSYfLFxwFq2hnlgKHaVgZ3keKP+nmXcXmRSHQYUUr72oYNZ
HcNYl2+gxCc9ccPEHM7xncVEKmb5cWEWvVoaysgQ+osi5f5aQdzgC2X2g2daKbyA
XL/z5FM9GHpS5BJjAgMBAAGjQjBAMA8GA1UdEwEB/wQFMAMBAf8wHQYDVR0OBBYE
FBDAiJ7Py9/A9etNa/ebOnx5l5MGMA4GA1UdDwEB/wQEAwIBhjANBgkqhkiG9w0B
AQsFAAOCAQEALMh/+81fFPdJV/RrJUeoUvFCGMp8iaANu97NpeJyKitNOv7RoeVP
WjivS0KcCqZaDBs+p6IZ0sLI5ZH098LDzzytcfZg0PsGqUAb8a0MiU/LfgDCI9Ee
jsOiwaFB8k0tfUJK32NPcIoQYApTMT2e26lPzYORSkfuntme2PTHUnuC7ikiQrZk
P+SZjWgRuMcp09JfRXyAYWIuix4Gy0eZ4rpRuaTK6mjAb1/LYoNK/iZ/gTeIqrNt
l70OWRsWW8jEmSyNTIubGK/gGGyfuZGSyqoRX6OKHESkP6SSulbIZHyJ5VZkgtXo
2XvyRyJ7w5pFyoofrL3Wv0UF8yt/GDszmg==
-----END CERTIFICATE-----
"""


@dataclass(frozen=True)
class Table:
    """One source contract's table, as its extract reads and writes it.

    Attributes:
        contract: The contract's name, e.g. "orders_raw"; the job is named
            `extract-<contract>`.
        table: The table read, the contract's `physicalName`, which also names its folder.
        schema: The contract's StructType, whose fields' metadata holds the contract's rules.
        read_mode: The contract's `readMode`: incremental, snapshot or full.
        partitioned_column: The contract's `partitioned` column, the date the folders are named
            after; None for a full table.
        changed_column: An incremental table's `changedColumn`: when a row was last written.
        partition_column: An incremental table's `partitionColumn`: the column whose date, in
            UTC, fills `partitioned_column`.
        start_after: An incremental table's `startAfter`: where its first run starts, a UTC time
            ending in Z; None to start with the whole table.
    """

    contract: str
    table: str
    schema: StructType
    read_mode: str
    partitioned_column: str | None = None
    changed_column: str | None = None
    partition_column: str | None = None
    start_after: str | None = None


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse an extract's Glue arguments, the same for every extract, ignoring Glue's own.

    Terraform sets the paths and the database's; `--START_DATE` and `--END_DATE` are given only
    to a re-import; `--JOB_NAME`, `--JOB_RUN_ID` and `--environment` go into the run record.

    Args:
        argv: The arguments to read; the process's own when None.

    Returns:
        The parsed arguments; one not given is None.
    """
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--OUTPUT_PATH", type=str)
    parser.add_argument("--STATE_PATH", type=str)
    parser.add_argument("--DB_HOST", type=str)
    parser.add_argument("--DB_PORT", type=int)
    parser.add_argument("--DB_NAME", type=str)
    parser.add_argument("--DB_USER", type=str)
    parser.add_argument("--START_DATE", type=str)
    parser.add_argument("--END_DATE", type=str)
    parser.add_argument("--JOB_NAME", type=str)
    parser.add_argument("--JOB_RUN_ID", type=str)
    parser.add_argument("--environment", type=str)
    return parser.parse_known_args(argv)[0]


def utc_now() -> datetime:
    """Return the current time in UTC, which a run's cut-off and snapshot date count from."""
    return datetime.now(UTC)


def reimport_dates(table: Table, start_date: str | None, end_date: str | None) -> list[str]:
    """List the dates a re-import replaces, so that only an incremental table is re-imported.

    Args:
        table: The extract's table.
        start_date: `--START_DATE`, the first day, as YYYY-MM-DD; None or empty when not given.
        end_date: `--END_DATE`, the last day, as YYYY-MM-DD; None or empty when not given.

    Returns:
        Every day from the first to the last, as YYYY-MM-DD; empty for an ordinary run, given
        neither date.

    Raises:
        ValueError: If the table isn't incremental, if only one date is given, or if the dates
            aren't a range of days up to today (see `generate_backfill_date_range`).
    """
    if not start_date and not end_date:
        return []
    if table.read_mode != "incremental":
        raise ValueError(
            f"{table.contract} is read as {table.read_mode} and can't be re-imported: its "
            "database holds only each row's current state. Start it without --START_DATE "
            "and --END_DATE."
        )
    if not (start_date and end_date):
        raise ValueError("A re-import needs both --START_DATE and --END_DATE.")
    return generate_backfill_date_range(start_date, end_date)


def cut_off(started: datetime) -> datetime:
    """Return the latest change an incremental run reads: `CUT_OFF_LAG` before it started.

    Args:
        started: When the run started.

    Returns:
        The cut-off, which becomes the next watermark.
    """
    return started - CUT_OFF_LAG


def snapshot_date(started: datetime) -> date:
    """Return the date a snapshot run's rows are filed under: the day before the run, in UTC.

    Args:
        started: When the run started.

    Returns:
        Yesterday's date in UTC.
    """
    return (started.astimezone(UTC) - timedelta(days=1)).date()


def format_time(moment: datetime) -> str:
    """Write a time as the watermark file holds it: in UTC, to the microsecond, ending in Z.

    Args:
        moment: A time with a time zone.

    Returns:
        The time, e.g. "2026-12-15T00:28:00.123456Z".
    """
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_time(text: str) -> datetime:
    """Read a time from the watermark file or a contract's `startAfter`.

    Args:
        text: A time with its time zone, e.g. "2026-12-15T00:28:00.123456Z".

    Returns:
        The time, in UTC.

    Raises:
        ValueError: If the text isn't an ISO time, or names no time zone.
    """
    moment = datetime.fromisoformat(text)
    if moment.tzinfo is None:
        raise ValueError(f"The time {text!r} names no time zone; write it in UTC, ending in Z.")
    return moment.astimezone(UTC)


def start_time(watermark: datetime | None, start_after: str | None) -> datetime:
    """Return where an incremental run starts reading, so no row is read twice or skipped.

    Args:
        watermark: The saved watermark; None before the extract's first run.
        start_after: The contract's `startAfter`, used only while there is no watermark.

    Returns:
        The watermark, else `startAfter`, else 1970-01-01, which reads the whole table.
    """
    if watermark is not None:
        return watermark
    if start_after is not None:
        return parse_time(start_after)
    return FIRST_START


def sql_time(moment: datetime) -> str:
    """Write a time as an SQL timestamp literal, in UTC, to the microsecond.

    Args:
        moment: A time with a time zone.

    Returns:
        The literal, e.g. "TIMESTAMP '2026-12-15 00:28:00.123456'".
    """
    return f"TIMESTAMP '{moment.astimezone(UTC):%Y-%m-%d %H:%M:%S.%f}'"


def select_rows(table: Table, where: str = "") -> str:
    """Build the query that reads the table's rows as the contract describes them.

    The query lists the contract's columns, without the partitioned column. An incremental
    table gets that column from its `partitionColumn`, cast to a date; a snapshot run adds it
    after the read. The changed column is read only where the condition names it.

    Args:
        table: The extract's table.
        where: The condition rows must meet, from `changed_between` or `dated_between`; empty
            to read every row.

    Returns:
        The SELECT statement.
    """
    columns = [name for name in table.schema.fieldNames() if name != table.partitioned_column]
    if table.read_mode == "incremental":
        columns.append(f"CAST({table.partition_column} AS date) AS {table.partitioned_column}")
    query = f"SELECT {', '.join(columns)} FROM {table.table}"
    return f"{query} WHERE {where}" if where else query


def changed_between(table: Table, after: datetime, up_to: datetime) -> str:
    """Build the condition of an ordinary incremental run: the rows changed since the last run.

    Args:
        table: The extract's table, whose `changed_column` is compared.
        after: Where the run starts: a row changed exactly then was read by the run before.
        up_to: The run's cut-off: a row changed exactly then is read now.

    Returns:
        The condition, for `select_rows`.
    """
    column = table.changed_column
    return f"{column} > {sql_time(after)} AND {column} <= {sql_time(up_to)}"


def dated_between(table: Table, first: str, last: str) -> str:
    """Build the condition of a re-import: the rows whose partition column falls in the dates.

    Args:
        table: The extract's table, whose `partition_column` is compared.
        first: The first day, as YYYY-MM-DD.
        last: The last day, as YYYY-MM-DD.

    Returns:
        The condition, for `select_rows`.
    """
    return f"CAST({table.partition_column} AS date) BETWEEN DATE '{first}' AND DATE '{last}'"


def run_query(
    spark: SparkSession, table: Table, state_path: str, dates: list[str], started: datetime
) -> tuple[str, datetime | None]:
    """Build the query of this run, and of an ordinary incremental run the watermark it saves.

    Args:
        spark: The active SparkSession, to read the watermark file with.
        table: The extract's table.
        state_path: Where the table's watermark file is, `--STATE_PATH`.
        dates: The re-import's dates; empty for an ordinary run.
        started: When the run started.

    Returns:
        The query, and the run's cut-off for an ordinary incremental run, else None.
    """
    if dates:
        return select_rows(table, dated_between(table, dates[0], dates[-1])), None
    if table.read_mode == "incremental":
        after = start_time(read_watermark(spark, state_path), table.start_after)
        up_to = cut_off(started)
        return select_rows(table, changed_between(table, after, up_to)), up_to
    return select_rows(table), None


def login_token(host: str, port: int, user: str) -> str:
    """Sign a login token from the job's role, the password of a user that logs in with IAM.

    The token is signed where the job runs, so no secret is stored or fetched. It is valid for
    15 minutes, long enough to open the run's connections.

    Args:
        host: The database's address.
        port: The database's port.
        user: The database user, one that logs in with IAM.

    Returns:
        The token.
    """
    import boto3

    token: str = boto3.client("rds").generate_db_auth_token(
        DBHostname=host, Port=port, DBUsername=user
    )
    return token


def tls_options() -> dict[str, str]:
    """Build the JDBC options that encrypt the connection and check the server's certificate.

    The certificate must lead back to `RDS_ROOT_CERTIFICATE` and name the host connected to.
    It is passed as text, since the rows are read on a worker that holds no certificate file.

    Returns:
        The options, for `connection_options`.
    """
    return {
        "sslmode": "verify-full",
        "sslfactory": "org.postgresql.ssl.SingleCertValidatingFactory",
        "sslfactoryarg": RDS_ROOT_CERTIFICATE,
    }


def connection_options(args: argparse.Namespace) -> dict[str, str]:
    """Build the JDBC options of the run's connection: the database, the login, TLS, the wait.

    Args:
        args: The extract's parsed arguments, whose `DB_*` values name the database and user.

    Returns:
        The options, for `read_rows`.
    """
    return {
        "url": f"jdbc:postgresql://{args.DB_HOST}:{args.DB_PORT}/{args.DB_NAME}",
        "driver": JDBC_DRIVER,
        "user": args.DB_USER,
        "password": login_token(args.DB_HOST, args.DB_PORT, args.DB_USER),
        "connectTimeout": str(CONNECT_TIMEOUT_SECONDS),
        "sslResponseTimeout": str(CONNECT_TIMEOUT_SECONDS * 1000),
        **tls_options(),
    }


def read_rows(
    spark: SparkSession,
    options: dict[str, str],
    query: str,
    table: Table,
    started: datetime,
) -> DataFrame:
    """Read the query's rows from the database, with a snapshot's date added.

    Spark reads lazily: the database is queried when the rows are first used.

    Args:
        spark: The active SparkSession.
        options: The connection's JDBC options.
        query: The SELECT from `run_query`.
        table: The extract's table.
        started: When the run started, for a snapshot's date.

    Returns:
        The rows, with the contract's columns.
    """
    rows = spark.read.format("jdbc").options(**options).option("query", query).load()
    if table.read_mode == "snapshot":
        rows = rows.withColumn(str(table.partitioned_column), F.lit(snapshot_date(started)))
    return rows


def hadoop_file(spark: SparkSession, path: str) -> tuple[Any, Any]:
    """Return the Hadoop file system and path for a location: S3 in Glue, a folder in tests.

    The same file system Spark reads and writes with, so it needs no other client or role.
    The loads (`runtime/load.py`) list their datasets' folders and keep their watermark
    files with it too.

    Args:
        spark: The active SparkSession, to reach the Hadoop configuration.
        path: The location, e.g. s3://bucket/_extract_state/orders.json.

    Returns:
        The file system and the Hadoop path.
    """
    jvm = spark._jvm
    # Set whenever the session runs on a JVM, which every session here does.
    assert jvm is not None
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    return hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration()), hadoop_path


def read_state(spark: SparkSession, state_path: str) -> dict[str, str] | None:
    """Read what the last run saved in its watermark file.

    Args:
        spark: The active SparkSession.
        state_path: The watermark file, `--STATE_PATH`.

    Returns:
        The file's fields, `watermark` and any others `save_watermark` was given, or None when
        there is no file yet.
    """
    file_system, path = hadoop_file(spark, state_path)
    if not file_system.exists(path):
        return None
    jvm = spark._jvm
    assert jvm is not None
    stream = file_system.open(path)
    try:
        text: str = jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
    finally:
        stream.close()
    state: dict[str, str] = json.loads(text)
    return state


def read_watermark(spark: SparkSession, state_path: str) -> datetime | None:
    """Read the time up to which the table's last incremental run read.

    Args:
        spark: The active SparkSession.
        state_path: The watermark file, `--STATE_PATH`.

    Returns:
        The watermark, or None when there is no file yet.
    """
    state = read_state(spark, state_path)
    return None if state is None else parse_time(state["watermark"])


def save_watermark(
    spark: SparkSession,
    state_path: str,
    watermark: datetime,
    others: Mapping[str, str] | None = None,
) -> None:
    """Save the time up to which this run read, replacing the file, so the next run starts there.

    Args:
        spark: The active SparkSession.
        state_path: The watermark file, `--STATE_PATH`.
        watermark: The run's cut-off.
        others: Fields to keep beside it: a load's name the place it wrote to.
    """
    write_state(spark, state_path, {"watermark": format_time(watermark), **(others or {})})


def write_state(spark: SparkSession, state_path: str, fields: Mapping[str, str]) -> None:
    """Replace the watermark file with these fields, which `read_state` reads back.

    Args:
        spark: The active SparkSession.
        state_path: The watermark file, `--STATE_PATH`.
        fields: Everything the file then holds.
    """
    file_system, path = hadoop_file(spark, state_path)
    stream = file_system.create(path, True)
    try:
        stream.write((json.dumps(dict(fields)) + "\n").encode("utf-8"))
    finally:
        stream.close()


def list_data_files(spark: SparkSession, folder: str) -> list[str]:
    """List the data files directly in a folder, the files Spark reads there.

    Names starting with `_` or `.`, such as Spark's `_SUCCESS`, are left out, as Spark leaves
    them out of a read; so are subfolders.

    Args:
        spark: The active SparkSession.
        folder: The folder, e.g. s3://bucket/orders/export_date=2026-11-02.

    Returns:
        The files' paths, sorted; empty when the folder doesn't exist.
    """
    file_system, path = hadoop_file(spark, folder)
    if not file_system.exists(path):
        return []
    return sorted(
        status.getPath().toString()
        for status in file_system.listStatus(path)
        if status.isFile() and not status.getPath().getName().startswith(("_", "."))
    )


def delete_files(spark: SparkSession, paths: list[str]) -> None:
    """Delete files, the last step of replacing a folder's files.

    Args:
        spark: The active SparkSession.
        paths: The files' paths, from `list_data_files`.
    """
    for each in paths:
        file_system, path = hadoop_file(spark, each)
        file_system.delete(path, False)


def replace_files(
    spark: SparkSession, rows: DataFrame, output_path: str, table: Table, dates: list[str]
) -> None:
    """Replace the files of the folders the rows go into: list them, write, then delete them.

    Args:
        spark: The active SparkSession.
        rows: The checked rows.
        output_path: The dataset's folder, `--OUTPUT_PATH`.
        table: The extract's table.
        dates: The dates the rows fall on, whose folders are replaced; for a table with no
            partitioned column, the dataset's own folder is.
    """
    base = output_path.rstrip("/")
    column = table.partitioned_column
    folders = [f"{base}/{column}={day}" for day in dates] if column else [base]
    old_files = [path for folder in folders for path in list_data_files(spark, folder)]
    write_pyspark_dataframe(rows, output_path, "jsonl", column, mode="append", schema=table.schema)
    delete_files(spark, old_files)


def write_rows(
    spark: SparkSession, rows: DataFrame, output_path: str, table: Table, dates: list[str]
) -> list[str]:
    """Write the checked rows: added beside the files there, or replacing a folder's files.

    An ordinary incremental run adds a file to each date folder; a snapshot run, a full run and
    a re-import replace the files of the folders they write.

    Args:
        spark: The active SparkSession.
        rows: The checked rows; at least one.
        output_path: The dataset's folder, `--OUTPUT_PATH`.
        table: The extract's table.
        dates: The re-import's dates; empty for an ordinary run.

    Returns:
        The dates of the folders written, as YYYY-MM-DD; empty for a full table.
    """
    column = table.partitioned_column
    written = (
        sorted(str(row[0]) for row in rows.select(column).distinct().collect()) if column else []
    )
    if table.read_mode == "incremental" and not dates:
        write_pyspark_dataframe(
            rows, output_path, "jsonl", column, mode="append", schema=table.schema
        )
    else:
        replace_files(spark, rows, output_path, table, written)
    return written


def run(table: Table) -> None:
    """Run one extract: read the table, check every row, write the rows, then save the watermark.

    The rows are read once and kept (`persist`), so the rows written are the rows checked.
    A failed check fails the run before anything is written, leaving the watermark where it
    was, so the next run reads the same rows again. The run record's `metrics` gets the rows
    written, the date folders written and, for a re-import, the dates left as they were.

    Args:
        table: The extract's table, from its entry script.

    Raises:
        ValueError: If the dates given can't be re-imported (see `reimport_dates`), or if a
            row breaks the contract (see `validate_pyspark_dataframe`).
    """
    args = parse_arguments()
    dates = reimport_dates(table, args.START_DATE, args.END_DATE)
    started = utc_now()
    processing_dates = {table.table: dates} if dates else {}
    with job_run(f"extract-{table.contract}", args, processing_dates) as record:
        with phase(record, "connect"):
            spark = spark_session()
            options = connection_options(args)
        with phase(record, "read"):
            query, up_to = run_query(spark, table, args.STATE_PATH, dates, started)
            rows = read_rows(spark, options, query, table, started).persist()
            count = rows.count()
        try:
            with phase(record, "check"):
                validate_pyspark_dataframe(rows, table.schema, check_duplicates=False)
            with phase(record, "write"):
                written = write_rows(spark, rows, args.OUTPUT_PATH, table, dates) if count else []
        finally:
            rows.unpersist()
        record.metrics["rows_written"] = count
        record.metrics["dates_written"] = written
        if dates:
            record.metrics["dates_skipped"] = [day for day in dates if day not in written]
        if up_to is not None:
            with phase(record, "watermark"):
                save_watermark(spark, args.STATE_PATH, up_to)
