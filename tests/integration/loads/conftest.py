"""Fixtures of the loads' integration tests: a local Postgres to load into, and parquet folders.

pytest-postgresql starts a throwaway Postgres server when the first test here needs it, as for
the extracts (tests/integration/extracts/conftest.py), whose PostgreSQL install this reuses.
The server holds the database the loads write to, a login `load_test` that may create schemas
in it and is no superuser, as a load's login in AWS, and two reader roles. Each test starts
with no schema of the loads.

A load reads its output's date folders from a local folder, written as the job's `write()`
writes them, and writes to the local database through the Postgres JDBC driver the test Spark
session holds. The local server takes a password and offers no TLS, so `Loads` gives the load
the password in place of a login token and no TLS options.

Without a working PostgreSQL these tests are skipped locally, but fail in CI (where $CI is
set), so they never silently stop running there.
"""

import json
import os
import sys
import threading
import time
from collections.abc import Callable, Iterator
from datetime import datetime
from pathlib import Path
from typing import Any

import pg8000.native
import pytest
from pyspark.sql import Row, SparkSession
from pytest_postgresql import factories
from pytest_postgresql.executors import PostgreSQLExecutor

from kpi_lakehouse.runtime import extract
from kpi_lakehouse.runtime import load as load_module
from kpi_lakehouse.runtime.load import Load
from kpi_lakehouse.utils.dataframes import write_pyspark_dataframe
from tests.helpers import rows_to_df
from tests.integration.extracts.conftest import DB_PASSWORD, NO_POSTGRES, find_pg_ctl

DB_NAME = "serving_load_test"
LOGIN = "load_test"
SCHEMA = "serving_test"
OTHER_SCHEMA = "serving_other"
READERS = ["reader_a", "reader_b"]

PG_CTL = find_pg_ctl()

if PG_CTL is None:

    @pytest.fixture(scope="session")
    def load_postgresql_proc() -> PostgreSQLExecutor:
        """Stands in for the server when PostgreSQL is missing: fail in CI, skip elsewhere."""
        if os.environ.get("CI"):
            pytest.fail(NO_POSTGRES)
        pytest.skip(NO_POSTGRES)

else:
    load_postgresql_proc = factories.postgresql_proc(
        executable=PG_CTL, port=None, password=DB_PASSWORD
    )


def admin(server: PostgreSQLExecutor, database: str) -> pg8000.native.Connection:
    """A connection to the local server as its admin user, the database's owner."""
    return pg8000.native.Connection(
        user=server.user,
        host=server.host,
        port=server.port,
        database=database,
        password=DB_PASSWORD,
    )


def as_login(server: PostgreSQLExecutor) -> pg8000.native.Connection:
    """A connection to the database as the load's login, as another load's session."""
    return pg8000.native.Connection(
        user=LOGIN,
        host=server.host,
        port=server.port,
        database=DB_NAME,
        password=DB_PASSWORD,
    )


@pytest.fixture(scope="session")
def serving_server(load_postgresql_proc: PostgreSQLExecutor) -> PostgreSQLExecutor:
    """The local server, holding the database, the load's login and the reader roles."""
    server = load_postgresql_proc
    conn = admin(server, "postgres")
    conn.run(f"CREATE DATABASE {DB_NAME}")
    conn.run(f"CREATE ROLE {LOGIN} LOGIN PASSWORD '{DB_PASSWORD}'")
    conn.run(f"GRANT CREATE ON DATABASE {DB_NAME} TO {LOGIN}")
    for role in READERS:
        conn.run(f"CREATE ROLE {role} NOLOGIN")
    conn.close()
    return server


@pytest.fixture
def serving(serving_server: PostgreSQLExecutor) -> Iterator[pg8000.native.Connection]:
    """An admin connection to the database, with no schema of the loads' left from a test."""
    conn = admin(serving_server, DB_NAME)
    for schema in (SCHEMA, OTHER_SCHEMA, "reporting"):
        conn.run(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    yield conn
    conn.close()


class Loads:
    """Runs loads as Glue starts them, from local parquet folders into the local database.

    Each table's dataset and watermark file go under `<root>/processed/`, named as Terraform
    names them in the processed bucket.
    """

    def __init__(
        self,
        spark: SparkSession,
        server: PostgreSQLExecutor,
        root: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        self.spark = spark
        self.server = server
        self.root = root
        self.monkeypatch = monkeypatch
        self.capsys = capsys
        self.records: list[dict[str, Any]] = []
        self.dropped_lines: list[str] = []
        monkeypatch.setattr(extract, "login_token", lambda host, port, user: DB_PASSWORD)
        monkeypatch.setattr(extract, "tls_options", lambda: {"sslmode": "disable"})

    def dataset(self, load: Load) -> Path:
        """The output's dataset folder, `--INPUT_PATH`."""
        return self.root / "processed" / load.table

    def state(self, load: Load) -> Path:
        """The load's watermark file, `--STATE_PATH`."""
        return self.root / "processed" / "_load_state" / f"{load.table}.json"

    def keep_path(self) -> Path:
        """The schema's keep list, `--KEEP_TABLES_PATH`, as Terraform writes it."""
        return self.root / "scripts" / "_load_keep" / f"{SCHEMA}.json"

    def write_keep(self, tables: list[str], written: datetime) -> None:
        """Write the schema's keep list, as an apply at `written` does."""
        path = self.keep_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"tables": tables}), encoding="utf-8")
        os.utime(path, (written.timestamp(), written.timestamp()))

    def write_output(self, load: Load, rows: list[Row], written: datetime) -> None:
        """Write rows as the ETL job's write() does, replacing their date folders, and give
        every file of those folders the time `written`."""
        frame = rows_to_df(self.spark, rows, load.schema)
        write_pyspark_dataframe(frame, str(self.dataset(load)), "parquet", load.partition_column)
        dates = {str(row[load.partition_column]) for row in rows}
        for day in dates:
            self.touch(load, day, written)

    def touch(self, load: Load, day: str, written: datetime) -> None:
        """Set the time every file of one date folder was written."""
        folder = self.dataset(load) / f"{load.partition_column}={day}"
        for path in folder.iterdir():
            os.utime(path, (written.timestamp(), written.timestamp()))

    def run(
        self,
        load: Load,
        now: datetime,
        readers: list[str] | None = None,
        keep: list[str] | None = None,
        write_keep: bool = True,
        schema: str = SCHEMA,
        project: str = "shop",
        options: tuple[str, ...] = (),
    ) -> dict[str, Any]:
        """Run one load started at `now`, keeping its own table unless `keep` says otherwise.

        The keep list is written before the run, unless `write_keep` is false. `schema` and
        `project` stand for another place or project; `options` are a run's own arguments.

        The run record is kept in `records` even when the run fails, and each LOAD_DROPPED
        line in `dropped_lines`.

        Returns:
            The run's record.
        """
        self.monkeypatch.setattr(load_module, "utc_now", lambda: now)
        if write_keep:
            self.write_keep(keep if keep is not None else [load.table], now)
        self.monkeypatch.setattr(
            sys,
            "argv",
            [
                "load",
                "--INPUT_PATH", f"{self.dataset(load)}/",
                "--STATE_PATH", str(self.state(load)),
                "--DB_HOST", self.server.host,
                "--DB_PORT", str(self.server.port),
                "--DB_NAME", DB_NAME,
                "--DB_USER", LOGIN,
                "--DB_SCHEMA", schema,
                "--READERS", ",".join(readers or []) or "none",
                "--KEEP_TABLES_PATH", str(self.keep_path()),
                "--PROJECT", project,
                "--environment", "test",
                *options,
            ],
        )  # fmt: skip
        return self.record(lambda: load_module.run(load))

    def drop(
        self,
        load: Load,
        now: datetime | None = None,
        project: str = "shop",
        database: str = DB_NAME,
        login: str = LOGIN,
    ) -> dict[str, Any]:
        """Drop a load's table, as CI does before a deployment deletes the load, at `now`.

        Returns:
            The run's record.
        """
        self.monkeypatch.setattr(
            sys,
            "argv",
            [
                "drop_table",
                "--STATE_PATH", str(self.state(load)),
                "--DB_HOST", self.server.host,
                "--DB_PORT", str(self.server.port),
                "--DB_NAME", database,
                "--DB_USER", login,
                "--DB_SCHEMA", SCHEMA,
                "--TABLE", load.table,
                "--CONTRACT", load.contract,
                "--PROJECT", project,
                "--environment", "test",
            ],
        )  # fmt: skip
        if now is not None:
            self.monkeypatch.setattr(load_module, "utc_now", lambda: now)
        return self.record(load_module.drop)

    def record(self, work: Callable[[], None]) -> dict[str, Any]:
        """Run `work`, keeping its run record and its LOAD_DROPPED lines, also when it fails."""
        self.capsys.readouterr()
        try:
            work()
        finally:
            printed = self.capsys.readouterr().out.splitlines()
            self.records += [
                json.loads(line.removeprefix("RUN_RECORD "))
                for line in printed
                if line.startswith("RUN_RECORD ")
            ]
            self.dropped_lines += [line for line in printed if line.startswith("LOAD_DROPPED ")]
        return self.records[-1]

    def watermark(self, load: Load) -> str | None:
        """The time the load's watermark file holds, or None when there is none."""
        path = self.state(load)
        if not path.exists():
            return None
        watermark: str = json.loads(path.read_text(encoding="utf-8"))["watermark"]
        return watermark


@pytest.fixture
def loads(
    spark: SparkSession,
    serving_server: PostgreSQLExecutor,
    serving: pg8000.native.Connection,
    test_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> Loads:
    """Runs loads into the local database, reading folders under this test's folder."""
    return Loads(spark, serving_server, test_dir, monkeypatch, capsys)


def table_rows(conn: pg8000.native.Connection, table: str) -> list[dict[str, Any]]:
    """Every row of a table in the loads' schema, as a dictionary keyed by column."""
    result = conn.run(f'SELECT * FROM "{SCHEMA}"."{table}"')
    columns = [column["name"] for column in conn.columns]
    return [dict(zip(columns, row, strict=True)) for row in result]


def lock_waits(conn: pg8000.native.Connection, name: str) -> int:
    """How many sessions wait for a lock on a relation, `schema.name`."""
    count: int = conn.run(
        "SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = to_regclass(:name)",
        name=name,
    )[0][0]
    return count


def wait_for_lock_waits(server: PostgreSQLExecutor, name: str, count: int = 1) -> None:
    """Wait until `count` sessions wait for a lock on a relation, at most a minute."""
    conn = admin(server, DB_NAME)
    try:
        deadline = time.monotonic() + 60
        while lock_waits(conn, name) < count:
            if time.monotonic() > deadline:
                raise TimeoutError(f"{count} sessions never waited for {name}")
            time.sleep(0.05)
    finally:
        conn.close()


class Background:
    """Runs a test's other database sessions in a thread while the load runs in the test's."""

    def __init__(self, work: Callable[[], None]) -> None:
        self.error: BaseException | None = None
        self.thread = threading.Thread(target=self._run, args=(work,), daemon=True)
        self.thread.start()

    def _run(self, work: Callable[[], None]) -> None:
        try:
            work()
        except BaseException as error:
            self.error = error

    def join(self) -> None:
        """Wait for the work, at most two minutes, and raise its error if it failed."""
        self.thread.join(120)
        if self.thread.is_alive():
            raise TimeoutError("the background sessions didn't finish")
        if self.error is not None:
            raise self.error


def table_names(conn: pg8000.native.Connection) -> list[str]:
    """The tables of the loads' schema."""
    return sorted(
        name
        for (name,) in conn.run(
            "SELECT tablename FROM pg_tables WHERE schemaname = :schema", schema=SCHEMA
        )
    )
