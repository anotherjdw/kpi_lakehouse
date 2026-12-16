"""Fixtures of the extracts' integration tests: a local Postgres holding the shop's tables.

pytest-postgresql starts a throwaway Postgres server when the first test here needs it, and
stops it and deletes its data when the session ends. The server binaries come from pgserver, a
test dependency in pyproject.toml, so `pip install -e ".[test]"` is the only setup. The shop's
tables come from tests/fixtures/lambdas/shop_schema.sql and are emptied before every test.

An extract reads them through the Postgres JDBC driver the test Spark session holds. The local
server takes a password and offers no TLS, so `Extracts` gives the extract the password in place
of a login token and no TLS options, and has it write to a local folder.

Without a working PostgreSQL (pgserver's, then pg_ctl on PATH, Homebrew or /usr/lib/postgresql)
these tests are skipped locally, but fail in CI (where $CI is set), so they never silently stop
running there. The server setup is the Lambda's integration tests', copied so that those tests
can go with the Lambda.
"""

import glob
import importlib.util
import json
import os
import shutil
import subprocess
import sys
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from typing import Any

import pg8000.native
import pytest
from pyspark.sql import Row, SparkSession
from pytest_postgresql import factories
from pytest_postgresql.executors import PostgreSQLExecutor

from kpi_lakehouse.runtime import extract
from kpi_lakehouse.runtime.extract import Table

SCHEMA = Path(__file__).parents[2] / "fixtures" / "lambdas" / "shop_schema.sql"
TABLES = ["categories", "products", "customers", "orders", "order_items", "returns"]
DB_NAME = "shop_extract_test"
DB_PASSWORD = "test"

# Each table's primary key in the database, which allows one row per key.
DB_KEYS = {
    "categories": ["category_id"],
    "products": ["product_id"],
    "customers": ["customer_id"],
    "orders": ["order_id"],
    "order_items": ["order_id", "line_number"],
    "returns": ["return_id"],
}


def find_pg_ctl() -> str | None:
    """The pg_ctl of a PostgreSQL install whose server binary actually runs, or None.

    The server pgserver installs with the test dependencies comes first, so the tests use the
    same PostgreSQL wherever `pip install -e ".[test]"` ran; a system install is the fallback.
    """
    spec = importlib.util.find_spec("pgserver")
    bundled = Path(spec.origin).parent / "pginstall" / "bin" / "pg_ctl" if spec else None
    candidates = [str(bundled) if bundled else None, shutil.which("pg_ctl")]
    candidates += sorted(glob.glob("/opt/homebrew/opt/postgresql*/bin/pg_ctl"), reverse=True)
    candidates += sorted(glob.glob("/usr/local/opt/postgresql*/bin/pg_ctl"), reverse=True)
    candidates += sorted(glob.glob("/usr/lib/postgresql/*/bin/pg_ctl"), reverse=True)
    for pg_ctl in candidates:
        if not pg_ctl:
            continue
        postgres = Path(pg_ctl).with_name("postgres")
        try:
            result = subprocess.run(
                [str(postgres), "--version"], capture_output=True, check=False, timeout=10
            )
        except OSError:
            continue
        if result.returncode == 0:
            return pg_ctl
    return None


PG_CTL = find_pg_ctl()
NO_POSTGRES = "no working PostgreSQL install found (pg_ctl and postgres)"

if PG_CTL is None:

    @pytest.fixture(scope="session")
    def extract_postgresql_proc() -> PostgreSQLExecutor:
        """Stands in for the server when PostgreSQL is missing: fail in CI, skip elsewhere."""
        if os.environ.get("CI"):
            pytest.fail(NO_POSTGRES)
        pytest.skip(NO_POSTGRES)

else:
    extract_postgresql_proc = factories.postgresql_proc(
        executable=PG_CTL, port=None, password=DB_PASSWORD
    )


def connect(server: PostgreSQLExecutor, database: str) -> pg8000.native.Connection:
    """A connection to the local server, as its admin user."""
    return pg8000.native.Connection(
        user=server.user,
        host=server.host,
        port=server.port,
        database=database,
        password=DB_PASSWORD,
    )


@pytest.fixture(scope="session")
def shop_server(extract_postgresql_proc: PostgreSQLExecutor) -> PostgreSQLExecutor:
    """The local server, holding the shop database and its tables."""
    server = extract_postgresql_proc
    admin = connect(server, "postgres")
    admin.run(f"CREATE DATABASE {DB_NAME}")
    admin.close()
    conn = connect(server, DB_NAME)
    for statement in SCHEMA.read_text().split(";"):
        sql = "\n".join(line for line in statement.splitlines() if not line.startswith("--"))
        if sql.strip():
            conn.run(sql)
    conn.close()
    return server


@pytest.fixture
def shop(shop_server: PostgreSQLExecutor) -> Iterator[pg8000.native.Connection]:
    """A connection to the shop database, whose tables are empty."""
    conn = connect(shop_server, DB_NAME)
    conn.run(f"TRUNCATE {', '.join(TABLES)}")
    yield conn
    conn.close()


def db_rows(conn: pg8000.native.Connection, table: str, rows: list[Row]) -> list[dict[str, Any]]:
    """Turn a source's input rows into rows of its database table.

    Only the table's columns are kept, so a partitioned column the table doesn't hold goes,
    and where rows share the table's primary key, as the raw rows of an order's versions do,
    only the last stays.

    Args:
        conn: A connection to the shop database.
        table: The table, e.g. "orders".
        rows: The source's input rows, from tests/fixtures/<job>/inputs.py.

    Returns:
        One dictionary per row to insert, keyed by column.
    """
    names = {
        name
        for (name,) in conn.run(
            "SELECT column_name FROM information_schema.columns WHERE table_name = :t", t=table
        )
    }
    by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        values = {name: value for name, value in row.asDict().items() if name in names}
        by_key[tuple(values[name] for name in DB_KEYS[table])] = values
    return list(by_key.values())


def insert(
    conn: pg8000.native.Connection,
    table: str,
    rows: list[dict[str, Any]],
    ingested_at: datetime,
) -> None:
    """Insert rows into a shop table, each written at `ingested_at` (UTC, without a zone)."""
    for row in rows:
        values = {**row, "_ingested_at": ingested_at}
        names = list(values)
        params = {f"p{i}": value for i, value in enumerate(values.values())}
        conn.run(
            f"INSERT INTO {table} ({', '.join(names)}) "
            f"VALUES ({', '.join(':' + p for p in params)})",
            **params,
        )


class Extracts:
    """Runs extracts as Glue starts them, against the local database, writing to a folder.

    Each table's dataset and watermark file go under `<root>/raw/`, named as Terraform names
    them in the raw bucket.
    """

    def __init__(
        self,
        server: PostgreSQLExecutor,
        root: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        self.server = server
        self.root = root
        self.monkeypatch = monkeypatch
        self.capsys = capsys
        self.records: list[dict[str, Any]] = []
        monkeypatch.setattr(extract, "login_token", lambda host, port, user: DB_PASSWORD)
        monkeypatch.setattr(extract, "tls_options", lambda: {"sslmode": "disable"})

    def output(self, table: Table) -> Path:
        """The table's dataset folder, `--OUTPUT_PATH`."""
        return self.root / "raw" / table.table

    def state(self, table: Table) -> Path:
        """The table's watermark file, `--STATE_PATH`."""
        return self.root / "raw" / "_extract_state" / f"{table.table}.json"

    def run(self, table: Table, now: datetime, *arguments: str) -> dict[str, Any]:
        """Run one extract started at `now`, with any further arguments, e.g. a re-import's.

        The run record is kept in `records` even when the run fails.

        Returns:
            The run's record.
        """
        self.monkeypatch.setattr(extract, "utc_now", lambda: now)
        self.monkeypatch.setattr(
            sys,
            "argv",
            [
                "extract",
                "--OUTPUT_PATH", f"{self.output(table)}/",
                "--STATE_PATH", str(self.state(table)),
                "--DB_HOST", self.server.host,
                "--DB_PORT", str(self.server.port),
                "--DB_NAME", DB_NAME,
                "--DB_USER", self.server.user,
                *arguments,
            ],
        )  # fmt: skip
        self.capsys.readouterr()
        try:
            extract.run(table)
        finally:
            printed = self.capsys.readouterr().out.splitlines()
            self.records += [
                json.loads(line.removeprefix("RUN_RECORD "))
                for line in printed
                if line.startswith("RUN_RECORD ")
            ]
        return self.records[-1]

    def watermark(self, table: Table) -> str | None:
        """The time the table's watermark file holds, or None when there is none."""
        path = self.state(table)
        if not path.exists():
            return None
        watermark: str = json.loads(path.read_text(encoding="utf-8"))["watermark"]
        return watermark


@pytest.fixture
def extracts(
    spark: SparkSession,
    shop_server: PostgreSQLExecutor,
    test_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> Extracts:
    """Runs extracts against the local shop database, writing under this test's folder."""
    return Extracts(shop_server, test_dir, monkeypatch, capsys)
