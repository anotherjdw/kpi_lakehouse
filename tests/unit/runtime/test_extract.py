"""The extract's steps, each without a database: arguments, times, queries, files, writes.

The watermark file and the folder routine use the Hadoop file system of the test Spark session
on a local folder, the same code that reaches S3 in Glue. The tests against a real database are
in tests/integration/extracts/.
"""

import argparse
import dataclasses
import json
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, Row, SparkSession

from kpi_lakehouse.extracts import categories_raw, customers_raw, order_items_raw, orders_raw
from kpi_lakehouse.runtime import extract
from kpi_lakehouse.runtime.extract import Table

ORDERS = orders_raw.TABLE
CUSTOMERS = customers_raw.TABLE
CATEGORIES = categories_raw.TABLE

STARTED = datetime(2026, 12, 15, 0, 30, 0, 250000, tzinfo=UTC)


# --- arguments ----------------------------------------------------------------------------


def test_parse_arguments_reads_the_extract_arguments_and_ignores_glues() -> None:
    """Every extract argument is read, the port as a number; an argument Glue adds is ignored."""
    args = extract.parse_arguments(
        [
            "--OUTPUT_PATH", "s3://raw/orders/",
            "--STATE_PATH", "s3://raw/_extract_state/orders.json",
            "--DB_HOST", "shop.cluster-x.eu-central-1.rds.amazonaws.com",
            "--DB_PORT", "5432",
            "--DB_NAME", "shop",
            "--DB_USER", "extract",
            "--START_DATE", "2026-11-01",
            "--END_DATE", "2026-11-02",
            "--JOB_NAME", "kpi_lakehouse-dev-extract-orders_raw",
            "--JOB_RUN_ID", "jr_1",
            "--environment", "dev",
            "--enable-continuous-cloudwatch-log", "true",
        ]
    )  # fmt: skip

    assert vars(args) == {
        "OUTPUT_PATH": "s3://raw/orders/",
        "STATE_PATH": "s3://raw/_extract_state/orders.json",
        "DB_HOST": "shop.cluster-x.eu-central-1.rds.amazonaws.com",
        "DB_PORT": 5432,
        "DB_NAME": "shop",
        "DB_USER": "extract",
        "START_DATE": "2026-11-01",
        "END_DATE": "2026-11-02",
        "JOB_NAME": "kpi_lakehouse-dev-extract-orders_raw",
        "JOB_RUN_ID": "jr_1",
        "environment": "dev",
    }


@pytest.mark.parametrize(("start", "end"), [(None, None), ("", "")])
def test_reimport_dates_are_empty_for_an_ordinary_run(start: str | None, end: str | None) -> None:
    """Without dates, as the workflow passes empty ones, the run is an ordinary one."""
    assert extract.reimport_dates(ORDERS, start, end) == []


def test_reimport_dates_list_every_day_of_the_range() -> None:
    """A re-import replaces every day from the first to the last, both included."""
    assert extract.reimport_dates(ORDERS, "2026-11-30", "2026-12-02") == [
        "2026-11-30",
        "2026-12-01",
        "2026-12-02",
    ]


@pytest.mark.parametrize(("start", "end"), [("2026-11-30", None), (None, "2026-11-30")])
def test_reimport_dates_need_both_dates(start: str | None, end: str | None) -> None:
    """One date without the other is refused before the run starts."""
    with pytest.raises(ValueError, match="needs both --START_DATE and --END_DATE"):
        extract.reimport_dates(ORDERS, start, end)


@pytest.mark.parametrize("table", [CUSTOMERS, CATEGORIES])
def test_reimport_dates_refuse_a_snapshot_or_full_table(table: Table) -> None:
    """A snapshot or full table can't be re-imported: its database holds only current rows."""
    with pytest.raises(ValueError, match=f"{table.contract} is read as {table.read_mode}"):
        extract.reimport_dates(table, "2026-11-30", "2026-11-30")


# --- times --------------------------------------------------------------------------------


def test_cut_off_is_two_minutes_before_the_start() -> None:
    """An incremental run reads up to 2 minutes before it started."""
    assert extract.cut_off(STARTED) == datetime(2026, 12, 15, 0, 28, 0, 250000, tzinfo=UTC)


def test_snapshot_date_is_yesterday_in_utc() -> None:
    """A run at 00:30 UTC files its snapshot under the day before, whatever zone it is given in."""
    assert extract.snapshot_date(STARTED) == date(2026, 12, 14)
    in_new_york = STARTED.astimezone(timezone(timedelta(hours=-5)))
    assert extract.snapshot_date(in_new_york) == date(2026, 12, 14)


def test_format_and_parse_time_keep_the_microseconds() -> None:
    """The watermark file holds the time in UTC to the microsecond, and reads back unchanged."""
    moment = datetime(2026, 12, 15, 0, 28, 0, 123456, tzinfo=UTC)
    assert extract.format_time(moment) == "2026-12-15T00:28:00.123456Z"
    assert extract.parse_time("2026-12-15T00:28:00.123456Z") == moment


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("2026-12-15T00:28:00Z", datetime(2026, 12, 15, 0, 28, tzinfo=UTC)),
        ("2026-12-15T00:28:00.5Z", datetime(2026, 12, 15, 0, 28, 0, 500000, tzinfo=UTC)),
        ("2026-12-15T01:28:00+01:00", datetime(2026, 12, 15, 0, 28, tzinfo=UTC)),
    ],
)
def test_parse_time_reads_start_after_with_fewer_decimals(text: str, expected: datetime) -> None:
    """A startAfter may have up to six decimals of a second; it is read as UTC."""
    assert extract.parse_time(text) == expected


def test_parse_time_refuses_a_time_without_a_zone() -> None:
    """A time with no zone could be read in any zone, so it is refused."""
    with pytest.raises(ValueError, match="names no time zone"):
        extract.parse_time("2026-12-15T00:28:00")


def test_start_time_prefers_the_watermark_then_start_after() -> None:
    """The watermark wins; without it startAfter; without both the whole table is read."""
    watermark = datetime(2026, 12, 14, 0, 28, tzinfo=UTC)
    after = "2026-12-01T00:00:00Z"
    assert extract.start_time(watermark, after) == watermark
    assert extract.start_time(None, after) == datetime(2026, 12, 1, tzinfo=UTC)
    assert extract.start_time(None, None) == datetime(1970, 1, 1, tzinfo=UTC)


def test_sql_time_is_a_utc_literal_to_the_microsecond() -> None:
    """The query compares with the time in UTC, as the database's columns hold it."""
    moment = datetime(2026, 12, 15, 1, 28, 0, 123456, tzinfo=timezone(timedelta(hours=1)))
    assert extract.sql_time(moment) == "TIMESTAMP '2026-12-15 00:28:00.123456'"


# --- queries ------------------------------------------------------------------------------


def test_incremental_query_takes_the_partitioned_column_from_the_partition_column() -> None:
    """The contract's columns without export_date, which is updated_at's date."""
    assert extract.select_rows(ORDERS) == (
        "SELECT order_id, customer_id, session_id, order_ts, order_status, updated_at, "
        "currency_code, shipping_fee, voucher_code, payment_method, shipping_country, "
        "is_test_order, CAST(updated_at AS date) AS export_date FROM orders"
    )


def test_incremental_query_where_partition_and_partitioned_column_share_a_name() -> None:
    """order_items files its rows by its own order_date, read once, as a date."""
    assert extract.select_rows(order_items_raw.TABLE) == (
        "SELECT order_id, line_number, product_id, quantity, unit_price, discount_amount, "
        "tax_rate, CAST(order_date AS date) AS order_date FROM order_items"
    )


def test_snapshot_query_leaves_out_the_snapshot_date() -> None:
    """A snapshot's date isn't in the table; the run adds it after the read."""
    assert extract.select_rows(CUSTOMERS) == (
        "SELECT customer_id, email, first_name, last_name, date_of_birth, signup_ts, "
        "country_code, city, postal_code, customer_segment, marketing_opt_in, is_deleted "
        "FROM customers"
    )


def test_full_query_reads_every_column() -> None:
    """A full table has no partitioned column; every contract column is read."""
    assert extract.select_rows(CATEGORIES) == (
        "SELECT category_id, category_name, parent_category_id, is_active, updated_at "
        "FROM categories"
    )


def test_changed_between_reads_after_one_time_and_up_to_the_other() -> None:
    """A row changed at the start was read by the run before; one at the cut-off is read now."""
    after = datetime(2026, 12, 14, 0, 28, tzinfo=UTC)
    up_to = datetime(2026, 12, 15, 0, 28, tzinfo=UTC)
    assert extract.changed_between(ORDERS, after, up_to) == (
        "_ingested_at > TIMESTAMP '2026-12-14 00:28:00.000000' "
        "AND _ingested_at <= TIMESTAMP '2026-12-15 00:28:00.000000'"
    )


def test_dated_between_selects_by_the_partition_columns_date() -> None:
    """A re-import selects by the date that decides a row's folder, not by when it changed."""
    assert extract.dated_between(ORDERS, "2026-11-01", "2026-11-03") == (
        "CAST(updated_at AS date) BETWEEN DATE '2026-11-01' AND DATE '2026-11-03'"
    )


def test_run_query_of_a_reimport_reads_its_dates(spark: SparkSession, test_dir: Path) -> None:
    """A re-import reads its dates and saves no watermark."""
    query, up_to = extract.run_query(
        spark, ORDERS, str(test_dir / "state.json"), ["2026-11-01", "2026-11-02"], STARTED
    )
    assert query.endswith(
        "FROM orders WHERE CAST(updated_at AS date) BETWEEN DATE '2026-11-01' AND DATE '2026-11-02'"
    )
    assert up_to is None


def test_run_query_of_an_incremental_run_starts_at_the_watermark(
    spark: SparkSession, test_dir: Path
) -> None:
    """With a watermark file, the run reads from it, ignoring startAfter, up to its cut-off."""
    state = str(test_dir / "state.json")
    extract.save_watermark(spark, state, datetime(2026, 12, 14, 0, 28, tzinfo=UTC))
    table = dataclasses.replace(ORDERS, start_after="2026-01-01T00:00:00Z")

    query, up_to = extract.run_query(spark, table, state, [], STARTED)

    assert query.endswith(
        "WHERE _ingested_at > TIMESTAMP '2026-12-14 00:28:00.000000' "
        "AND _ingested_at <= TIMESTAMP '2026-12-15 00:28:00.250000'"
    )
    assert up_to == extract.cut_off(STARTED)


def test_run_query_of_a_first_run_starts_after_start_after(
    spark: SparkSession, test_dir: Path
) -> None:
    """Without a watermark file, the run starts from the contract's startAfter."""
    table = dataclasses.replace(ORDERS, start_after="2026-12-01T00:28:00.123456Z")

    query, _ = extract.run_query(spark, table, str(test_dir / "state.json"), [], STARTED)

    assert "_ingested_at > TIMESTAMP '2026-12-01 00:28:00.123456'" in query


def test_run_query_of_a_snapshot_reads_every_row(spark: SparkSession, test_dir: Path) -> None:
    """A snapshot run reads the whole table and saves no watermark."""
    query, up_to = extract.run_query(spark, CUSTOMERS, str(test_dir / "state.json"), [], STARTED)
    assert query.endswith("FROM customers")
    assert up_to is None


# --- connection ---------------------------------------------------------------------------


def test_connection_options_log_in_with_a_token_over_checked_tls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The password is a token signed for the host, port and user; the server is checked; the
    driver waits long enough for a paused cluster to resume."""
    signed: list[tuple[str, int, str]] = []

    def fake_token(host: str, port: int, user: str) -> str:
        signed.append((host, port, user))
        return "token"

    monkeypatch.setattr(extract, "login_token", fake_token)
    args = argparse.Namespace(DB_HOST="db.example", DB_PORT=5432, DB_NAME="shop", DB_USER="extract")

    options = extract.connection_options(args)

    assert signed == [("db.example", 5432, "extract")]
    assert {key: value for key, value in options.items() if key != "sslfactoryarg"} == {
        "url": "jdbc:postgresql://db.example:5432/shop",
        "driver": "org.postgresql.Driver",
        "user": "extract",
        "password": "token",
        "connectTimeout": "60",
        "sslResponseTimeout": "60000",
        "sslmode": "verify-full",
        "sslfactory": "org.postgresql.ssl.SingleCertValidatingFactory",
    }
    certificate = options["sslfactoryarg"]
    assert certificate.startswith("-----BEGIN CERTIFICATE-----\n")
    assert certificate.count("BEGIN CERTIFICATE") == 1


# --- files --------------------------------------------------------------------------------


def test_read_watermark_without_a_file_is_none(spark: SparkSession, test_dir: Path) -> None:
    """Before an extract's first run there is no watermark file."""
    assert extract.read_watermark(spark, str(test_dir / "state.json")) is None


def test_save_watermark_writes_one_json_object_and_replaces_it(
    spark: SparkSession, test_dir: Path
) -> None:
    """The file holds the time in UTC to the microsecond; a second save replaces it."""
    state = test_dir / "_extract_state" / "orders.json"
    extract.save_watermark(spark, str(state), datetime(2026, 12, 14, 0, 28, tzinfo=UTC))
    later = datetime(2026, 12, 15, 0, 28, 0, 123456, tzinfo=UTC)
    extract.save_watermark(spark, str(state), later)

    assert json.loads(state.read_text(encoding="utf-8")) == {
        "watermark": "2026-12-15T00:28:00.123456Z"
    }
    assert extract.read_watermark(spark, str(state)) == later


def test_save_watermark_keeps_other_fields_beside_the_time(
    spark: SparkSession, test_dir: Path
) -> None:
    """A load keeps the place it wrote to; an extract's file holds the time alone."""
    state = str(test_dir / "state.json")
    time = datetime(2026, 12, 15, 0, 28, tzinfo=UTC)
    extract.save_watermark(spark, state, time, {"schema": "serving_dev"})

    assert extract.read_state(spark, state) == {
        "watermark": "2026-12-15T00:28:00.000000Z",
        "schema": "serving_dev",
    }
    assert extract.read_watermark(spark, state) == time


def test_list_data_files_lists_only_the_files_spark_reads(
    spark: SparkSession, test_dir: Path
) -> None:
    """Spark's _SUCCESS, checksum files and subfolders are left out; a missing folder is empty."""
    folder = test_dir / "orders"
    (folder / "export_date=2026-11-02").mkdir(parents=True)
    for name in ("part-00000-a.json", "part-00000-b.json", "_SUCCESS", ".part-00000-a.json.crc"):
        (folder / name).write_text("{}\n", encoding="utf-8")

    assert extract.list_data_files(spark, str(folder)) == [
        f"file:{folder}/part-00000-a.json",
        f"file:{folder}/part-00000-b.json",
    ]
    assert extract.list_data_files(spark, str(test_dir / "missing")) == []


def test_delete_files_deletes_only_the_files_named(spark: SparkSession, test_dir: Path) -> None:
    """The files named go; the others stay."""
    for name in ("old.json", "new.json"):
        (test_dir / name).write_text("{}\n", encoding="utf-8")

    extract.delete_files(spark, [str(test_dir / "old.json")])

    assert sorted(p.name for p in test_dir.iterdir()) == ["new.json"]


# --- writes -------------------------------------------------------------------------------


def customer_rows(spark: SparkSession, day: date, *ids: str) -> DataFrame:
    """A snapshot's rows for the customers given, in the schema's column order and in one
    partition, as the JDBC read gives."""
    rows = [
        Row(
            snapshot_date=day,
            customer_id=customer_id,
            email=None,
            first_name=None,
            last_name=None,
            date_of_birth=None,
            signup_ts=datetime(2026, 1, 1),
            country_code=None,
            city=None,
            postal_code=None,
            customer_segment="new",
            marketing_opt_in=False,
            is_deleted=False,
        )
        for customer_id in ids
    ]
    return spark.createDataFrame(rows, CUSTOMERS.schema).coalesce(1)


def data_files(folder: Path) -> list[str]:
    """The names of the files Spark reads in a folder."""
    return sorted(p.name for p in folder.iterdir() if not p.name.startswith(("_", ".")))


def test_write_rows_of_a_snapshot_replaces_its_dates_folder_only(
    spark: SparkSession, test_dir: Path
) -> None:
    """A second snapshot of one day replaces that day's file; another day's folder stays."""
    base = test_dir / "customers"
    day, other = date(2026, 12, 14), date(2026, 12, 13)
    extract.write_rows(spark, customer_rows(spark, other, "C0000009"), str(base), CUSTOMERS, [])
    extract.write_rows(spark, customer_rows(spark, day, "C0000001"), str(base), CUSTOMERS, [])
    kept = data_files(base / "snapshot_date=2026-12-13")
    first = data_files(base / "snapshot_date=2026-12-14")

    written = extract.write_rows(
        spark, customer_rows(spark, day, "C0000001", "C0000002"), str(base), CUSTOMERS, []
    )

    assert written == ["2026-12-14"]
    (replacing,) = data_files(base / "snapshot_date=2026-12-14")
    assert replacing not in first
    assert data_files(base / "snapshot_date=2026-12-13") == kept


def test_write_rows_of_an_incremental_run_adds_a_file(spark: SparkSession, test_dir: Path) -> None:
    """An ordinary incremental run keeps the files already in a date folder."""
    base = test_dir / "customers"
    table = dataclasses.replace(
        CUSTOMERS,
        read_mode="incremental",
        changed_column="_ingested_at",
        partition_column="signup_ts",
    )
    day = date(2026, 12, 14)
    extract.write_rows(spark, customer_rows(spark, day, "C0000001"), str(base), table, [])
    extract.write_rows(spark, customer_rows(spark, day, "C0000002"), str(base), table, [])

    assert len(data_files(base / "snapshot_date=2026-12-14")) == 2


def test_write_rows_of_a_full_table_replaces_the_datasets_files(
    spark: SparkSession, test_dir: Path
) -> None:
    """A full table's own folder is replaced, and no date folder is written."""
    base = test_dir / "categories"
    rows = spark.createDataFrame(
        [Row(category_id="CAT-0001", category_name="Shoes", parent_category_id=None,
             is_active=True, updated_at=datetime(2026, 1, 1))],
        CATEGORIES.schema,
    ).coalesce(1)  # fmt: skip
    assert extract.write_rows(spark, rows, str(base), CATEGORIES, []) == []
    first = data_files(base)

    extract.write_rows(spark, rows, str(base), CATEGORIES, [])

    (replacing,) = data_files(base)
    assert first != [replacing]
