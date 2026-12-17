"""The extracts against a local Postgres through JDBC, writing to a local folder.

Each test runs an extract's table from its entry script with `run()`, as Glue starts it, at a
fixed time, then checks the files written, the watermark file and the run record. The rows come
from the input rows of the job that reads each table (tests/fixtures/<job>/inputs.py), so they
keep to the table's contract.
"""

import dataclasses
import importlib
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pg8000.native
import pytest
from pyspark.sql import Row, SparkSession

from kpi_lakehouse.extracts import (
    categories_raw,
    customers_raw,
    order_items_raw,
    orders_raw,
    products_raw,
    returns_raw,
)
from kpi_lakehouse.runtime.extract import Table
from kpi_lakehouse.utils.dataframes import create_pyspark_dataframe
from tests.fixtures.categories.sources import SOURCES as CATEGORIES_SOURCES
from tests.fixtures.customers.sources import SOURCES as CUSTOMERS_SOURCES
from tests.fixtures.orders.sources import SOURCES as ORDERS_SOURCES
from tests.helpers import processing_dates, row_key, write_sources
from tests.integration.extracts.conftest import Extracts, db_rows, insert

# The incremental tables without their contracts' `startAfter`, which is production's cut-over
# time: the tests' rows are older, and a test that needs a `startAfter` sets its own.
ORDERS = dataclasses.replace(orders_raw.TABLE, start_after=None)
CUSTOMERS = customers_raw.TABLE
CATEGORIES = categories_raw.TABLE

# Every run here starts at 06:00 UTC, so an incremental run reads up to 05:58.
NOW = datetime(2026, 12, 1, 6, 0, tzinfo=UTC)
CUT_OFF = datetime(2026, 12, 1, 5, 58)
NEXT_DAY = NOW + timedelta(days=1)


def order(order_id: str, updated_at: datetime, **changes: Any) -> dict[str, Any]:
    """An orders row: the first input row of the orders job, with its id and update time."""
    (first, *_) = ORDERS_SOURCES["orders"].rows
    row = {name: value for name, value in first.asDict().items() if name != "export_date"}
    return {**row, "order_id": order_id, "updated_at": updated_at, **changes}


def files(folder: Path) -> list[str]:
    """The names of the files Spark reads in a folder: not `_SUCCESS` or checksum files."""
    return sorted(p.name for p in folder.iterdir() if not p.name.startswith(("_", ".")))


def read_orders(spark: SparkSession, extracts: Extracts, dates: list[str]) -> dict[str, Row]:
    """Read the orders dataset as the orders job's read() does, keyed by order id."""
    rows = create_pyspark_dataframe(
        spark, str(extracts.output(ORDERS)), ORDERS.schema, "jsonl", dates, "export_date"
    )
    return {row["order_id"]: row for row in rows.collect()}


# --- incremental --------------------------------------------------------------------------


def test_first_incremental_run_reads_every_row_up_to_the_cut_off(
    spark: SparkSession, shop: pg8000.native.Connection, extracts: Extracts
) -> None:
    """Without a watermark file or startAfter the whole table is read, up to the cut-off: a
    row written at the cut-off is read, one written a microsecond later is not. Each row goes
    into the folder of its updated_at's date, and the cut-off becomes the watermark."""
    insert(
        shop, "orders", [order("ORD-000900001", datetime(2026, 11, 2, 10, 0))], datetime(1970, 1, 2)
    )
    insert(shop, "orders", [order("ORD-000900002", datetime(2026, 11, 3, 23, 59))], CUT_OFF)
    late = CUT_OFF + timedelta(microseconds=1)
    insert(shop, "orders", [order("ORD-000900003", datetime(2026, 11, 3, 9, 0))], late)

    record = extracts.run(ORDERS, NOW)

    assert (record["status"], record["job_name"]) == ("SUCCEEDED", "extract-orders_raw")
    assert record["metrics"] == {
        "rows_written": 2,
        "dates_written": ["2026-11-02", "2026-11-03"],
    }
    assert record["processing_dates"] == {}
    output = extracts.output(ORDERS)
    assert len(files(output / "export_date=2026-11-02")) == 1
    assert len(files(output / "export_date=2026-11-03")) == 1
    read = read_orders(spark, extracts, ["2026-11-02", "2026-11-03"])
    assert sorted(read) == ["ORD-000900001", "ORD-000900002"]
    assert extracts.watermark(ORDERS) == "2026-12-01T05:58:00.000000Z"


def test_first_incremental_run_starts_after_start_after(
    spark: SparkSession, shop: pg8000.native.Connection, extracts: Extracts
) -> None:
    """Without a watermark file, a contract's startAfter is where the first run starts: a row
    written exactly then was read by the earlier ingestion, so it isn't read again."""
    table = dataclasses.replace(ORDERS, start_after="2026-11-20T00:00:00.000001Z")
    before = datetime(2026, 11, 20, 0, 0, 0, 1)
    insert(shop, "orders", [order("ORD-000900001", datetime(2026, 11, 19))], before)
    insert(
        shop,
        "orders",
        [order("ORD-000900002", datetime(2026, 11, 21))],
        before + timedelta(microseconds=1),
    )

    record = extracts.run(table, NOW)

    assert record["metrics"]["rows_written"] == 1
    assert sorted(read_orders(spark, extracts, ["2026-11-19", "2026-11-21"])) == ["ORD-000900002"]


def test_second_incremental_run_reads_nothing_already_read(
    shop: pg8000.native.Connection, extracts: Extracts
) -> None:
    """The next run starts at the watermark, so the row on the last cut-off isn't read again:
    with nothing new it writes no file, and the watermark moves to its own cut-off."""
    insert(shop, "orders", [order("ORD-000900001", datetime(2026, 11, 2))], CUT_OFF)
    extracts.run(ORDERS, NOW)
    before = files(extracts.output(ORDERS) / "export_date=2026-11-02")

    record = extracts.run(ORDERS, NEXT_DAY)

    assert record["metrics"] == {"rows_written": 0, "dates_written": []}
    assert files(extracts.output(ORDERS) / "export_date=2026-11-02") == before
    assert extracts.watermark(ORDERS) == "2026-12-02T05:58:00.000000Z"


def test_failed_check_writes_nothing_and_keeps_the_watermark(
    shop: pg8000.native.Connection, extracts: Extracts
) -> None:
    """A row that breaks the contract fails the run before anything is written, and the
    watermark stays, so the next run reads the same rows again."""
    insert(shop, "orders", [order("ORD-000900001", datetime(2026, 11, 2))], CUT_OFF)
    extracts.run(ORDERS, NOW)
    output = extracts.output(ORDERS)
    folders = sorted(p.name for p in output.iterdir())
    written = files(output / "export_date=2026-11-02")
    broken = order("ORD-000900002", datetime(2026, 11, 2, 12, 0), order_status="lost")
    insert(shop, "orders", [broken], CUT_OFF + timedelta(hours=1))

    with pytest.raises(ValueError, match="Data validation failed: values outside the allowed"):
        extracts.run(ORDERS, NEXT_DAY)

    assert (extracts.records[-1]["status"], extracts.records[-1]["phase"]) == ("FAILED", "check")
    assert sorted(p.name for p in output.iterdir()) == folders
    assert files(output / "export_date=2026-11-02") == written
    assert extracts.watermark(ORDERS) == "2026-12-01T05:58:00.000000Z"


# --- re-import ----------------------------------------------------------------------------


def test_reimport_replaces_the_folders_it_has_rows_for_and_skips_the_others(
    spark: SparkSession, shop: pg8000.native.Connection, extracts: Extracts
) -> None:
    """A re-import replaces each date folder it reads rows for with the table's rows now, leaves
    a date without rows as it is, and leaves the watermark alone."""
    ingested = datetime(2026, 11, 5)
    insert(shop, "orders", [order("ORD-000900001", datetime(2026, 11, 2, 10, 0))], ingested)
    insert(shop, "orders", [order("ORD-000900002", datetime(2026, 11, 3, 10, 0))], ingested)
    insert(shop, "orders", [order("ORD-000900003", datetime(2026, 11, 4, 10, 0))], ingested)
    extracts.run(ORDERS, NOW)
    output = extracts.output(ORDERS)
    first_files = {
        day: files(output / f"export_date={day}") for day in ("2026-11-02", "2026-11-03")
    }
    kept = files(output / "export_date=2026-11-04")
    # Order 1 is delivered the same day; order 3 changes on 2026-11-06, so 2026-11-04 has no rows.
    shop.run(
        "UPDATE orders SET order_status = 'delivered', updated_at = '2026-11-02 20:00' "
        "WHERE order_id = 'ORD-000900001'"
    )
    shop.run("UPDATE orders SET updated_at = '2026-11-06 08:00' WHERE order_id = 'ORD-000900003'")

    record = extracts.run(
        ORDERS, NEXT_DAY, "--START_DATE", "2026-11-02", "--END_DATE", "2026-11-04"
    )

    assert record["processing_dates"] == {"orders": ["2026-11-02", "2026-11-03", "2026-11-04"]}
    assert record["metrics"] == {
        "rows_written": 2,
        "dates_written": ["2026-11-02", "2026-11-03"],
        "dates_skipped": ["2026-11-04"],
    }
    for day, before in first_files.items():
        (now_there,) = files(output / f"export_date={day}")
        assert now_there not in before
    assert files(output / "export_date=2026-11-04") == kept
    read = read_orders(spark, extracts, ["2026-11-02", "2026-11-03", "2026-11-04"])
    assert {order_id: row["order_status"] for order_id, row in read.items()} == {
        "ORD-000900001": "delivered",
        "ORD-000900002": "paid",
        "ORD-000900003": "paid",
    }
    assert extracts.watermark(ORDERS) == "2026-12-01T05:58:00.000000Z"


# --- snapshot and full --------------------------------------------------------------------


def test_snapshot_run_twice_on_one_day_leaves_one_copy(
    spark: SparkSession, shop: pg8000.native.Connection, extracts: Extracts
) -> None:
    """Every row goes into yesterday's folder; a second run that day replaces the first's file."""
    rows = db_rows(shop, "customers", CUSTOMERS_SOURCES["customers"].rows)
    insert(shop, "customers", rows, datetime(2026, 11, 1))

    extracts.run(CUSTOMERS, NOW)
    record = extracts.run(CUSTOMERS, NOW + timedelta(hours=3))

    assert record["metrics"] == {"rows_written": len(rows), "dates_written": ["2026-11-30"]}
    folder = extracts.output(CUSTOMERS) / "snapshot_date=2026-11-30"
    assert len(files(folder)) == 1
    read = create_pyspark_dataframe(
        spark,
        str(extracts.output(CUSTOMERS)),
        CUSTOMERS.schema,
        "jsonl",
        ["2026-11-30"],
        "snapshot_date",
    )
    assert read.count() == len(rows)
    assert not extracts.state(CUSTOMERS).exists()


def test_full_run_replaces_the_datasets_files(
    spark: SparkSession, shop: pg8000.native.Connection, extracts: Extracts
) -> None:
    """Every row goes into the dataset's own folder, replacing the last run's file there."""
    rows = db_rows(shop, "categories", CATEGORIES_SOURCES["categories"].rows)
    insert(shop, "categories", rows, datetime(2026, 11, 1))
    extracts.run(CATEGORIES, NOW)
    removed = rows[-1]["category_id"]
    shop.run("DELETE FROM categories WHERE category_id = :c", c=removed)

    record = extracts.run(CATEGORIES, NEXT_DAY)

    assert record["metrics"] == {"rows_written": len(rows) - 1, "dates_written": []}
    assert len(files(extracts.output(CATEGORIES))) == 1
    read = create_pyspark_dataframe(
        spark, str(extracts.output(CATEGORIES)), CATEGORIES.schema, "jsonl"
    )
    ids = sorted(row["category_id"] for row in read.collect())
    assert ids == sorted(row["category_id"] for row in rows if row["category_id"] != removed)


# --- the files ----------------------------------------------------------------------------


def test_files_hold_decimals_timestamps_and_nulls_as_read_reads_them(
    shop: pg8000.native.Connection, extracts: Extracts
) -> None:
    """A decimal is written exactly, not through a float; a timestamp in the contract's format,
    to the millisecond, in UTC; a null as null; the partitioned column only in the folder."""
    row = order(
        "ORD-000900001",
        datetime(2026, 11, 2, 10, 0, 1, 123456),
        order_ts=datetime(2026, 11, 2, 9, 41, 17, 204000),
        shipping_fee=Decimal("4.90"),
        voucher_code=None,
    )
    insert(shop, "orders", [row], datetime(2026, 11, 3))

    extracts.run(ORDERS, NOW)

    folder = extracts.output(ORDERS) / "export_date=2026-11-02"
    (name,) = files(folder)
    text = (folder / name).read_text(encoding="utf-8")
    assert '"order_ts":"2026-11-02T09:41:17.204Z"' in text
    assert '"updated_at":"2026-11-02T10:00:01.123Z"' in text
    assert '"shipping_fee":4.90,' in text
    assert '"voucher_code":null,' in text
    assert "export_date" not in text


# --- each job reads back what its table's extract wrote -----------------------------------

# Per job: the extract of the raw table it reads, under the alias of the job's own name.
READ_BACK = {
    "orders": ORDERS,
    "order_items": dataclasses.replace(order_items_raw.TABLE, start_after=None),
    "returns": dataclasses.replace(returns_raw.TABLE, start_after=None),
    "customers": customers_raw.TABLE,
    "products": products_raw.TABLE,
    "categories": categories_raw.TABLE,
}


def expected_row(values: dict[str, Any], table: Table, now: datetime) -> Row:
    """A database row as the job reads it back: with its partitioned column's date added and
    its timestamps to the millisecond, in the contract's column order."""
    values = dict(values)
    if table.read_mode == "incremental":
        partition = values[str(table.partition_column)]
        values[str(table.partitioned_column)] = (
            partition.date() if isinstance(partition, datetime) else partition
        )
    elif table.read_mode == "snapshot":
        values[str(table.partitioned_column)] = (now - timedelta(days=1)).date()
    for name, value in values.items():
        if isinstance(value, datetime):
            values[name] = value.replace(microsecond=value.microsecond // 1000 * 1000)
    return Row(**{name: values[name] for name in table.schema.fieldNames()})


@pytest.mark.parametrize("job_name", sorted(READ_BACK))
def test_jobs_read_reads_back_what_the_extract_wrote(
    job_name: str,
    spark: SparkSession,
    shop: pg8000.native.Connection,
    extracts: Extracts,
    test_dir: Path,
) -> None:
    """The job's own read() reads the extract's files, and checks them against the contract,
    and gets the table's rows unchanged; its other sources are written from its input rows."""
    table = READ_BACK[job_name]
    job = importlib.import_module(f"kpi_lakehouse.jobs.{job_name}.{job_name}_transformations")
    sources = importlib.import_module(f"tests.fixtures.{job_name}.sources").SOURCES
    rows = db_rows(shop, table.table, sources[job_name].rows)
    insert(shop, table.table, rows, datetime(2026, 11, 30))
    record = extracts.run(table, NOW)
    others = {alias: source for alias, source in sources.items() if alias != job_name}
    argv = write_sources(spark, others, test_dir / "sources")
    argv += [f"--{sources[job_name].argument}", f"{extracts.output(table)}/"]
    dates = processing_dates(others)
    if table.partitioned_column:
        dates[job_name] = record["metrics"]["dates_written"]

    read = job.read(job.parse_arguments(argv), dates)[job_name]

    columns = table.schema.fieldNames()
    assert sorted(read.select(columns).collect(), key=row_key) == sorted(
        (expected_row(values, table, NOW) for values in rows), key=row_key
    )
