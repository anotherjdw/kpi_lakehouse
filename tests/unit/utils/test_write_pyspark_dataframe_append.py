"""`write_pyspark_dataframe` as the extracts call it: JSON Lines, added beside the files there.

Written to a local folder through the same Spark writer Glue uses for S3, and read back the way
a job's read() reads a jsonl source. Spark writes one file per task, so each DataFrame here is
built in one partition, as an extract's JDBC read is.
"""

from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from kpi_lakehouse.utils.dataframes import create_pyspark_dataframe, write_pyspark_dataframe

SCHEMA = StructType(
    [
        StructField("export_date", DateType(), nullable=False),
        StructField("order_id", StringType(), nullable=False),
        StructField("voucher_code", StringType(), nullable=True),
        StructField("shipping_fee", DecimalType(12, 2), nullable=False),
        StructField(
            "updated_at",
            TimestampType(),
            nullable=False,
            metadata={"format": "yyyy-MM-dd'T'HH:mm:ss.SSSXXX", "timezone": True},
        ),
    ]
)

FIRST = Row(
    export_date=date(2026, 11, 2),
    order_id="ORD-000000001",
    voucher_code=None,
    shipping_fee=Decimal("4.90"),
    updated_at=datetime(2026, 11, 2, 10, 0, 1, 123000),
)
SECOND = Row(
    export_date=date(2026, 11, 2),
    order_id="ORD-000000002",
    voucher_code="AUTUMN10",
    shipping_fee=Decimal("0.00"),
    updated_at=datetime(2026, 11, 2, 11, 0),
)


def one_partition(spark: SparkSession, rows: list[Row], schema: StructType) -> DataFrame:
    """A DataFrame of the rows in one partition, as an extract reads a table."""
    return spark.createDataFrame(rows, schema).coalesce(1)


def data_files(folder: Path) -> list[Path]:
    """The files Spark reads in a folder: not its `_SUCCESS` marker or checksum files."""
    return sorted(p for p in folder.iterdir() if not p.name.startswith(("_", ".")))


def test_append_adds_a_file_and_keeps_the_ones_there(spark: SparkSession, test_dir: Path) -> None:
    """A second append writes a second file into the date folder, and the first stays."""
    base = test_dir / "orders"
    write_pyspark_dataframe(
        one_partition(spark, [FIRST], SCHEMA),
        str(base),
        "jsonl",
        "export_date",
        mode="append",
        schema=SCHEMA,
    )
    write_pyspark_dataframe(
        one_partition(spark, [SECOND], SCHEMA),
        str(base),
        "jsonl",
        "export_date",
        mode="append",
        schema=SCHEMA,
    )

    assert [p.name for p in base.iterdir() if p.is_dir()] == ["export_date=2026-11-02"]
    assert len(data_files(base / "export_date=2026-11-02")) == 2
    read_back = create_pyspark_dataframe(
        spark, str(base), SCHEMA, "jsonl", ["2026-11-02"], "export_date"
    )
    assert sorted(read_back.select(SCHEMA.fieldNames()).collect()) == sorted([FIRST, SECOND])


def test_append_writes_values_as_the_reader_reads_them(spark: SparkSession, test_dir: Path) -> None:
    """Decimals stay exact, timestamps keep their milliseconds in the contract's format, nulls
    are written out, and the partition column is only in the folder name."""
    base = test_dir / "orders"
    write_pyspark_dataframe(
        one_partition(spark, [FIRST], SCHEMA),
        str(base),
        "jsonl",
        "export_date",
        mode="append",
        schema=SCHEMA,
    )

    (file,) = data_files(base / "export_date=2026-11-02")
    assert file.read_text(encoding="utf-8") == (
        '{"order_id":"ORD-000000001","voucher_code":null,"shipping_fee":4.90,'
        '"updated_at":"2026-11-02T10:00:01.123Z"}\n'
    )


def test_append_without_partition_writes_into_the_root_folder(
    spark: SparkSession, test_dir: Path
) -> None:
    """An unpartitioned dataset's files go straight into its folder."""
    schema = StructType([StructField("category_id", StringType(), nullable=False)])
    base = test_dir / "categories"
    write_pyspark_dataframe(
        one_partition(spark, [Row(category_id="CAT-0001")], schema),
        str(base),
        "jsonl",
        mode="append",
        schema=schema,
    )

    (file,) = data_files(base)
    assert file.read_text(encoding="utf-8") == '{"category_id":"CAT-0001"}\n'


def test_jsonl_write_needs_the_contracts_schema(spark: SparkSession, test_dir: Path) -> None:
    """Without the schema the formats are unknown, so a jsonl write is refused."""
    with pytest.raises(ValueError, match="needs the contract's schema"):
        write_pyspark_dataframe(
            one_partition(spark, [FIRST], SCHEMA), str(test_dir / "orders"), "jsonl", mode="append"
        )
