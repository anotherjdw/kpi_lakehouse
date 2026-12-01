"""Input rows for the dim_customer tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=dim_customer`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

CUSTOMERS_ROWS: list[Row] = [
    # C1 (create_valid_to_column): Customer C0041877 has two versions (valid_from 2026-10-14 and
    #   2026-10-29), so the earlier one gets valid_to equal to the later valid_from and the latest
    #   gets null; customer C0003921 has a single version, so its valid_to is null.
    Row(
        snapshot_date=date(2026, 10, 14),
        customer_id="C0041877",
        email="9b74c9897bac770ffc029102a200c5de4f7a2f6e3c1d08b5e9a0f2d4c6b8e1a3",
        signup_ts=datetime(2024, 6, 4, 18, 27, 40, 512000),
        country_code="PL",
        postal_code="30-059",
        customer_segment="standard",
        marketing_opt_in=False,
        is_deleted=False,
        valid_from=date(2026, 10, 14),
        customer_version_id="e1c4a7d02b9f6e3a8c5d1f7b4e0a9c2d6f3b8e5a1c7d4f0b9e2a6c3d8f5b1e7a",
        birth_year=1988,
    ),
    # C1 (create_valid_to_column): Customer C0041877 has two versions (valid_from 2026-10-14 and
    #   2026-10-29), so the earlier one gets valid_to equal to the later valid_from and the latest
    #   gets null; customer C0003921 has a single version, so its valid_to is null.
    Row(
        snapshot_date=date(2026, 10, 29),
        customer_id="C0041877",
        email="9b74c9897bac770ffc029102a200c5de4f7a2f6e3c1d08b5e9a0f2d4c6b8e1a3",
        signup_ts=datetime(2024, 6, 4, 18, 27, 40, 512000),
        country_code="PL",
        postal_code="30-059",
        customer_segment="plus",
        marketing_opt_in=True,
        is_deleted=False,
        valid_from=date(2026, 10, 29),
        customer_version_id="52d8f1b6e3a9c0d7f4b2e8a5c1d6f9b3e0a7c4d2f8b5e1a9c6d3f0b7e4a2c8d5",
        birth_year=1988,
    ),
    # C1 (create_valid_to_column): Customer C0041877 has two versions (valid_from 2026-10-14 and
    #   2026-10-29), so the earlier one gets valid_to equal to the later valid_from and the latest
    #   gets null; customer C0003921 has a single version, so its valid_to is null.
    Row(
        snapshot_date=date(2026, 10, 29),
        customer_id="C0003921",
        email="3f0a6d82c1e94b7d5a2c8e6f0b4d9a1c7e5f3b2d8a6c4e0f9b1d7a3c5e8f2b6d",
        signup_ts=datetime(2026, 1, 27, 8, 5, 19, 90000),
        country_code="SE",
        postal_code="211 45",
        customer_segment="business",
        marketing_opt_in=True,
        is_deleted=False,
        valid_from=date(2026, 10, 29),
        customer_version_id="a7d3f0b9e2a6c3d8f5b1e7a4c1d6f9b3e0a7c4d2f8b5e1a9c6d3f0b7e4a2c8d1",
        birth_year=1972,
    ),
    # C2 (create_is_current_flag): Uses the rows of C1: the earlier C0041877 version has valid_to
    #   set, so is_current is false; the latest versions have null valid_to, so is_current is true.
    #   No rows added.
    Row(
        snapshot_date=date(2026, 11, 25),
        customer_id="C0050001",
        email="5c1d6f9b3e0a7c4d2f8b5e1a9c6d3f0b7e4a2c8d5e1c4a7d02b9f6e3a8c5d1f7b",
        signup_ts=datetime(2025, 3, 7, 9, 12),
        country_code="DK",
        postal_code="8000",
        customer_segment="standard",
        marketing_opt_in=False,
        is_deleted=False,
        valid_from=date(2026, 11, 25),
        customer_version_id="b2e8a5c1d6f9b3e0a7c4d2f8b5e1a9c6d3f0b7e4a2c8d552d8f1b6e3a9c0d7f4",
        birth_year=1958,
    ),
    # C3 (select_dimensions): Selection of output columns from the rows of earlier cases; the added
    #   customer C0050001 has a single current version.
    Row(
        snapshot_date=date(2026, 11, 25),
        customer_id="C0050002",
        email="7e4a2c8d5e1c4a7d02b9f6e3a8c5d1f7b5c1d6f9b3e0a7c4d2f8b5e1a9c6d3f0b",
        signup_ts=datetime(2025, 8, 13, 14, 30),
        country_code="SE",
        postal_code="211 45",
        customer_segment="plus",
        marketing_opt_in=True,
        is_deleted=False,
        valid_from=date(2026, 11, 25),
        customer_version_id="c4d2f8b5e1a9c6d3f0b7e4a2c8d552d8f1b6e3a9c0d7f4b2e8a5c1d6f9b3e0a7",
        birth_year=1990,
    ),
    # C4 (optional columns): every optional column empty
    Row(
        snapshot_date=date(2026, 10, 14),
        customer_id="C0060001",
        email=None,
        signup_ts=datetime(2025, 1, 3, 10, 0),
        country_code=None,
        postal_code=None,
        customer_segment="standard",
        marketing_opt_in=False,
        is_deleted=True,
        valid_from=date(2026, 10, 14),
        customer_version_id="d6f9b3e0a7c4d2f8b5e1a9c6d3f0b7e4a2c8d552d8f1b6e3a9c0d7f4b2e8a5c1",
        birth_year=None,
    ),
    # C5 (dates): rows on two or more dates of the column the source is read by
    Row(
        snapshot_date=date(2026, 10, 14),
        customer_id="C0070001",
        email="1a9c6d3f0b7e4a2c8d552d8f1b6e3a9c0d7f4b2e8a5c1d6f9b3e0a7c4d2f8b5e",
        signup_ts=datetime(2025, 4, 28, 12, 0),
        country_code="PL",
        postal_code="30-059",
        customer_segment="standard",
        marketing_opt_in=True,
        is_deleted=False,
        valid_from=date(2026, 10, 14),
        customer_version_id="e0a7c4d2f8b5e1a9c6d3f0b7e4a2c8d552d8f1b6e3a9c0d7f4b2e8a5c1d6f9b3",
        birth_year=1985,
    ),
    # C5 (dates): rows on two or more dates of the column the source is read by
    Row(
        snapshot_date=date(2026, 10, 29),
        customer_id="C0070002",
        email="2f8b5e1a9c6d3f0b7e4a2c8d552d8f1b6e3a9c0d7f4b2e8a5c1d6f9b3e0a7c4d",
        signup_ts=datetime(2025, 5, 30, 13, 0),
        country_code="DK",
        postal_code="8000",
        customer_segment="business",
        marketing_opt_in=False,
        is_deleted=False,
        valid_from=date(2026, 10, 29),
        customer_version_id="f8b5e1a9c6d3f0b7e4a2c8d552d8f1b6e3a9c0d7f4b2e8a5c1d6f9b3e0a7c4d2",
        birth_year=1975,
    ),
]
