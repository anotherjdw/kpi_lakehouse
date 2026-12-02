"""Input rows for the dim_dates tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=dim_dates`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

DATES_ROWS: list[Row] = [
    # C1 (create_date_key): A single ordinary date, 2026-11-02, which is converted to the integer
    #   key 20261102
    Row(date=date(2026, 11, 2)),
    # C2 (create_year_column): A date in a different year (2024-03-15), so the year is extracted
    #   separately from the date of C1
    Row(date=date(2024, 3, 15)),
    # C3 (create_quarter_column): One date in each quarter not yet covered: Q1 is 2024-03-15 from
    #   C2, Q4 is 2026-11-02 from C1; adds Q2 and Q3 dates
    Row(date=date(2026, 5, 20)),
    # C3 (create_quarter_column): One date in each quarter not yet covered: Q1 is 2024-03-15 from
    #   C2, Q4 is 2026-11-02 from C1; adds Q2 and Q3 dates
    Row(date=date(2026, 8, 9)),
    # C4 (create_month_column): Months 1 and 12 are not yet covered; adds a January date and a
    #   December date, while earlier cases give other months
    Row(date=date(2026, 1, 10)),
    # C4 (create_month_column): Months 1 and 12 are not yet covered; adds a January date and a
    #   December date, while earlier cases give other months
    Row(date=date(2025, 12, 25)),
    # C5 (create_iso_week_column): Dates where the ISO week differs from the calendar year:
    #   2027-01-01 belongs to ISO week 53 of 2026, and 2024-12-30 belongs to ISO week 1 of 2025
    Row(date=date(2027, 1, 1)),
    # C5 (create_iso_week_column): Dates where the ISO week differs from the calendar year:
    #   2027-01-01 belongs to ISO week 53 of 2026, and 2024-12-30 belongs to ISO week 1 of 2025
    Row(date=date(2024, 12, 30)),
    # C6 (create_weekday_column): Monday (2026-11-02 in C1) and Sunday (2026-11-08) cover the
    #   weekday range ends; adds a Sunday and a Wednesday
    Row(date=date(2026, 11, 8)),
    # C6 (create_weekday_column): Monday (2026-11-02 in C1) and Sunday (2026-11-08) cover the
    #   weekday range ends; adds a Sunday and a Wednesday
    Row(date=date(2026, 10, 14)),
    # C7 (create_weekend_flag): A Saturday (weekday 6) is added; Sunday 2026-11-08 from C6 is a
    #   weekend day and Monday 2026-11-02 and Wednesday 2026-10-14 are weekdays
    Row(date=date(2026, 11, 7)),
    # C8 (create_month_start_column): A date in the middle of February, 2026-02-17, whose month
    #   starts on 2026-02-01; the first-day date 2026-03-01 is also added
    Row(date=date(2026, 2, 17)),
    # C8 (create_month_start_column): A date in the middle of February, 2026-02-17, whose month
    #   starts on 2026-02-01; the first-day date 2026-03-01 is also added
    Row(date=date(2026, 3, 1)),
    # C9 (create_month_end_column): Month ends of different lengths: a leap-year February
    #   (2024-02-10, ends the 29th), a 30-day month (2026-04-30), and a 31-day month (2026-07-04)
    Row(date=date(2024, 2, 10)),
    # C9 (create_month_end_column): Month ends of different lengths: a leap-year February
    #   (2024-02-10, ends the 29th), a 30-day month (2026-04-30), and a 31-day month (2026-07-04)
    Row(date=date(2026, 4, 30)),
    # C9 (create_month_end_column): Month ends of different lengths: a leap-year February
    #   (2024-02-10, ends the 29th), a 30-day month (2026-04-30), and a 31-day month (2026-07-04)
    Row(date=date(2026, 7, 4)),
]
