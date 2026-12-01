"""Input rows for the fx_rates tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=fx_rates`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

FX_RATES_ROWS: list[Row] = [
    # C1 (join_fx_rates_to_date): Dates spine has Mon 2026-11-02 (rates published for PLN and SEK)
    #   and Tue 2026-11-03 (rate for PLN only); the date 2026-11-01 (Sunday) has no rate, so it
    #   joins as an all-null row.
    Row(
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.27310000"),
    ),
    # C1 (join_fx_rates_to_date): Dates spine has Mon 2026-11-02 (rates published for PLN and SEK)
    #   and Tue 2026-11-03 (rate for PLN only); the date 2026-11-01 (Sunday) has no rate, so it
    #   joins as an all-null row.
    Row(
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.52840000"),
    ),
    # C1 (join_fx_rates_to_date): Dates spine has Mon 2026-11-02 (rates published for PLN and SEK)
    #   and Tue 2026-11-03 (rate for PLN only); the date 2026-11-01 (Sunday) has no rate, so it
    #   joins as an all-null row.
    Row(
        rate_date=date(2026, 11, 3),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.28000000"),
    ),
    # C5 (dates): rows on two or more dates of the column the source is read by
    Row(
        rate_date=date(2026, 10, 15),
        base_currency="EUR",
        quote_currency="CHF",
        rate=Decimal("0.94170000"),
    ),
    # C5 (dates): rows on two or more dates of the column the source is read by
    Row(
        rate_date=date(2026, 10, 16),
        base_currency="EUR",
        quote_currency="CHF",
        rate=Decimal("0.94250000"),
    ),
]

DATES_ROWS: list[Row] = [
    # C1 (join_fx_rates_to_date): Dates spine has Mon 2026-11-02 (rates published for PLN and SEK)
    #   and Tue 2026-11-03 (rate for PLN only); the date 2026-11-01 (Sunday) has no rate, so it
    #   joins as an all-null row.
    Row(date=date(2026, 11, 1)),
    # C1 (join_fx_rates_to_date): Dates spine has Mon 2026-11-02 (rates published for PLN and SEK)
    #   and Tue 2026-11-03 (rate for PLN only); the date 2026-11-01 (Sunday) has no rate, so it
    #   joins as an all-null row.
    Row(date=date(2026, 11, 2)),
    # C1 (join_fx_rates_to_date): Dates spine has Mon 2026-11-02 (rates published for PLN and SEK)
    #   and Tue 2026-11-03 (rate for PLN only); the date 2026-11-01 (Sunday) has no rate, so it
    #   joins as an all-null row.
    Row(date=date(2026, 11, 3)),
    # C2 (fill_weekends_and_holidays): Weekend date 2026-11-01 comes out of the join as an all-null
    #   row; Tuesday 2026-11-03 has no SEK rate, so SEK carries forward from 2026-11-02. An extra
    #   weekend date 2026-11-07 (Saturday) is added to show a gap after the last rate.
    Row(date=date(2026, 11, 7)),
    # C3 (filter_unused_dates): The latest rate_date is 2026-11-03, so the cutoff is Wed 2026-11-04;
    #   dates on or after it are removed. Dates with no non-EUR rate are removed (2026-11-01 has
    #   only EUR). 2026-11-04 and 2026-11-05 are added as spine dates beyond the cutoff.
    Row(date=date(2026, 11, 4)),
    # C3 (filter_unused_dates): The latest rate_date is 2026-11-03, so the cutoff is Wed 2026-11-04;
    #   dates on or after it are removed. Dates with no non-EUR rate are removed (2026-11-01 has
    #   only EUR). 2026-11-04 and 2026-11-05 are added as spine dates beyond the cutoff.
    Row(date=date(2026, 11, 5)),
    # C4 (coalesce_rate_date): rate_date is coalesced with date: filled rows with a null rate_date
    #   take the date value; published rows keep their rate_date. Covered by the rows of earlier
    #   cases.
    Row(date=date(2026, 10, 30)),
]
