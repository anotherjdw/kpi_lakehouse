"""Expected output rows of the fx_rates transformations.

One list per transformation. `engineering-automation generate expected-outputs` drafts each
empty list from the transformation's description and input rows, without seeing its code.
They are reviewed together with inputs.py: run
`make review JOB=fx_rates`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

JOIN_FX_RATES_TO_DATE_ROWS: list[Row] = [
    Row(rate_date=None, base_currency=None, quote_currency=None, rate=None, date=date(2026, 11, 1)),
    Row(
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.27310000"),
        date=date(2026, 11, 2),
    ),
    Row(
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.52840000"),
        date=date(2026, 11, 2),
    ),
    Row(
        rate_date=date(2026, 11, 3),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.28000000"),
        date=date(2026, 11, 3),
    ),
    Row(rate_date=None, base_currency=None, quote_currency=None, rate=None, date=date(2026, 11, 7)),
    Row(rate_date=None, base_currency=None, quote_currency=None, rate=None, date=date(2026, 11, 4)),
    Row(rate_date=None, base_currency=None, quote_currency=None, rate=None, date=date(2026, 11, 5)),
    Row(
        rate_date=None, base_currency=None, quote_currency=None, rate=None, date=date(2026, 10, 30)
    ),
]

FILL_WEEKENDS_AND_HOLIDAYS_ROWS: list[Row] = [
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="PLN",
        rate=None,
        date=date(2026, 10, 30),
    ),
    Row(
        rate_date=None, base_currency="EUR", quote_currency="PLN", rate=None, date=date(2026, 11, 1)
    ),
    Row(
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.27310000"),
        date=date(2026, 11, 2),
    ),
    Row(
        rate_date=date(2026, 11, 3),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.28000000"),
        date=date(2026, 11, 3),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.28000000"),
        date=date(2026, 11, 4),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.28000000"),
        date=date(2026, 11, 5),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.28000000"),
        date=date(2026, 11, 7),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="SEK",
        rate=None,
        date=date(2026, 10, 30),
    ),
    Row(
        rate_date=None, base_currency="EUR", quote_currency="SEK", rate=None, date=date(2026, 11, 1)
    ),
    Row(
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.52840000"),
        date=date(2026, 11, 2),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.52840000"),
        date=date(2026, 11, 3),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.52840000"),
        date=date(2026, 11, 4),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.52840000"),
        date=date(2026, 11, 5),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.52840000"),
        date=date(2026, 11, 7),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
        date=date(2026, 10, 30),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
        date=date(2026, 11, 1),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
        date=date(2026, 11, 2),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
        date=date(2026, 11, 3),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
        date=date(2026, 11, 4),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
        date=date(2026, 11, 5),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
        date=date(2026, 11, 7),
    ),
]

FILTER_UNUSED_DATES_ROWS: list[Row] = [
    Row(
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.27310000"),
        date=date(2026, 11, 2),
    ),
    Row(
        rate_date=date(2026, 11, 3),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.28000000"),
        date=date(2026, 11, 3),
    ),
    Row(
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.52840000"),
        date=date(2026, 11, 2),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.52840000"),
        date=date(2026, 11, 3),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
        date=date(2026, 11, 2),
    ),
    Row(
        rate_date=None,
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
        date=date(2026, 11, 3),
    ),
]

COALESCE_RATE_DATE_ROWS: list[Row] = [
    Row(
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.27310000"),
    ),
    Row(
        rate_date=date(2026, 11, 3),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.28000000"),
    ),
    Row(
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.52840000"),
    ),
    Row(
        rate_date=date(2026, 11, 3),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.52840000"),
    ),
    Row(
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
    ),
    Row(
        rate_date=date(2026, 11, 3),
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
    ),
]
