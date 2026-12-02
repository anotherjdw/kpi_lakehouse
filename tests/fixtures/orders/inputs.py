"""Input rows for the orders tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=orders`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

ORDERS_ROWS: list[Row] = [
    # C1 (create_order_date): one order whose order_ts is late in the evening of 2026-11-02 UTC, so
    #   order_date is 2026-11-02
    Row(
        export_date=date(2026, 11, 3),
        order_id="ORD-000100001",
        customer_id="C0000001",
        session_id="7c1e9a04b2d64f58a3e0c97b15d2f86a",
        order_ts=datetime(2026, 11, 2, 23, 30, 15, 123000),
        order_status="paid",
        updated_at=datetime(2026, 11, 3, 8, 0),
        currency_code="PLN",
        shipping_fee=Decimal("8.54"),
        voucher_code="AUTUMN10",
        payment_method="card",
        shipping_country="PL",
        is_test_order=False,
    ),
    # C2 (keep_latest_status): order ORD-000100002 has an older placed version and a later shipped
    #   version, so only the later one stays; a test order is filtered out; the order of C1 is its
    #   own latest version
    Row(
        export_date=date(2026, 11, 3),
        order_id="ORD-000100002",
        customer_id="C0000002",
        session_id="e40b6d2fa91c4387b5d0a6e2c8f71b39",
        order_ts=datetime(2026, 11, 2, 10, 0),
        order_status="placed",
        updated_at=datetime(2026, 11, 2, 10, 5),
        currency_code="PLN",
        shipping_fee=Decimal("4.27"),
        voucher_code=None,
        payment_method="paypal",
        shipping_country="PL",
        is_test_order=False,
    ),
    # C2 (keep_latest_status): order ORD-000100002 has an older placed version and a later shipped
    #   version, so only the later one stays; a test order is filtered out; the order of C1 is its
    #   own latest version
    Row(
        export_date=date(2026, 11, 5),
        order_id="ORD-000100002",
        customer_id="C0000002",
        session_id="e40b6d2fa91c4387b5d0a6e2c8f71b39",
        order_ts=datetime(2026, 11, 2, 10, 0),
        order_status="shipped",
        updated_at=datetime(2026, 11, 5, 9, 0),
        currency_code="PLN",
        shipping_fee=Decimal("4.27"),
        voucher_code=None,
        payment_method="paypal",
        shipping_country="PL",
        is_test_order=False,
    ),
    # C2 (keep_latest_status): order ORD-000100002 has an older placed version and a later shipped
    #   version, so only the later one stays; a test order is filtered out; the order of C1 is its
    #   own latest version
    Row(
        export_date=date(2026, 11, 3),
        order_id="ORD-000100003",
        customer_id="C0000003",
        session_id=None,
        order_ts=datetime(2026, 11, 2, 12, 0),
        order_status="paid",
        updated_at=datetime(2026, 11, 3, 12, 0),
        currency_code="PLN",
        shipping_fee=Decimal("4.27"),
        voucher_code=None,
        payment_method="card",
        shipping_country="PL",
        is_test_order=True,
    ),
    # C3 (join_fx_rates): PLN rates exist for 2026-11-02 so the earlier orders match; an order in
    #   CHF on 2026-11-04 matches the CHF rate for its date
    Row(
        export_date=date(2026, 11, 5),
        order_id="ORD-000100004",
        customer_id="C0000004",
        session_id=None,
        order_ts=datetime(2026, 11, 4, 9, 0),
        order_status="paid",
        updated_at=datetime(2026, 11, 5, 9, 0),
        currency_code="CHF",
        shipping_fee=Decimal("5.00"),
        voucher_code=None,
        payment_method="bank_transfer",
        shipping_country="DE",
        is_test_order=False,
    ),
    # C4 (convert_shipping_fee): an order in SEK with a rate of 11.50000000 gets shipping_fee_eur =
    #   23.00 / 11.5 = 2.00; PLN orders of C1 and C2 convert too; a zero fee gives 0.00
    Row(
        export_date=date(2026, 11, 6),
        order_id="ORD-000100005",
        customer_id="C0000005",
        session_id=None,
        order_ts=datetime(2026, 11, 6, 7, 0),
        order_status="delivered",
        updated_at=datetime(2026, 11, 6, 18, 0),
        currency_code="SEK",
        shipping_fee=Decimal("23.00"),
        voucher_code="WELCOME15",
        payment_method="klarna_invoice",
        shipping_country="SE",
        is_test_order=False,
    ),
    # C4 (convert_shipping_fee): an order in SEK with a rate of 11.50000000 gets shipping_fee_eur =
    #   23.00 / 11.5 = 2.00; PLN orders of C1 and C2 convert too; a zero fee gives 0.00
    Row(
        export_date=date(2026, 11, 6),
        order_id="ORD-000100006",
        customer_id="C0000006",
        session_id=None,
        order_ts=datetime(2026, 11, 6, 8, 0),
        order_status="paid",
        updated_at=datetime(2026, 11, 6, 18, 30),
        currency_code="SEK",
        shipping_fee=Decimal("0.00"),
        voucher_code=None,
        payment_method="card",
        shipping_country="SE",
        is_test_order=False,
    ),
    # C5 (optional columns): every optional column empty
    Row(
        export_date=date(2026, 11, 7),
        order_id="ORD-000100007",
        customer_id="C0000007",
        session_id=None,
        order_ts=datetime(2026, 11, 7, 9, 0),
        order_status="placed",
        updated_at=datetime(2026, 11, 7, 9, 1),
        currency_code="EUR",
        shipping_fee=Decimal("4.90"),
        voucher_code=None,
        payment_method="card",
        shipping_country="DE",
        is_test_order=False,
    ),
    # C6 (dates): rows on two or more dates of the column the source is read by
    Row(
        export_date=date(2026, 11, 8),
        order_id="ORD-000100008",
        customer_id="C0000008",
        session_id=None,
        order_ts=datetime(2026, 11, 8, 9, 0),
        order_status="placed",
        updated_at=datetime(2026, 11, 8, 9, 1),
        currency_code="DKK",
        shipping_fee=Decimal("29.00"),
        voucher_code=None,
        payment_method="paypal",
        shipping_country="DK",
        is_test_order=False,
    ),
    # C6 (dates): rows on two or more dates of the column the source is read by
    Row(
        export_date=date(2026, 11, 9),
        order_id="ORD-000100009",
        customer_id="C0000009",
        session_id=None,
        order_ts=datetime(2026, 11, 8, 15, 0),
        order_status="placed",
        updated_at=datetime(2026, 11, 9, 9, 1),
        currency_code="DKK",
        shipping_fee=Decimal("29.00"),
        voucher_code=None,
        payment_method="paypal",
        shipping_country="DK",
        is_test_order=False,
    ),
]

FX_RATES_ROWS: list[Row] = [
    # C3 (join_fx_rates): PLN rates exist for 2026-11-02 so the earlier orders match; an order in
    #   CHF on 2026-11-04 matches the CHF rate for its date
    Row(
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.27000000"),
    ),
    # C3 (join_fx_rates): PLN rates exist for 2026-11-02 so the earlier orders match; an order in
    #   CHF on 2026-11-04 matches the CHF rate for its date
    Row(
        rate_date=date(2026, 11, 3),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.30000000"),
    ),
    # C3 (join_fx_rates): PLN rates exist for 2026-11-02 so the earlier orders match; an order in
    #   CHF on 2026-11-04 matches the CHF rate for its date
    Row(
        rate_date=date(2026, 11, 4),
        base_currency="EUR",
        quote_currency="CHF",
        rate=Decimal("0.94170000"),
    ),
    # C4 (convert_shipping_fee): an order in SEK with a rate of 11.50000000 gets shipping_fee_eur =
    #   23.00 / 11.5 = 2.00; PLN orders of C1 and C2 convert too; a zero fee gives 0.00
    Row(
        rate_date=date(2026, 11, 6),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.50000000"),
    ),
    # C5 (optional columns): every optional column empty
    Row(
        rate_date=date(2026, 11, 7),
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
    ),
    # C6 (dates): rows on two or more dates of the column the source is read by
    Row(
        rate_date=date(2026, 11, 7),
        base_currency="EUR",
        quote_currency="DKK",
        rate=Decimal("7.45000000"),
    ),
    # C6 (dates): rows on two or more dates of the column the source is read by
    Row(
        rate_date=date(2026, 11, 8),
        base_currency="EUR",
        quote_currency="DKK",
        rate=Decimal("7.46000000"),
    ),
]
