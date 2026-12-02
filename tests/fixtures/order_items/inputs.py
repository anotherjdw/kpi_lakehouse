"""Input rows for the order_items tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=order_items`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

ORDER_ITEMS_ROWS: list[Row] = [
    # C1 (join_order_data): an item whose order exists in orders (matching order_id and order_date)
    #   and an item with no matching order, kept with null rate
    Row(
        order_date=date(2026, 11, 2),
        order_id="ORD-000000001",
        line_number=1,
        product_id="P00412",
        quantity=2,
        unit_price=Decimal("59.95"),
        discount_amount=Decimal("12.00"),
        tax_rate=Decimal("0.1900"),
    ),
    # C1 (join_order_data): an item whose order exists in orders (matching order_id and order_date)
    #   and an item with no matching order, kept with null rate
    Row(
        order_date=date(2026, 11, 2),
        order_id="ORD-000000002",
        line_number=1,
        product_id="P00093",
        quantity=1,
        unit_price=Decimal("349.00"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.2500"),
    ),
    # C2 (create_gross_amount): a line with quantity 3 and a line discount, showing the discount is
    #   subtracted once from quantity * unit_price
    Row(
        order_date=date(2026, 11, 2),
        order_id="ORD-000000001",
        line_number=2,
        product_id="P00093",
        quantity=3,
        unit_price=Decimal("20.00"),
        discount_amount=Decimal("10.00"),
        tax_rate=Decimal("0.1900"),
    ),
    # C3 (create_net_amount): a line with 8.10% VAT, net is gross divided by 1.081
    Row(
        order_date=date(2026, 11, 2),
        order_id="ORD-000000001",
        line_number=3,
        product_id="P00412",
        quantity=1,
        unit_price=Decimal("108.10"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.0810"),
    ),
    # C4 (convert_gross_amount_to_euros): a line in a non-1 rate order, gross divided by the rate
    #   4.2731
    Row(
        order_date=date(2026, 11, 2),
        order_id="ORD-000000001",
        line_number=4,
        product_id="P00093",
        quantity=4,
        unit_price=Decimal("50.00"),
        discount_amount=Decimal("5.00"),
        tax_rate=Decimal("0.2500"),
    ),
    # C5 (convert_net_amount_to_euros): a line in an order with EUR rate 1, net equals
    #   net_amount_eur; on a second date
    Row(
        order_date=date(2026, 10, 12),
        order_id="ORD-000000003",
        line_number=1,
        product_id="P00412",
        quantity=2,
        unit_price=Decimal("59.95"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.1900"),
    ),
    # C7 (dates): rows on two or more dates of the column the source is read by
    Row(
        order_date=date(2026, 11, 5),
        order_id="ORD-000000006",
        line_number=1,
        product_id="P00093",
        quantity=1,
        unit_price=Decimal("349.00"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.1900"),
    ),
    # C7 (dates): rows on two or more dates of the column the source is read by
    Row(
        order_date=date(2026, 11, 6),
        order_id="ORD-000000005",
        line_number=1,
        product_id="P00412",
        quantity=2,
        unit_price=Decimal("59.95"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.1900"),
    ),
]

ORDERS_ROWS: list[Row] = [
    # C1 (join_order_data): an item whose order exists in orders (matching order_id and order_date)
    #   and an item with no matching order, kept with null rate
    Row(
        order_date=date(2026, 11, 2),
        export_date=date(2026, 11, 3),
        order_id="ORD-000000001",
        customer_id="C0041877",
        session_id="sess-example-0001",
        order_ts=datetime(2026, 11, 2, 9, 41, 17, 204000),
        order_status="paid",
        updated_at=datetime(2026, 11, 3, 14, 22, 8, 611000),
        currency_code="PLN",
        voucher_code="AUTUMN10",
        payment_method="card",
        shipping_country="PL",
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.27310000"),
        shipping_fee_eur=Decimal("4.90"),
    ),
    # C5 (convert_net_amount_to_euros): a line in an order with EUR rate 1, net equals
    #   net_amount_eur; on a second date
    Row(
        order_date=date(2026, 10, 12),
        export_date=date(2026, 10, 13),
        order_id="ORD-000000003",
        customer_id="C0003921",
        session_id="sess-example-0002",
        order_ts=datetime(2026, 10, 12, 21, 3, 55, 918000),
        order_status="delivered",
        updated_at=datetime(2026, 10, 15, 7, 10, 42, 37000),
        currency_code="EUR",
        voucher_code="WELCOME15",
        payment_method="paypal",
        shipping_country="DE",
        rate_date=date(2026, 10, 12),
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
        shipping_fee_eur=Decimal("0.00"),
    ),
    # C6 (optional columns): every optional column empty
    Row(
        order_date=date(2026, 11, 5),
        export_date=date(2026, 11, 6),
        order_id="ORD-000000004",
        customer_id="C0003921",
        session_id=None,
        order_ts=datetime(2026, 11, 5, 10, 0),
        order_status="placed",
        updated_at=datetime(2026, 11, 6, 8, 0),
        currency_code="EUR",
        voucher_code=None,
        payment_method="card",
        shipping_country="DE",
        rate_date=date(2026, 11, 5),
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
        shipping_fee_eur=Decimal("4.90"),
    ),
    # C7 (dates): rows on two or more dates of the column the source is read by
    Row(
        order_date=date(2026, 11, 5),
        export_date=date(2026, 11, 6),
        order_id="ORD-000000006",
        customer_id="C0003921",
        session_id="sess-example-0004",
        order_ts=datetime(2026, 11, 5, 11, 15),
        order_status="paid",
        updated_at=datetime(2026, 11, 6, 8, 30),
        currency_code="EUR",
        voucher_code="WELCOME15",
        payment_method="card",
        shipping_country="DE",
        rate_date=date(2026, 11, 5),
        base_currency="EUR",
        quote_currency="EUR",
        rate=Decimal("1.00000000"),
        shipping_fee_eur=Decimal("4.90"),
    ),
    # C7 (dates): rows on two or more dates of the column the source is read by
    Row(
        order_date=date(2026, 11, 6),
        export_date=date(2026, 11, 7),
        order_id="ORD-000000005",
        customer_id="C0041877",
        session_id="sess-example-0003",
        order_ts=datetime(2026, 11, 6, 12, 30),
        order_status="shipped",
        updated_at=datetime(2026, 11, 7, 9, 0),
        currency_code="SEK",
        voucher_code="AUTUMN10",
        payment_method="klarna_invoice",
        shipping_country="SE",
        rate_date=date(2026, 11, 6),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.20000000"),
        shipping_fee_eur=Decimal("4.90"),
    ),
]
