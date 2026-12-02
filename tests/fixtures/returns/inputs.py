"""Input rows for the returns tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=returns`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

RETURNS_ROWS: list[Row] = [
    # C1 (create_updated_date_column): A returns row with updated_at 2026-05-03 10:15:20 gets
    #   update_date 2026-05-03 extracted from it.
    Row(
        export_date=date(2026, 5, 3),
        return_id="RET-00000001",
        order_id="ORD-000000001",
        line_number=1,
        product_id="P00001",
        requested_ts=datetime(2026, 5, 1, 9, 0),
        quantity_returned=1,
        refund_amount=Decimal("119.00"),
        return_reason="damaged",
        return_status="refunded",
        updated_at=datetime(2026, 5, 3, 10, 15, 20),
    ),
    # C2 (keep_latest_status): Return RET-00000002 has an older requested version and a later
    #   refunded version, so only the latest is kept. RET-00000003 is received and kept.
    #   RET-00000004 is requested and RET-00000005 is rejected, so both are dropped. RET-00000006
    #   has an old version about 60 days before its latest version, which lies outside the 45 day
    #   lookback.
    Row(
        export_date=date(2026, 5, 4),
        return_id="RET-00000002",
        order_id="ORD-000000002",
        line_number=1,
        product_id="P00002",
        requested_ts=datetime(2026, 5, 1, 8, 0),
        quantity_returned=1,
        refund_amount=None,
        return_reason="wrong_size",
        return_status="requested",
        updated_at=datetime(2026, 5, 1, 8, 0),
    ),
    # C2 (keep_latest_status): Return RET-00000002 has an older requested version and a later
    #   refunded version, so only the latest is kept. RET-00000003 is received and kept.
    #   RET-00000004 is requested and RET-00000005 is rejected, so both are dropped. RET-00000006
    #   has an old version about 60 days before its latest version, which lies outside the 45 day
    #   lookback.
    Row(
        export_date=date(2026, 5, 6),
        return_id="RET-00000002",
        order_id="ORD-000000002",
        line_number=1,
        product_id="P00002",
        requested_ts=datetime(2026, 5, 1, 8, 0),
        quantity_returned=1,
        refund_amount=Decimal("50.00"),
        return_reason="wrong_size",
        return_status="refunded",
        updated_at=datetime(2026, 5, 6, 12, 0),
    ),
    # C2 (keep_latest_status): Return RET-00000002 has an older requested version and a later
    #   refunded version, so only the latest is kept. RET-00000003 is received and kept.
    #   RET-00000004 is requested and RET-00000005 is rejected, so both are dropped. RET-00000006
    #   has an old version about 60 days before its latest version, which lies outside the 45 day
    #   lookback.
    Row(
        export_date=date(2026, 5, 5),
        return_id="RET-00000003",
        order_id="ORD-000000003",
        line_number=1,
        product_id="P00003",
        requested_ts=datetime(2026, 5, 2, 10, 0),
        quantity_returned=1,
        refund_amount=None,
        return_reason="changed_mind",
        return_status="received",
        updated_at=datetime(2026, 5, 5, 9, 30),
    ),
    # C2 (keep_latest_status): Return RET-00000002 has an older requested version and a later
    #   refunded version, so only the latest is kept. RET-00000003 is received and kept.
    #   RET-00000004 is requested and RET-00000005 is rejected, so both are dropped. RET-00000006
    #   has an old version about 60 days before its latest version, which lies outside the 45 day
    #   lookback.
    Row(
        export_date=date(2026, 5, 5),
        return_id="RET-00000004",
        order_id="ORD-000000004",
        line_number=1,
        product_id="P00004",
        requested_ts=datetime(2026, 5, 3, 11, 0),
        quantity_returned=1,
        refund_amount=None,
        return_reason="other",
        return_status="requested",
        updated_at=datetime(2026, 5, 5, 11, 0),
    ),
    # C2 (keep_latest_status): Return RET-00000002 has an older requested version and a later
    #   refunded version, so only the latest is kept. RET-00000003 is received and kept.
    #   RET-00000004 is requested and RET-00000005 is rejected, so both are dropped. RET-00000006
    #   has an old version about 60 days before its latest version, which lies outside the 45 day
    #   lookback.
    Row(
        export_date=date(2026, 5, 5),
        return_id="RET-00000005",
        order_id="ORD-000000005",
        line_number=1,
        product_id="P00005",
        requested_ts=datetime(2026, 5, 3, 12, 0),
        quantity_returned=1,
        refund_amount=None,
        return_reason="not_as_described",
        return_status="rejected",
        updated_at=datetime(2026, 5, 5, 12, 0),
    ),
    # C2 (keep_latest_status): Return RET-00000002 has an older requested version and a later
    #   refunded version, so only the latest is kept. RET-00000003 is received and kept.
    #   RET-00000004 is requested and RET-00000005 is rejected, so both are dropped. RET-00000006
    #   has an old version about 60 days before its latest version, which lies outside the 45 day
    #   lookback.
    Row(
        export_date=date(2026, 3, 1),
        return_id="RET-00000006",
        order_id="ORD-000000006",
        line_number=1,
        product_id="P00006",
        requested_ts=datetime(2026, 2, 28, 12, 0),
        quantity_returned=1,
        refund_amount=None,
        return_reason="damaged",
        return_status="received",
        updated_at=datetime(2026, 3, 1, 12, 0),
    ),
    # C2 (keep_latest_status): Return RET-00000002 has an older requested version and a later
    #   refunded version, so only the latest is kept. RET-00000003 is received and kept.
    #   RET-00000004 is requested and RET-00000005 is rejected, so both are dropped. RET-00000006
    #   has an old version about 60 days before its latest version, which lies outside the 45 day
    #   lookback.
    Row(
        export_date=date(2026, 5, 5),
        return_id="RET-00000006",
        order_id="ORD-000000006",
        line_number=1,
        product_id="P00006",
        requested_ts=datetime(2026, 2, 28, 12, 0),
        quantity_returned=1,
        refund_amount=Decimal("30.00"),
        return_reason="damaged",
        return_status="refunded",
        updated_at=datetime(2026, 5, 5, 12, 0),
    ),
    # C3 (join_order_items_data): A return matching an order item on order_id and line_number gets
    #   tax_rate and rate; a return with no matching order item is kept with nulls (RET-00000008
    #   matches an order but a different line).
    Row(
        export_date=date(2026, 5, 7),
        return_id="RET-00000007",
        order_id="ORD-000000007",
        line_number=2,
        product_id="P00007",
        requested_ts=datetime(2026, 5, 2, 8, 30),
        quantity_returned=1,
        refund_amount=Decimal("85.50"),
        return_reason="damaged",
        return_status="refunded",
        updated_at=datetime(2026, 5, 7, 8, 0),
    ),
    # C3 (join_order_items_data): A return matching an order item on order_id and line_number gets
    #   tax_rate and rate; a return with no matching order item is kept with nulls (RET-00000008
    #   matches an order but a different line).
    Row(
        export_date=date(2026, 5, 7),
        return_id="RET-00000008",
        order_id="ORD-000000007",
        line_number=5,
        product_id="P00008",
        requested_ts=datetime(2026, 5, 2, 9, 30),
        quantity_returned=1,
        refund_amount=Decimal("20.00"),
        return_reason="other",
        return_status="refunded",
        updated_at=datetime(2026, 5, 7, 9, 0),
    ),
    # C4 (convert_refund_amount): A refunded return with rate 2.00 gives refund_amount_eur =
    #   refund_amount / rate; a received return with null refund_amount gives null; RET-00000007
    #   from C3 is also converted.
    Row(
        export_date=date(2026, 5, 8),
        return_id="RET-00000009",
        order_id="ORD-000000009",
        line_number=1,
        product_id="P00009",
        requested_ts=datetime(2026, 5, 3, 8, 0),
        quantity_returned=1,
        refund_amount=Decimal("200.00"),
        return_reason="changed_mind",
        return_status="refunded",
        updated_at=datetime(2026, 5, 8, 8, 0),
    ),
    # C4 (convert_refund_amount): A refunded return with rate 2.00 gives refund_amount_eur =
    #   refund_amount / rate; a received return with null refund_amount gives null; RET-00000007
    #   from C3 is also converted.
    Row(
        export_date=date(2026, 5, 8),
        return_id="RET-00000010",
        order_id="ORD-000000009",
        line_number=2,
        product_id="P00010",
        requested_ts=datetime(2026, 5, 3, 8, 10),
        quantity_returned=1,
        refund_amount=None,
        return_reason="wrong_size",
        return_status="received",
        updated_at=datetime(2026, 5, 8, 8, 10),
    ),
    # C5 (compute_net_refund): A refunded return with refund_amount_eur 119.00 and tax_rate 0.1900
    #   gives net_refund_eur 100.00; a received return with null refund_amount_eur gives null net.
    Row(
        export_date=date(2026, 5, 9),
        return_id="RET-00000011",
        order_id="ORD-000000011",
        line_number=1,
        product_id="P00011",
        requested_ts=datetime(2026, 5, 4, 8, 0),
        quantity_returned=1,
        refund_amount=Decimal("119.00"),
        return_reason="not_as_described",
        return_status="refunded",
        updated_at=datetime(2026, 5, 9, 8, 0),
    ),
    # C5 (compute_net_refund): A refunded return with refund_amount_eur 119.00 and tax_rate 0.1900
    #   gives net_refund_eur 100.00; a received return with null refund_amount_eur gives null net.
    Row(
        export_date=date(2026, 5, 9),
        return_id="RET-00000012",
        order_id="ORD-000000011",
        line_number=2,
        product_id="P00012",
        requested_ts=datetime(2026, 5, 4, 8, 10),
        quantity_returned=1,
        refund_amount=None,
        return_reason="damaged",
        return_status="received",
        updated_at=datetime(2026, 5, 9, 8, 10),
    ),
    # C6 (optional columns): every optional column empty
    Row(
        export_date=date(2026, 5, 10),
        return_id="RET-00000013",
        order_id="ORD-000000013",
        line_number=1,
        product_id="P00013",
        requested_ts=datetime(2026, 5, 5, 8, 0),
        quantity_returned=1,
        refund_amount=None,
        return_reason="other",
        return_status="received",
        updated_at=datetime(2026, 5, 10, 8, 0),
    ),
    # C7 (dates): rows on two or more dates of the column the source is read by
    Row(
        export_date=date(2026, 5, 11),
        return_id="RET-00000014",
        order_id="ORD-000000014",
        line_number=1,
        product_id="P00014",
        requested_ts=datetime(2026, 5, 6, 8, 0),
        quantity_returned=1,
        refund_amount=Decimal("40.00"),
        return_reason="wrong_size",
        return_status="refunded",
        updated_at=datetime(2026, 5, 11, 8, 0),
    ),
    # C7 (dates): rows on two or more dates of the column the source is read by
    Row(
        export_date=date(2026, 5, 12),
        return_id="RET-00000015",
        order_id="ORD-000000015",
        line_number=1,
        product_id="P00015",
        requested_ts=datetime(2026, 5, 7, 8, 0),
        quantity_returned=1,
        refund_amount=Decimal("25.00"),
        return_reason="changed_mind",
        return_status="refunded",
        updated_at=datetime(2026, 5, 12, 8, 0),
    ),
]

ORDER_ITEMS_ROWS: list[Row] = [
    # C1 (create_updated_date_column): A returns row with updated_at 2026-05-03 10:15:20 gets
    #   update_date 2026-05-03 extracted from it.
    Row(
        order_date=date(2026, 4, 20),
        order_id="ORD-000000001",
        line_number=1,
        product_id="P00001",
        quantity=2,
        unit_price=Decimal("119.00"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.1900"),
        rate=Decimal("1.00000000"),
        gross_amount_eur=Decimal("238.00"),
        net_amount_eur=Decimal("200.00"),
    ),
    # C2 (keep_latest_status): Return RET-00000002 has an older requested version and a later
    #   refunded version, so only the latest is kept. RET-00000003 is received and kept.
    #   RET-00000004 is requested and RET-00000005 is rejected, so both are dropped. RET-00000006
    #   has an old version about 60 days before its latest version, which lies outside the 45 day
    #   lookback.
    Row(
        order_date=date(2026, 4, 25),
        order_id="ORD-000000002",
        line_number=1,
        product_id="P00002",
        quantity=1,
        unit_price=Decimal("50.00"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.2000"),
        rate=Decimal("1.00000000"),
        gross_amount_eur=Decimal("50.00"),
        net_amount_eur=Decimal("41.67"),
    ),
    # C3 (join_order_items_data): A return matching an order item on order_id and line_number gets
    #   tax_rate and rate; a return with no matching order item is kept with nulls (RET-00000008
    #   matches an order but a different line).
    Row(
        order_date=date(2026, 4, 28),
        order_id="ORD-000000007",
        line_number=2,
        product_id="P00007",
        quantity=3,
        unit_price=Decimal("95.00"),
        discount_amount=Decimal("10.00"),
        tax_rate=Decimal("0.1900"),
        rate=Decimal("1.50000000"),
        gross_amount_eur=Decimal("183.33"),
        net_amount_eur=Decimal("154.06"),
    ),
    # C4 (convert_refund_amount): A refunded return with rate 2.00 gives refund_amount_eur =
    #   refund_amount / rate; a received return with null refund_amount gives null; RET-00000007
    #   from C3 is also converted.
    Row(
        order_date=date(2026, 4, 30),
        order_id="ORD-000000009",
        line_number=1,
        product_id="P00009",
        quantity=1,
        unit_price=Decimal("200.00"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.2500"),
        rate=Decimal("2.00000000"),
        gross_amount_eur=Decimal("100.00"),
        net_amount_eur=Decimal("80.00"),
    ),
    # C4 (convert_refund_amount): A refunded return with rate 2.00 gives refund_amount_eur =
    #   refund_amount / rate; a received return with null refund_amount gives null; RET-00000007
    #   from C3 is also converted.
    Row(
        order_date=date(2026, 4, 30),
        order_id="ORD-000000009",
        line_number=2,
        product_id="P00010",
        quantity=1,
        unit_price=Decimal("60.00"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.0810"),
        rate=Decimal("2.00000000"),
        gross_amount_eur=Decimal("30.00"),
        net_amount_eur=Decimal("27.75"),
    ),
    # C5 (compute_net_refund): A refunded return with refund_amount_eur 119.00 and tax_rate 0.1900
    #   gives net_refund_eur 100.00; a received return with null refund_amount_eur gives null net.
    Row(
        order_date=date(2026, 5, 1),
        order_id="ORD-000000011",
        line_number=1,
        product_id="P00011",
        quantity=1,
        unit_price=Decimal("119.00"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.1900"),
        rate=Decimal("1.00000000"),
        gross_amount_eur=Decimal("119.00"),
        net_amount_eur=Decimal("100.00"),
    ),
    # C5 (compute_net_refund): A refunded return with refund_amount_eur 119.00 and tax_rate 0.1900
    #   gives net_refund_eur 100.00; a received return with null refund_amount_eur gives null net.
    Row(
        order_date=date(2026, 5, 1),
        order_id="ORD-000000011",
        line_number=2,
        product_id="P00012",
        quantity=1,
        unit_price=Decimal("50.00"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.1900"),
        rate=Decimal("1.00000000"),
        gross_amount_eur=Decimal("50.00"),
        net_amount_eur=Decimal("42.02"),
    ),
    # C6 (optional columns): every optional column empty
    Row(
        order_date=date(2026, 5, 2),
        order_id="ORD-000000013",
        line_number=1,
        product_id="P00013",
        quantity=1,
        unit_price=Decimal("40.00"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.1900"),
        rate=None,
        gross_amount_eur=None,
        net_amount_eur=None,
    ),
    # C7 (dates): rows on two or more dates of the column the source is read by
    Row(
        order_date=date(2026, 5, 3),
        order_id="ORD-000000014",
        line_number=1,
        product_id="P00014",
        quantity=1,
        unit_price=Decimal("40.00"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.1900"),
        rate=Decimal("1.00000000"),
        gross_amount_eur=Decimal("40.00"),
        net_amount_eur=Decimal("33.61"),
    ),
    # C7 (dates): rows on two or more dates of the column the source is read by
    Row(
        order_date=date(2026, 5, 4),
        order_id="ORD-000000015",
        line_number=1,
        product_id="P00015",
        quantity=1,
        unit_price=Decimal("25.00"),
        discount_amount=Decimal("0.00"),
        tax_rate=Decimal("0.1900"),
        rate=Decimal("1.00000000"),
        gross_amount_eur=Decimal("25.00"),
        net_amount_eur=Decimal("21.01"),
    ),
]
