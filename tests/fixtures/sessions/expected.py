"""Expected output rows of the sessions transformations.

One list per transformation. `engineering-automation generate expected-outputs` drafts each
empty list from the transformation's description and input rows, without seeing its code.
They are reviewed together with inputs.py: run
`make review JOB=sessions`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

AGGREGATE_SESSION_EVENTS_ROWS: list[Row] = [
    Row(
        session_id="7c1e9a04b2d64f58a3e0c97b15d2f86a",
        event_date=date(2026, 11, 2),
        first_event_time=datetime(2026, 11, 2, 19, 22, 41, 93000),
        last_event_time=datetime(2026, 11, 2, 19, 41, 3, 250000),
        first_mkt_channel="paid_search",
        customer_id="C0041877",
        last_event_type="purchase",
        order_id="ORD-000184233",
    ),
    Row(
        session_id="e40b6d2fa91c4387b5d0a6e2c8f71b39",
        event_date=date(2026, 10, 31),
        first_event_time=datetime(2026, 10, 31, 7, 58, 14, 516000),
        last_event_time=datetime(2026, 10, 31, 8, 12, 47, 802000),
        first_mkt_channel="direct",
        customer_id=None,
        last_event_type="add_to_cart",
        order_id=None,
    ),
    Row(
        session_id="1b2c3d4e5f60718293a4b5c6d7e8f901",
        event_date=date(2026, 10, 30),
        first_event_time=datetime(2026, 10, 30, 10, 15),
        last_event_time=datetime(2026, 10, 30, 10, 15),
        first_mkt_channel="direct",
        customer_id=None,
        last_event_type="page_view",
        order_id=None,
    ),
    Row(
        session_id="2c3d4e5f60718293a4b5c6d7e8f90112",
        event_date=date(2026, 10, 29),
        first_event_time=datetime(2026, 10, 29, 9, 0),
        last_event_time=datetime(2026, 10, 29, 9, 0),
        first_mkt_channel="direct",
        customer_id=None,
        last_event_type="page_view",
        order_id=None,
    ),
]
