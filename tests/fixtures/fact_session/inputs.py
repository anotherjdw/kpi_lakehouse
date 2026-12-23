"""Input rows for the fact_session tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=fact_session`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

SESSIONS_ROWS: list[Row] = [
    # C1 (join_customer_data): A session whose event_date falls inside a customer version's validity
    #   (valid_to null) gets that version id; a session with a null customer_id and a session with a
    #   customer but no valid version (event_date before valid_from) keep customer_version_id null;
    #   a session on the valid_to date does not match the old version but matches the newer one, so
    #   each session appears once.
    Row(
        session_id="7c1e9a04b2d64f58a3e0c97b15d2f86a",
        event_date=date(2026, 9, 28),
        first_event_time=datetime(2026, 9, 28, 19, 22, 41, 93000),
        last_event_time=datetime(2026, 9, 28, 19, 41, 3, 250000),
        first_mkt_channel="paid_search",
        customer_id="C0041877",
        last_event_type="purchase",
        order_id="ORD-000184233",
    ),
    # C1 (join_customer_data): A session whose event_date falls inside a customer version's validity
    #   (valid_to null) gets that version id; a session with a null customer_id and a session with a
    #   customer but no valid version (event_date before valid_from) keep customer_version_id null;
    #   a session on the valid_to date does not match the old version but matches the newer one, so
    #   each session appears once.
    Row(
        session_id="e40b6d2fa91c4387b5d0a6e2c8f71b39",
        event_date=date(2026, 9, 28),
        first_event_time=datetime(2026, 9, 28, 8, 10, 12, 500000),
        last_event_time=datetime(2026, 9, 28, 8, 20),
        first_mkt_channel="email",
        customer_id=None,
        last_event_type="page_view",
        order_id=None,
    ),
    # C1 (join_customer_data): A session whose event_date falls inside a customer version's validity
    #   (valid_to null) gets that version id; a session with a null customer_id and a session with a
    #   customer but no valid version (event_date before valid_from) keep customer_version_id null;
    #   a session on the valid_to date does not match the old version but matches the newer one, so
    #   each session appears once.
    Row(
        session_id="a1b2c3d4e5f60718293a4b5c6d7e8f90",
        event_date=date(2026, 9, 10),
        first_event_time=datetime(2026, 9, 10, 10, 0),
        last_event_time=datetime(2026, 9, 10, 10, 5, 30),
        first_mkt_channel="direct",
        customer_id="C0003921",
        last_event_type="product_view",
        order_id=None,
    ),
    # C1 (join_customer_data): A session whose event_date falls inside a customer version's validity
    #   (valid_to null) gets that version id; a session with a null customer_id and a session with a
    #   customer but no valid version (event_date before valid_from) keep customer_version_id null;
    #   a session on the valid_to date does not match the old version but matches the newer one, so
    #   each session appears once.
    Row(
        session_id="b2c3d4e5f60718293a4b5c6d7e8f90a1",
        event_date=date(2026, 10, 1),
        first_event_time=datetime(2026, 10, 1, 12, 0),
        last_event_time=datetime(2026, 10, 1, 12, 10),
        first_mkt_channel="referral",
        customer_id="C0003921",
        last_event_type="add_to_cart",
        order_id=None,
    ),
    # C2 (create_date_key): A session on 2026-11-26 gives date_key 20261126 (month and day with two
    #   digits); the sessions of C1 give keys such as 20260928.
    Row(
        session_id="0a1b2c3d4e5f60718293a4b5c6d7e8f9",
        event_date=date(2026, 11, 26),
        first_event_time=datetime(2026, 11, 26, 23, 40),
        last_event_time=datetime(2026, 11, 26, 23, 55),
        first_mkt_channel="direct",
        customer_id=None,
        last_event_type="page_view",
        order_id=None,
    ),
    # C3 (create_converted_customer_flag): A session with an order_id is converted (true) and
    #   sessions without one are not (false); the sessions of C1 cover both, and this adds another
    #   purchase session.
    Row(
        session_id="c3d4e5f60718293a4b5c6d7e8f90a1b2",
        event_date=date(2026, 9, 26),
        first_event_time=datetime(2026, 9, 26, 7, 58, 14, 516000),
        last_event_time=datetime(2026, 9, 26, 8, 12, 47, 802000),
        first_mkt_channel="organic_search",
        customer_id=None,
        last_event_type="purchase",
        order_id="ORD-000007712",
    ),
    # C4 (rename_marketing_channel): A session with first_mkt_channel paid_social, which appears as
    #   mkt_channel in the output; the sessions of C1 and C3 show other channels.
    Row(
        session_id="1b2c3d4e5f60718293a4b5c6d7e8f90a",
        event_date=date(2026, 9, 29),
        first_event_time=datetime(2026, 9, 29, 11, 0),
        last_event_time=datetime(2026, 9, 29, 11, 20),
        first_mkt_channel="paid_social",
        customer_id="C0041877",
        last_event_type="begin_checkout",
        order_id=None,
    ),
    # C5 (optional columns): every optional column empty
    Row(
        session_id="d4e5f60718293a4b5c6d7e8f90a1b2c3",
        event_date=date(2026, 9, 25),
        first_event_time=datetime(2026, 9, 25, 9, 15),
        last_event_time=None,
        first_mkt_channel="direct",
        customer_id=None,
        last_event_type="page_view",
        order_id=None,
    ),
    # C6 (dates): rows on two or more dates of the column the source is read by
    Row(
        session_id="e5f60718293a4b5c6d7e8f90a1b2c3d4",
        event_date=date(2026, 9, 23),
        first_event_time=datetime(2026, 9, 23, 14, 0),
        last_event_time=datetime(2026, 9, 23, 14, 12),
        first_mkt_channel="affiliate",
        customer_id=None,
        last_event_type="begin_checkout",
        order_id=None,
    ),
    # C6 (dates): rows on two or more dates of the column the source is read by
    Row(
        session_id="f60718293a4b5c6d7e8f90a1b2c3d4e5",
        event_date=date(2026, 9, 24),
        first_event_time=datetime(2026, 9, 24, 16, 30),
        last_event_time=datetime(2026, 9, 24, 16, 45),
        first_mkt_channel="paid_social",
        customer_id=None,
        last_event_type="product_view",
        order_id=None,
    ),
]

DIM_CUSTOMER_ROWS: list[Row] = [
    # C1 (join_customer_data): A session whose event_date falls inside a customer version's validity
    #   (valid_to null) gets that version id; a session with a null customer_id and a session with a
    #   customer but no valid version (event_date before valid_from) keep customer_version_id null;
    #   a session on the valid_to date does not match the old version but matches the newer one, so
    #   each session appears once.
    Row(
        valid_from=date(2026, 9, 16),
        customer_id="C0041877",
        country_code="PL",
        postal_code="30-059",
        customer_segment="standard",
        marketing_opt_in=True,
        customer_version_id="e1c4a7d02b9f6e3a8c5d1f7b4e0a9c2d6f3b8e5a1c7d4f0b9e2a6c3d8f5b1e7a",
        birth_year=1988,
        valid_to=None,
        is_current=True,
    ),
    # C1 (join_customer_data): A session whose event_date falls inside a customer version's validity
    #   (valid_to null) gets that version id; a session with a null customer_id and a session with a
    #   customer but no valid version (event_date before valid_from) keep customer_version_id null;
    #   a session on the valid_to date does not match the old version but matches the newer one, so
    #   each session appears once.
    Row(
        valid_from=date(2026, 9, 15),
        customer_id="C0003921",
        country_code="SE",
        postal_code="211 45",
        customer_segment="standard",
        marketing_opt_in=False,
        customer_version_id="52d8f1b6e3a9c0d7f4b2e8a5c1d6f9b3e0a7c4d2f8b5e1a9c6d3f0b7e4a2c8d5",
        birth_year=1958,
        valid_to=date(2026, 10, 1),
        is_current=False,
    ),
    # C1 (join_customer_data): A session whose event_date falls inside a customer version's validity
    #   (valid_to null) gets that version id; a session with a null customer_id and a session with a
    #   customer but no valid version (event_date before valid_from) keep customer_version_id null;
    #   a session on the valid_to date does not match the old version but matches the newer one, so
    #   each session appears once.
    Row(
        valid_from=date(2026, 10, 1),
        customer_id="C0003921",
        country_code="SE",
        postal_code="211 45",
        customer_segment="plus",
        marketing_opt_in=True,
        customer_version_id="9a8b7c6d5e4f30211203f4e5d6c7b8a9908f7e6d5c4b3a291807f6e5d4c3b2a1",
        birth_year=1958,
        valid_to=None,
        is_current=True,
    ),
    # C5 (optional columns): every optional column empty
    Row(
        valid_from=date(2026, 9, 20),
        customer_id="C0050001",
        country_code=None,
        postal_code=None,
        customer_segment="business",
        marketing_opt_in=False,
        customer_version_id="1f2e3d4c5b6a79880716253443526170899a8b7c6d5e4f30211203f4e5d6c7b8",
        birth_year=None,
        valid_to=None,
        is_current=True,
    ),
    # C6 (dates): rows on two or more dates of the column the source is read by
    Row(
        valid_from=date(2026, 9, 21),
        customer_id="C0050002",
        country_code="DK",
        postal_code="8000",
        customer_segment="plus",
        marketing_opt_in=True,
        customer_version_id="2a3b4c5d6e7f80910a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f6071",
        birth_year=1990,
        valid_to=date(2026, 10, 28),
        is_current=False,
    ),
    # C6 (dates): rows on two or more dates of the column the source is read by
    Row(
        valid_from=date(2026, 9, 22),
        customer_id="C0050003",
        country_code="PL",
        postal_code="30-059",
        customer_segment="standard",
        marketing_opt_in=False,
        customer_version_id="3b4c5d6e7f8091a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f6071829",
        birth_year=1975,
        valid_to=date(2026, 11, 27),
        is_current=False,
    ),
]
