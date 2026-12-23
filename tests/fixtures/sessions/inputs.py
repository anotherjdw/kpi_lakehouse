"""Input rows for the sessions tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=sessions`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

SESSION_EVENTS_ROWS: list[Row] = [
    # C1 (aggregate_session_events): One session on one date with three events: the first has
    #   mkt_channel paid_search and no customer_id, the second has mkt_channel email and customer_id
    #   C0041877, the last has a null customer_id, mkt_channel direct and event_type purchase with
    #   an order_id. This shows the first and last event_ts, the first mkt_channel, the last
    #   event_type, the last non-null customer_id and the purchase order_id.
    Row(
        event_date=date(2026, 11, 2),
        event_id="b31f07c9e2a84d6590c1e7f3a5d82b46",
        event_ts=datetime(2026, 11, 2, 19, 22, 41, 93000),
        session_id="7c1e9a04b2d64f58a3e0c97b15d2f86a",
        anonymous_id="3a9e17c40bd25f68",
        customer_id=None,
        event_type="product_view",
        product_id="P00412",
        order_id=None,
        utm_source="google",
        utm_medium="cpc",
        utm_campaign="winter_boots_de",
        referrer_domain="google.com",
        device_type="desktop",
        country_code="DE",
        mkt_channel="paid_search",
    ),
    # C1 (aggregate_session_events): One session on one date with three events: the first has
    #   mkt_channel paid_search and no customer_id, the second has mkt_channel email and customer_id
    #   C0041877, the last has a null customer_id, mkt_channel direct and event_type purchase with
    #   an order_id. This shows the first and last event_ts, the first mkt_channel, the last
    #   event_type, the last non-null customer_id and the purchase order_id.
    Row(
        event_date=date(2026, 11, 2),
        event_id="5e8a2d01f7c94b3ea6d0b9c4127f8e53",
        event_ts=datetime(2026, 11, 2, 19, 30, 10, 250000),
        session_id="7c1e9a04b2d64f58a3e0c97b15d2f86a",
        anonymous_id="3a9e17c40bd25f68",
        customer_id="C0041877",
        event_type="add_to_cart",
        product_id="P00412",
        order_id=None,
        utm_source="newsletter",
        utm_medium="email",
        utm_campaign="retargeting_nordics",
        referrer_domain=None,
        device_type="desktop",
        country_code="DE",
        mkt_channel="email",
    ),
    # C1 (aggregate_session_events): One session on one date with three events: the first has
    #   mkt_channel paid_search and no customer_id, the second has mkt_channel email and customer_id
    #   C0041877, the last has a null customer_id, mkt_channel direct and event_type purchase with
    #   an order_id. This shows the first and last event_ts, the first mkt_channel, the last
    #   event_type, the last non-null customer_id and the purchase order_id.
    Row(
        event_date=date(2026, 11, 2),
        event_id="a1c4e7f0293b4d58b6a2c0d9e8f71a35",
        event_ts=datetime(2026, 11, 2, 19, 41, 3, 250000),
        session_id="7c1e9a04b2d64f58a3e0c97b15d2f86a",
        anonymous_id="3a9e17c40bd25f68",
        customer_id=None,
        event_type="purchase",
        product_id=None,
        order_id="ORD-000184233",
        utm_source=None,
        utm_medium=None,
        utm_campaign=None,
        referrer_domain=None,
        device_type="desktop",
        country_code="DE",
        mkt_channel="direct",
    ),
    # C2 (optional columns): every optional column empty
    Row(
        event_date=date(2026, 10, 31),
        event_id="c92d5e18a7b34f60918e2d4c6b0a7f13",
        event_ts=datetime(2026, 10, 31, 7, 58, 14, 516000),
        session_id="e40b6d2fa91c4387b5d0a6e2c8f71b39",
        anonymous_id="f0c2846e9a17d3b5",
        customer_id=None,
        event_type="page_view",
        product_id=None,
        order_id=None,
        utm_source=None,
        utm_medium=None,
        utm_campaign=None,
        referrer_domain=None,
        device_type="mobile_web",
        country_code=None,
        mkt_channel="direct",
    ),
    # C3 (dates): rows on two or more dates of the column the source is read by
    Row(
        event_date=date(2026, 10, 30),
        event_id="d4f81a3c5e6b4972a0c3b7e1f9d25a68",
        event_ts=datetime(2026, 10, 30, 10, 15),
        session_id="1b2c3d4e5f60718293a4b5c6d7e8f901",
        anonymous_id="3a9e17c40bd25f68",
        customer_id=None,
        event_type="page_view",
        product_id=None,
        order_id=None,
        utm_source=None,
        utm_medium=None,
        utm_campaign=None,
        referrer_domain=None,
        device_type="ios_app",
        country_code="DK",
        mkt_channel="direct",
    ),
    # C3 (dates): rows on two or more dates of the column the source is read by
    Row(
        event_date=date(2026, 10, 29),
        event_id="e7b2c4d6f8a04b1c9d3e5f7a1b2c3d4e",
        event_ts=datetime(2026, 10, 29, 9, 0),
        session_id="2c3d4e5f60718293a4b5c6d7e8f90112",
        anonymous_id="3a9e17c40bd25f68",
        customer_id=None,
        event_type="page_view",
        product_id=None,
        order_id=None,
        utm_source=None,
        utm_medium=None,
        utm_campaign=None,
        referrer_domain=None,
        device_type="ios_app",
        country_code="DK",
        mkt_channel="direct",
    ),
    # C4 (shared key): two rows with the same values in the output's key
    Row(
        event_date=date(2026, 10, 31),
        event_id="f6a3b9d2c1e84075b8d4a2c6e0f93b17",
        event_ts=datetime(2026, 10, 31, 8, 5),
        session_id="e40b6d2fa91c4387b5d0a6e2c8f71b39",
        anonymous_id="f0c2846e9a17d3b5",
        customer_id=None,
        event_type="product_view",
        product_id="P00093",
        order_id=None,
        utm_source=None,
        utm_medium=None,
        utm_campaign=None,
        referrer_domain=None,
        device_type="mobile_web",
        country_code=None,
        mkt_channel="email",
    ),
    # C4 (shared key): two rows with the same values in the output's key
    Row(
        event_date=date(2026, 10, 31),
        event_id="0a1b2c3d4e5f60718293a4b5c6d7e8f9",
        event_ts=datetime(2026, 10, 31, 8, 12, 47, 802000),
        session_id="e40b6d2fa91c4387b5d0a6e2c8f71b39",
        anonymous_id="f0c2846e9a17d3b5",
        customer_id=None,
        event_type="add_to_cart",
        product_id="P00093",
        order_id=None,
        utm_source=None,
        utm_medium=None,
        utm_campaign=None,
        referrer_domain=None,
        device_type="mobile_web",
        country_code=None,
        mkt_channel="email",
    ),
]
