"""Input rows for the session_events tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=session_events`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

SESSION_EVENTS_ROWS: list[Row] = [
    # C1 (deduplicate_session_data): One event_id arrives twice as a retry with two different
    #   event_ts values (the later one is kept), and a separate event with a unique event_id stays
    #   as it is
    Row(
        event_date=date(2026, 11, 2),
        event_id="a1b2c3d4e5f60718293a4b5c6d7e8f90",
        event_ts=datetime(2026, 11, 2, 10, 0),
        session_id="7c1e9a04b2d64f58a3e0c97b15d2f86a",
        anonymous_id="3a9e17c40bd25f68",
        customer_id="C0041877",
        event_type="page_view",
        product_id=None,
        order_id=None,
        utm_source="google",
        utm_medium="cpc",
        utm_campaign="winter_boots_de",
        referrer_domain="google.com",
        device_type="desktop",
        country_code="DE",
    ),
    # C1 (deduplicate_session_data): One event_id arrives twice as a retry with two different
    #   event_ts values (the later one is kept), and a separate event with a unique event_id stays
    #   as it is
    Row(
        event_date=date(2026, 11, 2),
        event_id="a1b2c3d4e5f60718293a4b5c6d7e8f90",
        event_ts=datetime(2026, 11, 2, 10, 0, 5),
        session_id="7c1e9a04b2d64f58a3e0c97b15d2f86a",
        anonymous_id="3a9e17c40bd25f68",
        customer_id="C0041877",
        event_type="page_view",
        product_id=None,
        order_id=None,
        utm_source="google",
        utm_medium="cpc",
        utm_campaign="winter_boots_de",
        referrer_domain="google.com",
        device_type="desktop",
        country_code="DE",
    ),
    # C1 (deduplicate_session_data): One event_id arrives twice as a retry with two different
    #   event_ts values (the later one is kept), and a separate event with a unique event_id stays
    #   as it is
    Row(
        event_date=date(2026, 11, 2),
        event_id="b31f07c9e2a84d6590c1e7f3a5d82b46",
        event_ts=datetime(2026, 11, 2, 19, 22, 41, 93000),
        session_id="e40b6d2fa91c4387b5d0a6e2c8f71b39",
        anonymous_id="f0c2846e9a17d3b5",
        customer_id=None,
        event_type="product_view",
        product_id="P00412",
        order_id=None,
        utm_source="facebook",
        utm_medium="paid_social",
        utm_campaign="retargeting_nordics",
        referrer_domain=None,
        device_type="ios_app",
        country_code="DK",
    ),
    # C2 (derive_marketing_channel): Events for the other channels: affiliate, email, organic_search
    #   via referrer with no UTMs, referral via another referrer with no UTMs, direct with neither;
    #   the C1 events give paid_search and paid_social
    Row(
        event_date=date(2026, 11, 2),
        event_id="c0000000000000000000000000000001",
        event_ts=datetime(2026, 11, 2, 11, 0),
        session_id="1c1e9a04b2d64f58a3e0c97b15d2f861",
        anonymous_id="1a9e17c40bd25f68",
        customer_id=None,
        event_type="page_view",
        product_id=None,
        order_id=None,
        utm_source="partnerx",
        utm_medium="affiliate",
        utm_campaign="affiliate_q4",
        referrer_domain="partnerx.example",
        device_type="desktop",
        country_code="DE",
    ),
    # C2 (derive_marketing_channel): Events for the other channels: affiliate, email, organic_search
    #   via referrer with no UTMs, referral via another referrer with no UTMs, direct with neither;
    #   the C1 events give paid_search and paid_social
    Row(
        event_date=date(2026, 11, 2),
        event_id="c0000000000000000000000000000002",
        event_ts=datetime(2026, 11, 2, 11, 5),
        session_id="2c1e9a04b2d64f58a3e0c97b15d2f862",
        anonymous_id="2a9e17c40bd25f68",
        customer_id=None,
        event_type="page_view",
        product_id=None,
        order_id=None,
        utm_source="newsletter",
        utm_medium="email",
        utm_campaign="nov_newsletter",
        referrer_domain=None,
        device_type="mobile_web",
        country_code="CH",
    ),
    # C2 (derive_marketing_channel): Events for the other channels: affiliate, email, organic_search
    #   via referrer with no UTMs, referral via another referrer with no UTMs, direct with neither;
    #   the C1 events give paid_search and paid_social
    Row(
        event_date=date(2026, 11, 2),
        event_id="c0000000000000000000000000000003",
        event_ts=datetime(2026, 11, 2, 11, 10),
        session_id="3c1e9a04b2d64f58a3e0c97b15d2f863",
        anonymous_id="4a9e17c40bd25f68",
        customer_id=None,
        event_type="page_view",
        product_id=None,
        order_id=None,
        utm_source=None,
        utm_medium=None,
        utm_campaign=None,
        referrer_domain="google.com",
        device_type="desktop",
        country_code="DE",
    ),
    # C2 (derive_marketing_channel): Events for the other channels: affiliate, email, organic_search
    #   via referrer with no UTMs, referral via another referrer with no UTMs, direct with neither;
    #   the C1 events give paid_search and paid_social
    Row(
        event_date=date(2026, 11, 2),
        event_id="c0000000000000000000000000000004",
        event_ts=datetime(2026, 11, 2, 11, 15),
        session_id="4c1e9a04b2d64f58a3e0c97b15d2f864",
        anonymous_id="5a9e17c40bd25f68",
        customer_id=None,
        event_type="page_view",
        product_id=None,
        order_id=None,
        utm_source=None,
        utm_medium=None,
        utm_campaign=None,
        referrer_domain="laufblog.example",
        device_type="android_app",
        country_code="DK",
    ),
    # C2 (derive_marketing_channel): Events for the other channels: affiliate, email, organic_search
    #   via referrer with no UTMs, referral via another referrer with no UTMs, direct with neither;
    #   the C1 events give paid_search and paid_social
    Row(
        event_date=date(2026, 11, 2),
        event_id="c0000000000000000000000000000005",
        event_ts=datetime(2026, 11, 2, 11, 20),
        session_id="5c1e9a04b2d64f58a3e0c97b15d2f865",
        anonymous_id="6a9e17c40bd25f68",
        customer_id=None,
        event_type="page_view",
        product_id=None,
        order_id=None,
        utm_source=None,
        utm_medium=None,
        utm_campaign=None,
        referrer_domain=None,
        device_type="ios_app",
        country_code="DE",
    ),
    # C3 (optional columns): every optional column empty
    Row(
        event_date=date(2026, 11, 2),
        event_id="d0000000000000000000000000000001",
        event_ts=datetime(2026, 11, 2, 12, 0),
        session_id="6c1e9a04b2d64f58a3e0c97b15d2f866",
        anonymous_id="7a9e17c40bd25f68",
        customer_id=None,
        event_type="page_view",
        product_id=None,
        order_id=None,
        utm_source=None,
        utm_medium=None,
        utm_campaign=None,
        referrer_domain=None,
        device_type="desktop",
        country_code=None,
    ),
    # C4 (dates): rows on two or more dates of the column the source is read by
    Row(
        event_date=date(2026, 10, 31),
        event_id="e0000000000000000000000000000001",
        event_ts=datetime(2026, 10, 31, 7, 58, 14, 516000),
        session_id="7c1e9a04b2d64f58a3e0c97b15d2f867",
        anonymous_id="8a9e17c40bd25f68",
        customer_id="C0003921",
        event_type="purchase",
        product_id=None,
        order_id="ORD-000184233",
        utm_source=None,
        utm_medium=None,
        utm_campaign=None,
        referrer_domain=None,
        device_type="mobile_web",
        country_code="DE",
    ),
    # C4 (dates): rows on two or more dates of the column the source is read by
    Row(
        event_date=date(2026, 11, 1),
        event_id="e0000000000000000000000000000002",
        event_ts=datetime(2026, 11, 1, 9, 30),
        session_id="8c1e9a04b2d64f58a3e0c97b15d2f868",
        anonymous_id="9a9e17c40bd25f68",
        customer_id=None,
        event_type="page_view",
        product_id=None,
        order_id=None,
        utm_source=None,
        utm_medium=None,
        utm_campaign=None,
        referrer_domain=None,
        device_type="desktop",
        country_code="DE",
    ),
]
