"""Input rows for the marketing_spend tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=marketing_spend`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

MARKETING_SPEND_ROWS: list[Row] = [
    # C1 (join_fx_rates): A SEK spend row and a PLN spend row, each with a matching fx rate (same
    #   date and currency)
    Row(
        spend_date=date(2026, 11, 1),
        platform="google_ads",
        campaign_id="GA-2107",
        campaign_name="Winter Boots DE",
        utm_source="google",
        utm_medium="cpc",
        utm_campaign="winter_boots_de",
        impressions=48210,
        clicks=1872,
        spend_amount=Decimal("1152.84"),
        currency_code="SEK",
        reported_at=datetime(2026, 11, 2, 3, 15, 44, 2000),
    ),
    # C1 (join_fx_rates): A SEK spend row and a PLN spend row, each with a matching fx rate (same
    #   date and currency)
    Row(
        spend_date=date(2026, 11, 1),
        platform="meta",
        campaign_id="MT-5530",
        campaign_name="Retargeting Nordics",
        utm_source="facebook",
        utm_medium="paid_social",
        utm_campaign="retargeting_nordics",
        impressions=130597,
        clicks=2310,
        spend_amount=Decimal("427.31"),
        currency_code="PLN",
        reported_at=datetime(2026, 11, 2, 3, 20, 10),
    ),
    # C2 (keep_latest_restatement): The same date, platform and campaign reported twice; only the
    #   later reported_at is kept
    Row(
        spend_date=date(2026, 11, 2),
        platform="tiktok",
        campaign_id="TT-3301",
        campaign_name="Autumn Sneakers",
        utm_source="tiktok",
        utm_medium="paid_social",
        utm_campaign="autumn_sneakers",
        impressions=90000,
        clicks=1000,
        spend_amount=Decimal("500.00"),
        currency_code="SEK",
        reported_at=datetime(2026, 11, 3, 3, 15),
    ),
    # C2 (keep_latest_restatement): The same date, platform and campaign reported twice; only the
    #   later reported_at is kept
    Row(
        spend_date=date(2026, 11, 2),
        platform="tiktok",
        campaign_id="TT-3301",
        campaign_name="Autumn Sneakers",
        utm_source="tiktok",
        utm_medium="paid_social",
        utm_campaign="autumn_sneakers",
        impressions=92000,
        clicks=1040,
        spend_amount=Decimal("520.00"),
        currency_code="SEK",
        reported_at=datetime(2026, 11, 4, 3, 15),
    ),
    # C3 (convert_spend_amount_to_euros): A spend amount divided by its rate gives spend_amount_eur:
    #   1000.00 SEK / 10.00 = 100.00
    Row(
        spend_date=date(2026, 11, 3),
        platform="affiliate_network",
        campaign_id="AF-4012",
        campaign_name="Partner Deals",
        utm_source="awin",
        utm_medium="affiliate",
        utm_campaign="partner_deals",
        impressions=20000,
        clicks=300,
        spend_amount=Decimal("1000.00"),
        currency_code="SEK",
        reported_at=datetime(2026, 11, 4, 3, 15),
    ),
    # C4 (optional columns): every optional column empty
    Row(
        spend_date=date(2026, 11, 4),
        platform="newsletter_tool",
        campaign_id="NL-1001",
        campaign_name="Weekly Newsletter",
        utm_source=None,
        utm_medium=None,
        utm_campaign=None,
        impressions=15000,
        clicks=420,
        spend_amount=Decimal("200.00"),
        currency_code="SEK",
        reported_at=datetime(2026, 11, 5, 3, 15),
    ),
    # C5 (dates): rows on two or more dates of the column the source is read by
    Row(
        spend_date=date(2026, 11, 5),
        platform="google_ads",
        campaign_id="GA-2108",
        campaign_name="Summer Sandals DE",
        utm_source="google",
        utm_medium="cpc",
        utm_campaign="summer_sandals_de",
        impressions=30000,
        clicks=600,
        spend_amount=Decimal("300.00"),
        currency_code="SEK",
        reported_at=datetime(2026, 11, 6, 3, 15),
    ),
    # C5 (dates): rows on two or more dates of the column the source is read by
    Row(
        spend_date=date(2026, 11, 6),
        platform="google_ads",
        campaign_id="GA-2108",
        campaign_name="Summer Sandals DE",
        utm_source="google",
        utm_medium="cpc",
        utm_campaign="summer_sandals_de",
        impressions=31000,
        clicks=620,
        spend_amount=Decimal("310.00"),
        currency_code="SEK",
        reported_at=datetime(2026, 11, 7, 3, 15),
    ),
]

FX_RATES_ROWS: list[Row] = [
    # C1 (join_fx_rates): A SEK spend row and a PLN spend row, each with a matching fx rate (same
    #   date and currency)
    Row(
        rate_date=date(2026, 11, 1),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.52840000"),
    ),
    # C1 (join_fx_rates): A SEK spend row and a PLN spend row, each with a matching fx rate (same
    #   date and currency)
    Row(
        rate_date=date(2026, 11, 1),
        base_currency="EUR",
        quote_currency="PLN",
        rate=Decimal("4.27310000"),
    ),
    # C2 (keep_latest_restatement): The same date, platform and campaign reported twice; only the
    #   later reported_at is kept
    Row(
        rate_date=date(2026, 11, 2),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("10.00000000"),
    ),
    # C3 (convert_spend_amount_to_euros): A spend amount divided by its rate gives spend_amount_eur:
    #   1000.00 SEK / 10.00 = 100.00
    Row(
        rate_date=date(2026, 11, 3),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("10.00000000"),
    ),
    # C5 (dates): rows on two or more dates of the column the source is read by
    Row(
        rate_date=date(2026, 11, 4),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.50000000"),
    ),
    # C5 (dates): rows on two or more dates of the column the source is read by
    Row(
        rate_date=date(2026, 11, 5),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.55000000"),
    ),
    # C5 (dates): rows on two or more dates of the column the source is read by
    Row(
        rate_date=date(2026, 11, 6),
        base_currency="EUR",
        quote_currency="SEK",
        rate=Decimal("11.55000000"),
    ),
]
