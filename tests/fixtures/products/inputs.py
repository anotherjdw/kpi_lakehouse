"""Input rows for the products tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=products`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

PRODUCTS_ROWS: list[Row] = [
    # C1 (create_tracked_columns): Product P00001 on three consecutive snapshots: first row is a
    #   version start (no previous row), the second is identical to the first (no change), the third
    #   changes list_price_eur. Product P00002 on the same dates changes cost_price_eur on day 2,
    #   category_id on day 3 and is_active on day 3, so each tracked column is shown to trigger a
    #   change.
    Row(
        snapshot_date=date(2026, 10, 1),
        product_id="P00001",
        sku="SKU-SP-000001",
        product_name="Trail Runner 2",
        brand="Nordwind",
        category_id="CAT-0031",
        list_price_eur=Decimal("89.95"),
        cost_price_eur=Decimal("31.20"),
        is_active=True,
        launched_date=date(2026, 4, 1),
    ),
    # C1 (create_tracked_columns): Product P00001 on three consecutive snapshots: first row is a
    #   version start (no previous row), the second is identical to the first (no change), the third
    #   changes list_price_eur. Product P00002 on the same dates changes cost_price_eur on day 2,
    #   category_id on day 3 and is_active on day 3, so each tracked column is shown to trigger a
    #   change.
    Row(
        snapshot_date=date(2026, 10, 2),
        product_id="P00001",
        sku="SKU-SP-000001",
        product_name="Trail Runner 2",
        brand="Nordwind",
        category_id="CAT-0031",
        list_price_eur=Decimal("89.95"),
        cost_price_eur=Decimal("31.20"),
        is_active=True,
        launched_date=date(2026, 4, 1),
    ),
    # C1 (create_tracked_columns): Product P00001 on three consecutive snapshots: first row is a
    #   version start (no previous row), the second is identical to the first (no change), the third
    #   changes list_price_eur. Product P00002 on the same dates changes cost_price_eur on day 2,
    #   category_id on day 3 and is_active on day 3, so each tracked column is shown to trigger a
    #   change.
    Row(
        snapshot_date=date(2026, 10, 3),
        product_id="P00001",
        sku="SKU-SP-000001",
        product_name="Trail Runner 2",
        brand="Nordwind",
        category_id="CAT-0031",
        list_price_eur=Decimal("79.95"),
        cost_price_eur=Decimal("31.20"),
        is_active=True,
        launched_date=date(2026, 4, 1),
    ),
    # C1 (create_tracked_columns): Product P00001 on three consecutive snapshots: first row is a
    #   version start (no previous row), the second is identical to the first (no change), the third
    #   changes list_price_eur. Product P00002 on the same dates changes cost_price_eur on day 2,
    #   category_id on day 3 and is_active on day 3, so each tracked column is shown to trigger a
    #   change.
    Row(
        snapshot_date=date(2026, 10, 1),
        product_id="P00002",
        sku="SKU-HO-000002",
        product_name="Linen Tea Towel Set",
        brand="Fjell & Sons",
        category_id="CAT-0007",
        list_price_eur=Decimal("14.50"),
        cost_price_eur=Decimal("4.85"),
        is_active=True,
        launched_date=date(2026, 6, 27),
    ),
    # C1 (create_tracked_columns): Product P00001 on three consecutive snapshots: first row is a
    #   version start (no previous row), the second is identical to the first (no change), the third
    #   changes list_price_eur. Product P00002 on the same dates changes cost_price_eur on day 2,
    #   category_id on day 3 and is_active on day 3, so each tracked column is shown to trigger a
    #   change.
    Row(
        snapshot_date=date(2026, 10, 2),
        product_id="P00002",
        sku="SKU-HO-000002",
        product_name="Linen Tea Towel Set",
        brand="Fjell & Sons",
        category_id="CAT-0007",
        list_price_eur=Decimal("14.50"),
        cost_price_eur=Decimal("5.10"),
        is_active=True,
        launched_date=date(2026, 6, 27),
    ),
    # C1 (create_tracked_columns): Product P00001 on three consecutive snapshots: first row is a
    #   version start (no previous row), the second is identical to the first (no change), the third
    #   changes list_price_eur. Product P00002 on the same dates changes cost_price_eur on day 2,
    #   category_id on day 3 and is_active on day 3, so each tracked column is shown to trigger a
    #   change.
    Row(
        snapshot_date=date(2026, 10, 3),
        product_id="P00002",
        sku="SKU-HO-000002",
        product_name="Linen Tea Towel Set",
        brand="Fjell & Sons",
        category_id="CAT-0008",
        list_price_eur=Decimal("14.50"),
        cost_price_eur=Decimal("5.10"),
        is_active=False,
        launched_date=date(2026, 6, 27),
    ),
    # C2 (filter_version_starts): Rows from C1 are reused: the earliest date (2026-10-01) rows are
    #   dropped, unchanged rows (P00001 on 10-02) are dropped, and changed rows are kept (P00001 on
    #   10-03, P00002 on 10-02 and 10-03). Product P00003 adds one product with no change over two
    #   dates.
    Row(
        snapshot_date=date(2026, 10, 1),
        product_id="P00003",
        sku="SKU-AC-000003",
        product_name="Arc Desk Lamp",
        brand="Nordwind",
        category_id="CAT-0012",
        list_price_eur=Decimal("49.00"),
        cost_price_eur=Decimal("18.00"),
        is_active=True,
        launched_date=date(2026, 5, 10),
    ),
    # C2 (filter_version_starts): Rows from C1 are reused: the earliest date (2026-10-01) rows are
    #   dropped, unchanged rows (P00001 on 10-02) are dropped, and changed rows are kept (P00001 on
    #   10-03, P00002 on 10-02 and 10-03). Product P00003 adds one product with no change over two
    #   dates.
    Row(
        snapshot_date=date(2026, 10, 3),
        product_id="P00003",
        sku="SKU-AC-000003",
        product_name="Arc Desk Lamp",
        brand="Nordwind",
        category_id="CAT-0012",
        list_price_eur=Decimal("49.00"),
        cost_price_eur=Decimal("18.00"),
        is_active=True,
        launched_date=date(2026, 5, 10),
    ),
    # C3 (add_validity_window): Surviving rows from C2 get valid_from equal to their snapshot_date;
    #   no new rows needed.
    Row(
        snapshot_date=date(2026, 10, 4),
        product_id="P00004",
        sku="SKU-HO-000004",
        product_name="Ceramic Mug",
        brand="Fjell & Sons",
        category_id="CAT-0007",
        list_price_eur=Decimal("9.90"),
        cost_price_eur=Decimal("2.50"),
        is_active=True,
        launched_date=date(2026, 7, 1),
    ),
    # C4 (create_product_version_id): Surviving rows from earlier cases get a SHA256 of product_id
    #   and valid_from; a new product P00005 changes price on 10-04 so it gets a distinct id.
    Row(
        snapshot_date=date(2026, 10, 3),
        product_id="P00005",
        sku="SKU-SP-000005",
        product_name="Trail Sock Pack",
        brand="Nordwind",
        category_id="CAT-0031",
        list_price_eur=Decimal("19.90"),
        cost_price_eur=Decimal("6.00"),
        is_active=True,
        launched_date=date(2026, 3, 15),
    ),
    # C4 (create_product_version_id): Surviving rows from earlier cases get a SHA256 of product_id
    #   and valid_from; a new product P00005 changes price on 10-04 so it gets a distinct id.
    Row(
        snapshot_date=date(2026, 10, 4),
        product_id="P00005",
        sku="SKU-SP-000005",
        product_name="Trail Sock Pack",
        brand="Nordwind",
        category_id="CAT-0031",
        list_price_eur=Decimal("17.90"),
        cost_price_eur=Decimal("6.00"),
        is_active=True,
        launched_date=date(2026, 3, 15),
    ),
    # C5 (dates): rows on two or more dates of the column the source is read by
    Row(
        snapshot_date=date(2026, 10, 5),
        product_id="P00006",
        sku="SKU-HO-000006",
        product_name="Wool Blanket",
        brand="Fjell & Sons",
        category_id="CAT-0009",
        list_price_eur=Decimal("59.00"),
        cost_price_eur=Decimal("22.00"),
        is_active=True,
        launched_date=date(2026, 2, 2),
    ),
    # C5 (dates): rows on two or more dates of the column the source is read by
    Row(
        snapshot_date=date(2026, 10, 6),
        product_id="P00006",
        sku="SKU-HO-000006",
        product_name="Wool Blanket",
        brand="Fjell & Sons",
        category_id="CAT-0009",
        list_price_eur=Decimal("54.00"),
        cost_price_eur=Decimal("22.00"),
        is_active=True,
        launched_date=date(2026, 2, 2),
    ),
]
