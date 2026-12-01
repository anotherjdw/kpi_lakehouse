"""Input rows for the dim_product tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=dim_product`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

CATEGORIES_ROWS: list[Row] = [
    # C2 (select_category_path_dimensions): A category hierarchy from a root (CAT-0001) down to
    #   depth four, with levels filled progressively and nulls where the path is shorter.
    Row(
        category_id="CAT-0001",
        category_name="Sports",
        parent_category_id=None,
        is_active=True,
        updated_at=datetime(2026, 9, 2, 11, 14, 52, 380000),
        category_id_level_1="CAT-0001",
        category_id_level_2=None,
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    # C2 (select_category_path_dimensions): A category hierarchy from a root (CAT-0001) down to
    #   depth four, with levels filled progressively and nulls where the path is shorter.
    Row(
        category_id="CAT-0002",
        category_name="Footwear",
        parent_category_id="CAT-0001",
        is_active=True,
        updated_at=datetime(2026, 9, 2, 11, 14, 52, 380000),
        category_id_level_1="CAT-0001",
        category_id_level_2=None,
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    # C2 (select_category_path_dimensions): A category hierarchy from a root (CAT-0001) down to
    #   depth four, with levels filled progressively and nulls where the path is shorter.
    Row(
        category_id="CAT-0003",
        category_name="Apparel",
        parent_category_id="CAT-0001",
        is_active=True,
        updated_at=datetime(2026, 9, 2, 11, 14, 52, 380000),
        category_id_level_1="CAT-0001",
        category_id_level_2=None,
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    # C2 (select_category_path_dimensions): A category hierarchy from a root (CAT-0001) down to
    #   depth four, with levels filled progressively and nulls where the path is shorter.
    Row(
        category_id="CAT-0004",
        category_name="Running Shoes",
        parent_category_id="CAT-0002",
        is_active=True,
        updated_at=datetime(2026, 9, 4, 8, 0),
        category_id_level_1="CAT-0001",
        category_id_level_2="CAT-0002",
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    # C2 (select_category_path_dimensions): A category hierarchy from a root (CAT-0001) down to
    #   depth four, with levels filled progressively and nulls where the path is shorter.
    Row(
        category_id="CAT-0005",
        category_name="Hiking Boots",
        parent_category_id="CAT-0002",
        is_active=True,
        updated_at=datetime(2026, 9, 4, 8, 0),
        category_id_level_1="CAT-0001",
        category_id_level_2="CAT-0002",
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    # C2 (select_category_path_dimensions): A category hierarchy from a root (CAT-0001) down to
    #   depth four, with levels filled progressively and nulls where the path is shorter.
    Row(
        category_id="CAT-0006",
        category_name="Trail Running",
        parent_category_id="CAT-0004",
        is_active=True,
        updated_at=datetime(2026, 9, 5, 9, 30),
        category_id_level_1="CAT-0001",
        category_id_level_2="CAT-0002",
        category_id_level_3="CAT-0004",
        category_id_level_4=None,
    ),
    # C2 (select_category_path_dimensions): A category hierarchy from a root (CAT-0001) down to
    #   depth four, with levels filled progressively and nulls where the path is shorter.
    Row(
        category_id="CAT-0007",
        category_name="Road Running",
        parent_category_id="CAT-0004",
        is_active=True,
        updated_at=datetime(2026, 9, 5, 9, 30),
        category_id_level_1="CAT-0001",
        category_id_level_2="CAT-0002",
        category_id_level_3="CAT-0004",
        category_id_level_4=None,
    ),
    # C2 (select_category_path_dimensions): A category hierarchy from a root (CAT-0001) down to
    #   depth four, with levels filled progressively and nulls where the path is shorter.
    Row(
        category_id="CAT-0008",
        category_name="Trail Racing Flats",
        parent_category_id="CAT-0006",
        is_active=True,
        updated_at=datetime(2026, 9, 6, 10, 15),
        category_id_level_1="CAT-0001",
        category_id_level_2="CAT-0002",
        category_id_level_3="CAT-0004",
        category_id_level_4="CAT-0006",
    ),
    # C2 (select_category_path_dimensions): A category hierarchy from a root (CAT-0001) down to
    #   depth four, with levels filled progressively and nulls where the path is shorter.
    Row(
        category_id="CAT-0009",
        category_name="Trail Waterproof Shoes",
        parent_category_id="CAT-0006",
        is_active=True,
        updated_at=datetime(2026, 9, 6, 10, 15),
        category_id_level_1="CAT-0001",
        category_id_level_2="CAT-0002",
        category_id_level_3="CAT-0004",
        category_id_level_4="CAT-0006",
    ),
    # C5 (optional columns): every optional column empty
    Row(
        category_id="CAT-0010",
        category_name="Home Lighting",
        parent_category_id=None,
        is_active=True,
        updated_at=datetime(2026, 10, 7, 6, 48, 9, 725000),
        category_id_level_1="CAT-0010",
        category_id_level_2=None,
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    # C7 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        category_id="CAT-0011",
        category_name="Outdoor",
        parent_category_id=None,
        is_active=True,
        updated_at=datetime(2026, 9, 2, 11, 14, 52, 380000),
        category_id_level_1="CAT-0011",
        category_id_level_2=None,
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    # C7 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        category_id="CAT-0012",
        category_name="Shoes",
        parent_category_id="CAT-0011",
        is_active=True,
        updated_at=datetime(2026, 9, 2, 11, 14, 52, 380000),
        category_id_level_1="CAT-0011",
        category_id_level_2=None,
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    # C7 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        category_id="CAT-0013",
        category_name="Clothing",
        parent_category_id="CAT-0011",
        is_active=True,
        updated_at=datetime(2026, 9, 2, 11, 14, 52, 380000),
        category_id_level_1="CAT-0011",
        category_id_level_2=None,
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    # C7 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        category_id="CAT-0014",
        category_name="Running",
        parent_category_id="CAT-0012",
        is_active=True,
        updated_at=datetime(2026, 9, 4, 8, 0),
        category_id_level_1="CAT-0011",
        category_id_level_2="CAT-0012",
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    # C7 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        category_id="CAT-0015",
        category_name="Hiking",
        parent_category_id="CAT-0012",
        is_active=True,
        updated_at=datetime(2026, 9, 4, 8, 0),
        category_id_level_1="CAT-0011",
        category_id_level_2="CAT-0012",
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    # C7 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        category_id="CAT-0016",
        category_name="Trail",
        parent_category_id="CAT-0014",
        is_active=True,
        updated_at=datetime(2026, 9, 5, 9, 30),
        category_id_level_1="CAT-0011",
        category_id_level_2="CAT-0012",
        category_id_level_3="CAT-0014",
        category_id_level_4=None,
    ),
    # C7 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        category_id="CAT-0017",
        category_name="Road",
        parent_category_id="CAT-0014",
        is_active=True,
        updated_at=datetime(2026, 9, 5, 9, 30),
        category_id_level_1="CAT-0011",
        category_id_level_2="CAT-0012",
        category_id_level_3="CAT-0014",
        category_id_level_4=None,
    ),
    # C7 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        category_id="CAT-0018",
        category_name="Trail Racing",
        parent_category_id="CAT-0016",
        is_active=True,
        updated_at=datetime(2026, 9, 6, 10, 15),
        category_id_level_1="CAT-0011",
        category_id_level_2="CAT-0012",
        category_id_level_3="CAT-0014",
        category_id_level_4="CAT-0016",
    ),
    # C7 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        category_id="CAT-0019",
        category_name="Trail Waterproof",
        parent_category_id="CAT-0016",
        is_active=True,
        updated_at=datetime(2026, 9, 6, 10, 15),
        category_id_level_1="CAT-0011",
        category_id_level_2="CAT-0012",
        category_id_level_3="CAT-0014",
        category_id_level_4="CAT-0016",
    ),
]

PRODUCTS_ROWS: list[Row] = [
    # C1 (create_valid_to_column): P00412 has two versions, so the older one gets valid_to from the
    #   newer one's valid_from and the latest stays null. P00093 has a single version.
    Row(
        snapshot_date=date(2026, 9, 3),
        product_id="P00412",
        sku="SKU-SP-000412",
        product_name="Trail Runner 2",
        brand="Nordwind",
        category_id="CAT-0008",
        list_price_eur=Decimal("89.95"),
        cost_price_eur=Decimal("31.20"),
        is_active=True,
        launched_date=date(2025, 2, 17),
        valid_from=date(2026, 9, 3),
        product_version_id="a83f1c6e9d2b5f08c4e7a1d3b6f9c2e5a8d0b4f7c1e3a6d9b2f5c8e0a4d7b1f3",
    ),
    # C1 (create_valid_to_column): P00412 has two versions, so the older one gets valid_to from the
    #   newer one's valid_from and the latest stays null. P00093 has a single version.
    Row(
        snapshot_date=date(2026, 9, 23),
        product_id="P00412",
        sku="SKU-SP-000412",
        product_name="Trail Runner 2",
        brand="Nordwind",
        category_id="CAT-0008",
        list_price_eur=Decimal("79.95"),
        cost_price_eur=Decimal("31.20"),
        is_active=True,
        launched_date=date(2025, 2, 17),
        valid_from=date(2026, 9, 23),
        product_version_id="0d6b9e2f5a8c1d4e7b0f3a6c9d2e5b8f1a4c7d0e3b6f9a2c5d8e1b4f7a0c3d6e",
    ),
    # C1 (create_valid_to_column): P00412 has two versions, so the older one gets valid_to from the
    #   newer one's valid_from and the latest stays null. P00093 has a single version.
    Row(
        snapshot_date=date(2026, 9, 23),
        product_id="P00093",
        sku="SKU-HO-000093",
        product_name="Arc Desk Lamp",
        brand="Fjell & Sons",
        category_id="CAT-0008",
        list_price_eur=Decimal("14.50"),
        cost_price_eur=Decimal("4.85"),
        is_active=True,
        launched_date=date(2025, 5, 5),
        valid_from=date(2026, 9, 7),
        product_version_id="1b2c3d4e5f60718293a4b5c6d7e8f9012a3b4c5d6e7f8091a2b3c4d5e6f70812",
    ),
    # C3 (create_is_current_flag): P00300 has three versions: the first two get is_current false,
    #   the latest gets true. Earlier single-version P00093 and latest P00412 are current, older
    #   P00412 is not.
    Row(
        snapshot_date=date(2026, 9, 3),
        product_id="P00300",
        sku="SKU-SP-000300",
        product_name="Ridge Waterproof Shoe",
        brand="Nordwind",
        category_id="CAT-0009",
        list_price_eur=Decimal("119.00"),
        cost_price_eur=Decimal("48.00"),
        is_active=True,
        launched_date=date(2025, 3, 13),
        valid_from=date(2026, 9, 3),
        product_version_id="2c3d4e5f60718293a4b5c6d7e8f9012a3b4c5d6e7f8091a2b3c4d5e6f7081923",
    ),
    # C3 (create_is_current_flag): P00300 has three versions: the first two get is_current false,
    #   the latest gets true. Earlier single-version P00093 and latest P00412 are current, older
    #   P00412 is not.
    Row(
        snapshot_date=date(2026, 9, 12),
        product_id="P00300",
        sku="SKU-SP-000300",
        product_name="Ridge Waterproof Shoe",
        brand="Nordwind",
        category_id="CAT-0009",
        list_price_eur=Decimal("109.00"),
        cost_price_eur=Decimal("48.00"),
        is_active=True,
        launched_date=date(2025, 3, 13),
        valid_from=date(2026, 9, 12),
        product_version_id="3d4e5f60718293a4b5c6d7e8f9012a3b4c5d6e7f8091a2b3c4d5e6f708192a34",
    ),
    # C3 (create_is_current_flag): P00300 has three versions: the first two get is_current false,
    #   the latest gets true. Earlier single-version P00093 and latest P00412 are current, older
    #   P00412 is not.
    Row(
        snapshot_date=date(2026, 9, 23),
        product_id="P00300",
        sku="SKU-SP-000300",
        product_name="Ridge Waterproof Shoe",
        brand="Nordwind",
        category_id="CAT-0009",
        list_price_eur=Decimal("109.00"),
        cost_price_eur=Decimal("48.00"),
        is_active=False,
        launched_date=date(2025, 3, 13),
        valid_from=date(2026, 9, 23),
        product_version_id="4e5f60718293a4b5c6d7e8f9012a3b4c5d6e7f8091a2b3c4d5e6f708192a3b45",
    ),
    # C4 (join_category_path): A product in a shallow category (CAT-0003) keeps its row, with
    #   level_1 filled and levels 2-4 null after the join.
    Row(
        snapshot_date=date(2026, 9, 23),
        product_id="P00500",
        sku="SKU-AP-000500",
        product_name="Linen Tea Towel Set",
        brand="Fjell & Sons",
        category_id="CAT-0003",
        list_price_eur=Decimal("24.90"),
        cost_price_eur=Decimal("8.40"),
        is_active=True,
        launched_date=date(2026, 7, 4),
        valid_from=date(2026, 9, 23),
        product_version_id="5f60718293a4b5c6d7e8f9012a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c56",
    ),
    # C6 (dates): rows on two or more dates of the column the source is read by
    Row(
        snapshot_date=date(2026, 10, 8),
        product_id="P00600",
        sku="SKU-HO-000600",
        product_name="Arc Desk Lamp",
        brand="Fjell & Sons",
        category_id="CAT-0010",
        list_price_eur=Decimal("39.00"),
        cost_price_eur=Decimal("14.00"),
        is_active=True,
        launched_date=date(2026, 7, 4),
        valid_from=date(2026, 10, 8),
        product_version_id="60718293a4b5c6d7e8f9012a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d67",
    ),
    # C6 (dates): rows on two or more dates of the column the source is read by
    Row(
        snapshot_date=date(2026, 11, 24),
        product_id="P00600",
        sku="SKU-HO-000600",
        product_name="Arc Desk Lamp",
        brand="Fjell & Sons",
        category_id="CAT-0010",
        list_price_eur=Decimal("35.00"),
        cost_price_eur=Decimal("14.00"),
        is_active=True,
        launched_date=date(2026, 7, 4),
        valid_from=date(2026, 11, 24),
        product_version_id="718293a4b5c6d7e8f9012a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e78",
    ),
    # C7 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        snapshot_date=date(2026, 10, 8),
        product_id="P00700",
        sku="SKU-SP-000700",
        product_name="Ridge Racer",
        brand="Nordwind",
        category_id="CAT-0018",
        list_price_eur=Decimal("99.00"),
        cost_price_eur=Decimal("40.00"),
        is_active=True,
        launched_date=date(2026, 7, 4),
        valid_from=date(2026, 10, 8),
        product_version_id="8293a4b5c6d7e8f9012a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f89",
    ),
    # C7 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        snapshot_date=date(2026, 10, 8),
        product_id="P00701",
        sku="SKU-SP-000701",
        product_name="Ridge Racer Light",
        brand="Nordwind",
        category_id="CAT-0018",
        list_price_eur=Decimal("89.00"),
        cost_price_eur=Decimal("36.00"),
        is_active=True,
        launched_date=date(2026, 7, 4),
        valid_from=date(2026, 10, 8),
        product_version_id="93a4b5c6d7e8f9012a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f89a9",
    ),
]
