"""Expected output rows of the categories transformations.

One list per transformation. `engineering-automation generate expected-outputs` drafts each
empty list from the transformation's description and input rows, without seeing its code.
They are reviewed together with inputs.py: run
`make review JOB=categories`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

FLATTEN_CATEGORY_TREE_ROWS: list[Row] = [
    Row(
        category_id="CAT-0001",
        category_name="Home and Garden",
        parent_category_id=None,
        is_active=True,
        updated_at=datetime(2026, 9, 30, 11, 14, 52, 380000),
        category_id_level_1="CAT-0001",
        category_id_level_2=None,
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    Row(
        category_id="CAT-0002",
        category_name="Kitchen Textiles",
        parent_category_id="CAT-0001",
        is_active=True,
        updated_at=datetime(2026, 10, 2, 8, 30),
        category_id_level_1="CAT-0001",
        category_id_level_2="CAT-0002",
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    Row(
        category_id="CAT-0003",
        category_name="Table Linens",
        parent_category_id="CAT-0002",
        is_active=True,
        updated_at=datetime(2026, 10, 5, 9, 15, 30),
        category_id_level_1="CAT-0001",
        category_id_level_2="CAT-0002",
        category_id_level_3="CAT-0003",
        category_id_level_4=None,
    ),
    Row(
        category_id="CAT-0004",
        category_name="Napkins",
        parent_category_id="CAT-0003",
        is_active=False,
        updated_at=datetime(2026, 11, 4, 6, 48, 9, 725000),
        category_id_level_1="CAT-0001",
        category_id_level_2="CAT-0002",
        category_id_level_3="CAT-0003",
        category_id_level_4="CAT-0004",
    ),
    Row(
        category_id="CAT-0010",
        category_name="Sports",
        parent_category_id=None,
        is_active=True,
        updated_at=datetime(2026, 9, 15, 10, 0),
        category_id_level_1="CAT-0010",
        category_id_level_2=None,
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    Row(
        category_id="CAT-0020",
        category_name="Lighting",
        parent_category_id=None,
        is_active=True,
        updated_at=datetime(2026, 9, 20, 12, 0),
        category_id_level_1="CAT-0020",
        category_id_level_2=None,
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    Row(
        category_id="CAT-0021",
        category_name="Desk Lamps",
        parent_category_id="CAT-0020",
        is_active=True,
        updated_at=datetime(2026, 9, 21, 12, 0),
        category_id_level_1="CAT-0020",
        category_id_level_2="CAT-0021",
        category_id_level_3=None,
        category_id_level_4=None,
    ),
    Row(
        category_id="CAT-0022",
        category_name="Floor Lamps",
        parent_category_id="CAT-0020",
        is_active=True,
        updated_at=datetime(2026, 9, 22, 12, 0),
        category_id_level_1="CAT-0020",
        category_id_level_2="CAT-0022",
        category_id_level_3=None,
        category_id_level_4=None,
    ),
]
