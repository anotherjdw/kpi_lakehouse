"""Input rows for the categories tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=categories`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

CATEGORIES_ROWS: list[Row] = [
    # C1 (flatten_category_tree): A root category, a child at level 2, a grandchild at level 3 and a
    #   great-grandchild at level 4, so levels 1 to 4 are each filled by the category at that depth
    #   and deeper levels are null
    Row(
        category_id="CAT-0001",
        category_name="Home and Garden",
        parent_category_id=None,
        is_active=True,
        updated_at=datetime(2026, 9, 30, 11, 14, 52, 380000),
    ),
    # C1 (flatten_category_tree): A root category, a child at level 2, a grandchild at level 3 and a
    #   great-grandchild at level 4, so levels 1 to 4 are each filled by the category at that depth
    #   and deeper levels are null
    Row(
        category_id="CAT-0002",
        category_name="Kitchen Textiles",
        parent_category_id="CAT-0001",
        is_active=True,
        updated_at=datetime(2026, 10, 2, 8, 30),
    ),
    # C1 (flatten_category_tree): A root category, a child at level 2, a grandchild at level 3 and a
    #   great-grandchild at level 4, so levels 1 to 4 are each filled by the category at that depth
    #   and deeper levels are null
    Row(
        category_id="CAT-0003",
        category_name="Table Linens",
        parent_category_id="CAT-0002",
        is_active=True,
        updated_at=datetime(2026, 10, 5, 9, 15, 30),
    ),
    # C1 (flatten_category_tree): A root category, a child at level 2, a grandchild at level 3 and a
    #   great-grandchild at level 4, so levels 1 to 4 are each filled by the category at that depth
    #   and deeper levels are null
    Row(
        category_id="CAT-0004",
        category_name="Napkins",
        parent_category_id="CAT-0003",
        is_active=False,
        updated_at=datetime(2026, 11, 4, 6, 48, 9, 725000),
    ),
    # C2 (optional columns): every optional column empty
    Row(
        category_id="CAT-0010",
        category_name="Sports",
        parent_category_id=None,
        is_active=True,
        updated_at=datetime(2026, 9, 15, 10, 0),
    ),
    # C3 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        category_id="CAT-0020",
        category_name="Lighting",
        parent_category_id=None,
        is_active=True,
        updated_at=datetime(2026, 9, 20, 12, 0),
    ),
    # C3 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        category_id="CAT-0021",
        category_name="Desk Lamps",
        parent_category_id="CAT-0020",
        is_active=True,
        updated_at=datetime(2026, 9, 21, 12, 0),
    ),
    # C3 (links): two rows pointing to the same value of a linked column, and a value no row points
    #   to
    Row(
        category_id="CAT-0022",
        category_name="Floor Lamps",
        parent_category_id="CAT-0020",
        is_active=True,
        updated_at=datetime(2026, 9, 22, 12, 0),
    ),
]
