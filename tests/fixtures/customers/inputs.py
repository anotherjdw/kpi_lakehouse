"""Input rows for the customers tests, one list per source.

Each source's rows follow its contract; a source that reads another job's output follows that
job's output contract. They are reviewed together with expected.py: run
`make review JOB=customers`.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import md5, sha256

from pyspark.sql import Row

CUSTOMERS_ROWS: list[Row] = [
    # C1 (create_tracked_columns): Customer C0000001 on 2026-10-01 (first row, true), 2026-10-02
    #   unchanged (false), 2026-10-03 with segment changed (true). Customer C0000002 on 2026-10-02
    #   with country_code PL, and on 2026-10-03 with country_code null (value to null is a change)
    Row(
        snapshot_date=date(2026, 10, 1),
        customer_id="C0000001",
        email="anna.kowalska@example.com",
        first_name="Anna",
        last_name="Kowalska",
        date_of_birth=date(1988, 3, 14),
        signup_ts=datetime(2024, 6, 11, 18, 27, 40, 512000),
        country_code="PL",
        city="Kraków",
        postal_code="30-059",
        customer_segment="standard",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C1 (create_tracked_columns): Customer C0000001 on 2026-10-01 (first row, true), 2026-10-02
    #   unchanged (false), 2026-10-03 with segment changed (true). Customer C0000002 on 2026-10-02
    #   with country_code PL, and on 2026-10-03 with country_code null (value to null is a change)
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000001",
        email="anna.kowalska@example.com",
        first_name="Anna",
        last_name="Kowalska",
        date_of_birth=date(1988, 3, 14),
        signup_ts=datetime(2024, 6, 11, 18, 27, 40, 512000),
        country_code="PL",
        city="Kraków",
        postal_code="30-059",
        customer_segment="standard",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C1 (create_tracked_columns): Customer C0000001 on 2026-10-01 (first row, true), 2026-10-02
    #   unchanged (false), 2026-10-03 with segment changed (true). Customer C0000002 on 2026-10-02
    #   with country_code PL, and on 2026-10-03 with country_code null (value to null is a change)
    Row(
        snapshot_date=date(2026, 10, 3),
        customer_id="C0000001",
        email="anna.kowalska@example.com",
        first_name="Anna",
        last_name="Kowalska",
        date_of_birth=date(1988, 3, 14),
        signup_ts=datetime(2024, 6, 11, 18, 27, 40, 512000),
        country_code="PL",
        city="Kraków",
        postal_code="30-059",
        customer_segment="plus",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C1 (create_tracked_columns): Customer C0000001 on 2026-10-01 (first row, true), 2026-10-02
    #   unchanged (false), 2026-10-03 with segment changed (true). Customer C0000002 on 2026-10-02
    #   with country_code PL, and on 2026-10-03 with country_code null (value to null is a change)
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000002",
        email="j.lindqvist@example.org",
        first_name="Jonas",
        last_name="Lindqvist",
        date_of_birth=date(1972, 11, 2),
        signup_ts=datetime(2026, 2, 3, 8, 5, 19, 90000),
        country_code="SE",
        city="Malmö",
        postal_code="211 45",
        customer_segment="business",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C1 (create_tracked_columns): Customer C0000001 on 2026-10-01 (first row, true), 2026-10-02
    #   unchanged (false), 2026-10-03 with segment changed (true). Customer C0000002 on 2026-10-02
    #   with country_code PL, and on 2026-10-03 with country_code null (value to null is a change)
    Row(
        snapshot_date=date(2026, 10, 3),
        customer_id="C0000002",
        email="j.lindqvist@example.org",
        first_name="Jonas",
        last_name="Lindqvist",
        date_of_birth=date(1972, 11, 2),
        signup_ts=datetime(2026, 2, 3, 8, 5, 19, 90000),
        country_code=None,
        city="Malmö",
        postal_code="211 45",
        customer_segment="business",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C2 (filter_version_starts): C0000011 has an unchanged second snapshot (dropped); C0000012 on
    #   the earliest date 2026-10-01 is dropped while its changed row on 2026-10-02 is kept
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000011",
        email="p.nowak@example.com",
        first_name="Piotr",
        last_name="Nowak",
        date_of_birth=date(1980, 1, 20),
        signup_ts=datetime(2023, 4, 2, 10, 11, 12),
        country_code="PL",
        city="Kraków",
        postal_code="30-059",
        customer_segment="standard",
        marketing_opt_in=False,
        is_deleted=False,
    ),
    # C2 (filter_version_starts): C0000011 has an unchanged second snapshot (dropped); C0000012 on
    #   the earliest date 2026-10-01 is dropped while its changed row on 2026-10-02 is kept
    Row(
        snapshot_date=date(2026, 10, 3),
        customer_id="C0000011",
        email="p.nowak@example.com",
        first_name="Piotr",
        last_name="Nowak",
        date_of_birth=date(1980, 1, 20),
        signup_ts=datetime(2023, 4, 2, 10, 11, 12),
        country_code="PL",
        city="Kraków",
        postal_code="30-059",
        customer_segment="standard",
        marketing_opt_in=False,
        is_deleted=False,
    ),
    # C2 (filter_version_starts): C0000011 has an unchanged second snapshot (dropped); C0000012 on
    #   the earliest date 2026-10-01 is dropped while its changed row on 2026-10-02 is kept
    Row(
        snapshot_date=date(2026, 10, 1),
        customer_id="C0000012",
        email="l.olsen@example.com",
        first_name="Lars",
        last_name="Olsen",
        date_of_birth=date(1975, 9, 30),
        signup_ts=datetime(2022, 8, 14, 7, 45),
        country_code="DK",
        city="Aarhus",
        postal_code="8000",
        customer_segment="plus",
        marketing_opt_in=False,
        is_deleted=False,
    ),
    # C2 (filter_version_starts): C0000011 has an unchanged second snapshot (dropped); C0000012 on
    #   the earliest date 2026-10-01 is dropped while its changed row on 2026-10-02 is kept
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000012",
        email="l.olsen@example.com",
        first_name="Lars",
        last_name="Olsen",
        date_of_birth=date(1975, 9, 30),
        signup_ts=datetime(2022, 8, 14, 7, 45),
        country_code="DK",
        city="Aarhus",
        postal_code="8000",
        customer_segment="plus",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C3 (add_validity_window): C0000013 first seen on 2026-10-02 (valid_from 2026-10-02) and
    #   changed country on 2026-10-04 (valid_from 2026-10-04)
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000013",
        email="e.berg@example.com",
        first_name="Erik",
        last_name="Berg",
        date_of_birth=date(1991, 12, 5),
        signup_ts=datetime(2024, 1, 9, 9, 0),
        country_code="SE",
        city="Malmö",
        postal_code="211 45",
        customer_segment="standard",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C3 (add_validity_window): C0000013 first seen on 2026-10-02 (valid_from 2026-10-02) and
    #   changed country on 2026-10-04 (valid_from 2026-10-04)
    Row(
        snapshot_date=date(2026, 10, 4),
        customer_id="C0000013",
        email="e.berg@example.com",
        first_name="Erik",
        last_name="Berg",
        date_of_birth=date(1991, 12, 5),
        signup_ts=datetime(2024, 1, 9, 9, 0),
        country_code="DK",
        city="Malmö",
        postal_code="211 45",
        customer_segment="standard",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C4 (create_customer_version_id): Two different customers starting a version on the same date
    #   2026-10-03, which get different ids
    Row(
        snapshot_date=date(2026, 10, 3),
        customer_id="C0000014",
        email="s.dahl@example.com",
        first_name="Sara",
        last_name="Dahl",
        date_of_birth=date(1995, 2, 17),
        signup_ts=datetime(2025, 5, 5, 5, 5, 5),
        country_code="SE",
        city="Malmö",
        postal_code="211 45",
        customer_segment="business",
        marketing_opt_in=False,
        is_deleted=False,
    ),
    # C4 (create_customer_version_id): Two different customers starting a version on the same date
    #   2026-10-03, which get different ids
    Row(
        snapshot_date=date(2026, 10, 3),
        customer_id="C0000015",
        email="t.moll@example.com",
        first_name="Tomas",
        last_name="Moll",
        date_of_birth=date(1983, 6, 25),
        signup_ts=datetime(2025, 6, 6, 6, 6, 6),
        country_code="DK",
        city="Aarhus",
        postal_code="8000",
        customer_segment="plus",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C5 (pseudonymise_email_data): A customer with an email (hashed) and a customer with a null
    #   email
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000016",
        email="m.vik@example.com",
        first_name="Mia",
        last_name="Vik",
        date_of_birth=date(1993, 4, 1),
        signup_ts=datetime(2024, 9, 9, 9, 9, 9),
        country_code="SE",
        city="Malmö",
        postal_code="211 45",
        customer_segment="standard",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C5 (pseudonymise_email_data): A customer with an email (hashed) and a customer with a null
    #   email
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000017",
        email=None,
        first_name="Nils",
        last_name="Ek",
        date_of_birth=date(1979, 8, 8),
        signup_ts=datetime(2024, 10, 10, 10, 10, 10),
        country_code="SE",
        city="Malmö",
        postal_code="211 45",
        customer_segment="standard",
        marketing_opt_in=False,
        is_deleted=False,
    ),
    # C6 (drop_pii_columns): A customer with city, first_name and last_name filled, which are
    #   dropped
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000018",
        email="h.sand@example.com",
        first_name="Hanna",
        last_name="Sand",
        date_of_birth=date(1987, 10, 10),
        signup_ts=datetime(2023, 3, 3, 3, 3, 3),
        country_code="DK",
        city="Aarhus",
        postal_code="8000",
        customer_segment="plus",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C7 (create_birth_year): A customer with a date of birth (year extracted) and one with a null
    #   date of birth
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000019",
        email="a.lund@example.com",
        first_name="Alma",
        last_name="Lund",
        date_of_birth=date(1988, 3, 14),
        signup_ts=datetime(2024, 2, 2, 2, 2, 2),
        country_code="SE",
        city="Malmö",
        postal_code="211 45",
        customer_segment="standard",
        marketing_opt_in=False,
        is_deleted=False,
    ),
    # C7 (create_birth_year): A customer with a date of birth (year extracted) and one with a null
    #   date of birth
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000020",
        email="o.roos@example.com",
        first_name="Olof",
        last_name="Roos",
        date_of_birth=None,
        signup_ts=datetime(2024, 3, 3, 3, 3, 3),
        country_code="SE",
        city="Malmö",
        postal_code="211 45",
        customer_segment="standard",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C8 (shorten_postal_code): A postal code with a space (211 45 becomes 21) and a four-digit
    #   postal code (8000 becomes 80)
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000021",
        email="b.holm@example.com",
        first_name="Britta",
        last_name="Holm",
        date_of_birth=date(1986, 11, 11),
        signup_ts=datetime(2024, 4, 4, 4, 4, 4),
        country_code="SE",
        city="Malmö",
        postal_code="211 45",
        customer_segment="standard",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C8 (shorten_postal_code): A postal code with a space (211 45 becomes 21) and a four-digit
    #   postal code (8000 becomes 80)
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000022",
        email="c.finn@example.com",
        first_name="Carl",
        last_name="Finn",
        date_of_birth=date(1984, 12, 12),
        signup_ts=datetime(2024, 5, 5, 5, 5, 5),
        country_code="DK",
        city="Aarhus",
        postal_code="8000",
        customer_segment="plus",
        marketing_opt_in=False,
        is_deleted=False,
    ),
    # C9 (remove_deleted_customer_records): A customer on 2026-10-02 with data and on 2026-10-03
    #   erased (is_deleted true, personal fields null, a change), a deleted row keeps signup_ts
    #   milliseconds, segment and opt-in
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000003",
        email="mette.hansen@example.com",
        first_name="Mette",
        last_name="Hansen",
        date_of_birth=date(1990, 5, 20),
        signup_ts=datetime(2025, 3, 7, 12, 15, 30, 123000),
        country_code="DK",
        city="Aarhus",
        postal_code="8000",
        customer_segment="standard",
        marketing_opt_in=False,
        is_deleted=False,
    ),
    # C9 (remove_deleted_customer_records): A customer on 2026-10-02 with data and on 2026-10-03
    #   erased (is_deleted true, personal fields null, a change), a deleted row keeps signup_ts
    #   milliseconds, segment and opt-in
    Row(
        snapshot_date=date(2026, 10, 3),
        customer_id="C0000003",
        email=None,
        first_name=None,
        last_name=None,
        date_of_birth=None,
        signup_ts=datetime(2025, 3, 7, 12, 15, 30, 123000),
        country_code=None,
        city=None,
        postal_code=None,
        customer_segment="standard",
        marketing_opt_in=False,
        is_deleted=True,
    ),
    # C10 (optional columns): every optional column empty
    Row(
        snapshot_date=date(2026, 10, 2),
        customer_id="C0000004",
        email=None,
        first_name=None,
        last_name=None,
        date_of_birth=None,
        signup_ts=datetime(2025, 8, 19, 9, 30),
        country_code=None,
        city=None,
        postal_code=None,
        customer_segment="plus",
        marketing_opt_in=False,
        is_deleted=False,
    ),
    # C11 (dates): rows on two or more dates of the column the source is read by
    Row(
        snapshot_date=date(2026, 10, 4),
        customer_id="C0000005",
        email="k.berg@example.com",
        first_name="Karin",
        last_name="Berg",
        date_of_birth=date(1985, 7, 9),
        signup_ts=datetime(2025, 1, 15, 10, 0),
        country_code="SE",
        city="Malmö",
        postal_code="211 45",
        customer_segment="standard",
        marketing_opt_in=True,
        is_deleted=False,
    ),
    # C11 (dates): rows on two or more dates of the column the source is read by
    Row(
        snapshot_date=date(2026, 10, 5),
        customer_id="C0000005",
        email="k.berg@example.com",
        first_name="Karin",
        last_name="Berg",
        date_of_birth=date(1985, 7, 9),
        signup_ts=datetime(2025, 1, 15, 10, 0),
        country_code="SE",
        city="Malmö",
        postal_code="211 45",
        customer_segment="plus",
        marketing_opt_in=True,
        is_deleted=False,
    ),
]
