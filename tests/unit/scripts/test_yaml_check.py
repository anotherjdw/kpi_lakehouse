"""Tests of the YAML check (scripts/yaml_check.py), on a small project in its own Git repository.

The project holds one job, `daily_sales`, whose output is loaded into a database, and its raw
source. Each test changes files as a person would, then runs the check; `record` stands for the
record engineering-automation writes once its commands have brought the files in line.
"""

import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
from scripts import yaml_check

PACKAGE = Path("src/kpi_lakehouse")
SPEC = PACKAGE / "jobs/daily_sales/daily_sales.yaml"
FUNCTIONS = PACKAGE / "jobs/daily_sales/daily_sales_transformations.py"
CONTRACT = PACKAGE / "contracts/daily_sales_data_contract.yaml"
SOURCE_CONTRACT = PACKAGE / "contracts/orders_raw_data_contract.yaml"
SETTINGS = PACKAGE / "finops_settings.yaml"
SOURCE_SERVERS = PACKAGE / "source_servers.yaml"
DESTINATION_SERVERS = PACKAGE / "destination_servers.yaml"
ENTRY_SCRIPT = PACKAGE / "jobs/daily_sales/daily_sales.py"
SCHEMA_MODULE = Path(yaml_check.SCHEMA_MODULE)
MAIN_TF = Path(yaml_check.TERRAFORM_MAIN)
RECORD = Path(yaml_check.RECORD)

FILES = {
    SPEC: """\
# The job's spec.
job:
  name: daily_sales
  description: One row per day.
  review: "aaaaaaaaaaaa"
  sources:
    - contract: orders_raw
      alias: orders
  sink:
    contract: daily_sales
""",
    CONTRACT: """\
id: daily_sales
customProperties:
  - property: destination
    value: serving
schema:
  - physicalName: daily_sales
    properties:
      - name: order_date
        physicalType: date
        required: true
        primaryKey: true
      - name: channel
        physicalType: string
        required: true
        primaryKey: true
        enum:
          - value: web
          - value: app
      - name: units
        physicalType: int
        required: false
      - name: gmv_eur
        physicalType: decimal(12,2)
        required: true
        logicalTypeOptions:
          minimum: 0
""",
    SOURCE_CONTRACT: """\
id: orders_raw
schema:
  - physicalName: orders
    properties:
      - name: order_id
        physicalType: string
        required: true
        logicalTypeOptions:
          pattern: "^ORD-[0-9]+$"
      - name: placed_at
        physicalType: timestamp
        required: true
        logicalTypeOptions:
          timezone: true
""",
    SETTINGS: "monthly_budget_usd: 25\n",
    SOURCE_SERVERS: "servers: {shop: {timeout_minutes: 60}}\n",
    DESTINATION_SERVERS: "servers: {serving: {timeout_minutes: 60}}\n",
    SCHEMA_MODULE: """\
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

daily_sales_schema = StructType(
    [
        StructField("order_date", DateType(), nullable=False, metadata={"primaryKey": True}),
        StructField(
            "channel",
            StringType(),
            nullable=False,
            metadata={"primaryKey": True, "enum": ["web", "app"]},
        ),
        StructField("units", IntegerType(), nullable=True),
        StructField("gmv_eur", DecimalType(12, 2), nullable=False, metadata={"minimum": "0"}),
    ]
)

orders_raw_schema = StructType(
    [
        StructField(
            "order_id", StringType(), nullable=False, metadata={"pattern": "^ORD-[0-9]+$"}
        ),
        StructField("placed_at", TimestampType(), nullable=False, metadata={"timezone": True}),
    ]
)
""",
    MAIN_TF: """\
module "glue" {
  # >>> AMEND:JOBS
  jobs = { daily_sales = { timeout_minutes = 60 } }
  # <<< AMEND:JOBS
  tags = var.tags
}
""",
    FUNCTIONS: "def sum_sales(orders):\n    return orders\n",
    ENTRY_SCRIPT: "ENTRY = 1\n",
    PACKAGE / "loads/daily_sales.py": "LOAD = 1\n",
    PACKAGE / "runtime/load.py": "RUNTIME = 1\n",
    Path("tests/fixtures/daily_sales/inputs.py"): "ORDERS_ROWS = []\n",
    Path("tests/fixtures/daily_sales/expected.py"): "SUM_SALES_ROWS = []\n",
    Path("tests/unit/daily_sales/test_daily_sales_transformations.py"): "UNIT = 1\n",
    Path("tests/integration/test_daily_sales_integration.py"): "INTEGRATION = 1\n",
    Path("tests/end_to_end/test_daily_sales_e2e.py"): "END_TO_END = 1\n",
}


def git(root: Path, *arguments: str) -> None:
    """Run a Git command in the project."""
    subprocess.run(["git", *arguments], cwd=root, check=True, capture_output=True)


def commit(root: Path, message: str) -> None:
    """Commit every change of the project."""
    git(root, "add", "-A")
    git(root, "-c", "user.name=T", "-c", "user.email=t@example.com", "commit", "-m", message)


def replace(root: Path, path: Path, old: str, new: str) -> None:
    """Replace one piece of a file's text, which must stand in it exactly once."""
    text = (root / path).read_text(encoding="utf-8")
    assert text.count(old) == 1, f"{old!r} stands {text.count(old)} times in {path}"
    (root / path).write_text(text.replace(old, new), encoding="utf-8")


def record(root: Path) -> bool:
    """Record the files on disk as in line with each other, as `modify run` does at its end.

    Returns:
        False, with the record left as it was, when the check would refuse the files themselves.
    """
    git(root, "add", "--intent-to-add", ".")
    try:
        recorded = yaml_check.read_record(root / RECORD)
    except yaml_check.UnreadableError:
        return False
    now, findings = yaml_check.examine(root, yaml_check.list_files(root), recorded)
    if yaml_check.report(findings):
        return False
    (root / RECORD).parent.mkdir(exist_ok=True)
    content = {"checksum": yaml_check.checksum(now), **vars(now)}
    text = json.dumps(content, indent=2, sort_keys=True) + "\n"
    (root / RECORD).write_text(text, encoding="utf-8")
    return True


def refused(root: Path, capsys: pytest.CaptureFixture[str]) -> str:
    """Run the check, which must refuse, and return what it prints."""
    capsys.readouterr()
    assert yaml_check.check(root) == 1
    return capsys.readouterr().out


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The project, recorded and merged into main, on a branch on a person's machine."""
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    for path, text in FILES.items():
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / path).write_text(text, encoding="utf-8")
    git(tmp_path, "init")
    assert record(tmp_path)
    commit(tmp_path, "First recording")
    git(tmp_path, "update-ref", "refs/remotes/origin/main", "HEAD")
    return tmp_path


def test_a_recorded_project_passes(project: Path) -> None:
    assert yaml_check.check(project) == 0


def test_a_project_never_recorded_is_refused(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    git(project, "rm", "-f", str(RECORD))
    assert "(not in the commit)" in refused(project, capsys)


def remove_generated_files(root: Path) -> None:
    """Take the project back to before its first job: only YAML, main.tf and shared code."""
    for path in FILES:
        if yaml_check.GENERATED_FILES.fullmatch(path.as_posix()):
            git(root, "rm", "-f", str(path))


def test_a_project_without_a_job_passes_before_its_first_recording(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """No command can record before the first job, and nothing can be out of line with the YAML."""
    remove_generated_files(project)
    git(project, "rm", "-f", str(RECORD), str(SPEC), str(CONTRACT), str(SOURCE_CONTRACT))
    (project / SCHEMA_MODULE).write_text("", encoding="utf-8")
    replace(project, SETTINGS, "25", "<amount>")
    assert yaml_check.check(project) == 0

    # What can't be read is refused all the same.
    replace(project, SETTINGS, "monthly_budget_usd:", "monthly_budget_usd: [")
    assert f"- {SETTINGS}: it isn't valid YAML" in refused(project, capsys)


@pytest.mark.parametrize(
    "path", [ENTRY_SCRIPT, PACKAGE / "extracts/orders_raw.py", PACKAGE / "loads/daily_sales.py"]
)
def test_the_first_job_extract_or_load_needs_a_recording(
    project: Path, capsys: pytest.CaptureFixture[str], path: Path
) -> None:
    remove_generated_files(project)
    git(project, "rm", "-f", str(RECORD))
    (project / path).parent.mkdir(parents=True, exist_ok=True)
    (project / path).write_text("ENTRY = 1\n", encoding="utf-8")
    git(project, "add", "-A")
    assert "(not in the commit)" in refused(project, capsys)


def test_a_deleted_record_is_refused_once_there_was_one_only_while_there_is_code(
    project: Path,
) -> None:
    """A project whose last job went keeps its record, which is compared as ever."""
    remove_generated_files(project)
    assert yaml_check.check(project) == 1


@pytest.mark.parametrize(
    ("path", "old", "new"),
    [
        (SPEC, "One row per day.", "One row per day and channel."),
        (CONTRACT, "id: daily_sales", "id: daily_sales\ndescription: Sales."),
        (SETTINGS, "25", "30"),
        (SOURCE_SERVERS, "60", "90"),
        (DESTINATION_SERVERS, "60", "90"),
        (FUNCTIONS, "return orders", "return orders.distinct()"),
        (ENTRY_SCRIPT, "1", "2"),
        (PACKAGE / "loads/daily_sales.py", "1", "2"),
        (Path("tests/fixtures/daily_sales/inputs.py"), "[]", "[1]"),
        (Path("tests/fixtures/daily_sales/expected.py"), "[]", "[1]"),
        (Path("tests/unit/daily_sales/test_daily_sales_transformations.py"), "1", "2"),
        (Path("tests/integration/test_daily_sales_integration.py"), "1", "2"),
        (Path("tests/end_to_end/test_daily_sales_e2e.py"), "1", "2"),
        (MAIN_TF, "timeout_minutes = 60", "timeout_minutes = 90"),
    ],
    ids=lambda value: value.name if isinstance(value, Path) else "",
)
def test_a_change_on_either_side_is_refused_until_it_is_recorded(
    project: Path, capsys: pytest.CaptureFixture[str], path: Path, old: str, new: str
) -> None:
    replace(project, path, old, new)

    output = refused(project, capsys)
    assert re.search(rf"- {re.escape(str(path))}( AMEND:JOBS)? \(changed\)", output)

    assert record(project)
    assert yaml_check.check(project) == 0


@pytest.mark.parametrize(
    ("path", "old", "new"),
    [
        (SPEC, "aaaaaaaaaaaa", "bbbbbbbbbbbb"),
        (SPEC, "# The job's spec.", "# The spec of the job."),
        (MAIN_TF, "tags = var.tags", "tags = {}"),
        (PACKAGE / "runtime/load.py", "1", "2"),
    ],
    ids=["review value", "YAML comment", "main.tf outside the markers", "shared runtime"],
)
def test_a_change_nothing_follows_from_passes(
    project: Path, path: Path, old: str, new: str
) -> None:
    replace(project, path, old, new)
    assert yaml_check.check(project) == 0


def test_a_deleted_job_is_refused_until_it_is_recorded(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    git(project, "rm", "-r", "-f", str(SPEC.parent))
    output = refused(project, capsys)
    assert f"{SPEC} (recorded, but not in the commit" in output
    assert f"{FUNCTIONS} (recorded, but not in the commit" in output

    assert record(project)
    assert yaml_check.check(project) == 0


def test_a_new_file_counts_once_it_is_added_to_git(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    new = PACKAGE / "extracts/orders_raw.py"
    (project / new).parent.mkdir()
    (project / new).write_text("EXTRACT = 1\n", encoding="utf-8")
    assert yaml_check.check(project) == 0

    git(project, "add", str(new))
    assert f"{new} (new)" in refused(project, capsys)

    assert record(project)
    assert yaml_check.check(project) == 0

    git(project, "rm", "--cached", str(new))
    assert f"{new} (recorded, but not in the commit" in refused(project, capsys)


def test_files_that_belong_to_no_job_do_not_count(project: Path) -> None:
    for path in (
        "tests/fixtures/extracts/tables.py",
        "tests/fixtures/loads/tables.py",
        "tests/unit/runtime/test_load.py",
        "tests/unit/utils/test_catalog.py",
        "tests/unit/scripts/test_yaml_check.py",
        PACKAGE / "extracts/__init__.py",
        "docs/notes.yaml",
    ):
        (project / path).parent.mkdir(parents=True, exist_ok=True)
        (project / path).write_text("OTHER = 1\n", encoding="utf-8")
    git(project, "add", "-A")
    assert yaml_check.check(project) == 0


def test_the_check_writes_nothing(project: Path) -> None:
    replace(project, FUNCTIONS, "return orders", "return orders.distinct()")
    before = {path: path.read_bytes() for path in project.rglob("*") if path.is_file()}
    assert yaml_check.check(project) == 1
    assert {path: path.read_bytes() for path in project.rglob("*") if path.is_file()} == before


# --- The contracts and their StructTypes ---------------------------------------------------


@pytest.mark.parametrize(
    ("old", "new", "difference"),
    [
        ('"units", IntegerType()', '"units", LongType()', "units is int, not bigint"),
        ("IntegerType(), nullable=True", "IntegerType(), nullable=False", "units is optional"),
        ('"units"', '"unit"', "units is missing in the StructType"),
        ('"units"', '"unit"', "unit is only in the StructType"),
        (
            '        StructField("units", IntegerType(), nullable=True),\n',
            '        StructField("units", IntegerType(), nullable=True),\n' * 2,
            "the StructType repeats one",
        ),
        ("daily_sales_schema", "sales_schema", "daily_sales: by its contract, it has no Struct"),
        ('metadata={"minimum": "0"}', 'metadata={"minimum": "1"}', "gmv_eur has the rules"),
        ('"enum": ["web", "app"]', '"enum": ["web"]', "channel has the rules"),
        ('metadata={"timezone": True}', "metadata={}", "placed_at has the rules"),
        ("orders_raw_schema", "orders_schema", "orders_raw: by its contract, it has no StructType"),
        ("orders_raw_schema", "orders_schema", "orders: a StructType without a contract"),
    ],
)
def test_a_contract_that_differs_from_its_struct_type_is_refused(
    project: Path,
    capsys: pytest.CaptureFixture[str],
    old: str,
    new: str,
    difference: str,
) -> None:
    replace(project, SCHEMA_MODULE, old, new)
    assert difference in refused(project, capsys)
    assert not record(project)


def test_the_check_reads_the_struct_types_source_not_a_compiled_copy(
    project: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """An edit of the same length, in a file with the same time, is what a compiled copy misses."""
    monkeypatch.setattr(sys, "dont_write_bytecode", False)
    module = project / SCHEMA_MODULE
    assert yaml_check.check(project) == 0
    before = module.stat()
    replace(project, SCHEMA_MODULE, 'metadata={"minimum": "0"}', 'metadata={"minimum": "1"}')
    os.utime(module, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert "gmv_eur has the rules" in refused(project, capsys)
    assert not (module.parent / "__pycache__").exists()


def test_only_a_contract_in_use_needs_a_struct_type(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    text = (project / SOURCE_CONTRACT).read_text(encoding="utf-8")
    contract = PACKAGE / "contracts/returns_raw_data_contract.yaml"
    (project / contract).write_text(text.replace("orders", "returns"), encoding="utf-8")
    assert record(project)

    script = PACKAGE / "extracts/returns_raw.py"
    (project / script).parent.mkdir()
    (project / script).write_text("EXTRACT = 1\n", encoding="utf-8")
    assert not record(project)
    assert "returns_raw: by its contract, it has no StructType" in refused(project, capsys)


@pytest.mark.parametrize(
    ("type_text", "simple_string"),
    [
        ("string", "string"),
        ("int", "int"),
        ("bigint", "bigint"),
        ("smallint", "smallint"),
        ("tinyint", "tinyint"),
        ("double", "double"),
        ("float", "float"),
        ("boolean", "boolean"),
        ("date", "date"),
        ("timestamp", "timestamp"),
        ("decimal(38, 4)", "decimal(38,4)"),
    ],
)
def test_column_type_reads_every_type_a_contract_may_use(
    type_text: str, simple_string: str
) -> None:
    assert yaml_check.column_type(type_text).simpleString() == simple_string


def test_a_decimal_enum_and_every_bound_are_compared_as_text() -> None:
    entry = {
        "primaryKey": True,
        "enum": [{"value": 1.5}, {"value": "2.50"}],
        "logicalTypeOptions": {"minimum": 0, "exclusiveMaximum": 9.5, "maxLength": 3},
    }
    assert yaml_check.column_metadata(entry, yaml_check.column_type("decimal(4,2)")) == {
        "primaryKey": True,
        "enum": ["1.5", "2.50"],
        "minimum": "0",
        "exclusiveMaximum": "9.5",
        "maxLength": 3,
    }


def test_columns_in_another_order_are_refused(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    units = "      - name: units\n        physicalType: int\n        required: false\n"
    replace(project, CONTRACT, units, "")
    replace(project, CONTRACT, "      - name: order_date\n", f"{units}      - name: order_date\n")
    assert "its columns are in another order" in refused(project, capsys)


def test_a_struct_type_module_that_does_not_run_is_refused(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    replace(project, SCHEMA_MODULE, "    LongType,\n", "    LongerType,\n")
    assert f"{SCHEMA_MODULE}: it doesn't run" in refused(project, capsys)


# --- The five changes a loaded output can't take ------------------------------------------

UNITS = "      - name: units\n        physicalType: int\n        required: false\n"
CHANNEL = """\
      - name: channel
        physicalType: string
        required: true
        primaryKey: true
        enum:
          - value: web
          - value: app
"""
CHANNEL_FIELD = """\
        StructField(
            "channel",
            StringType(),
            nullable=False,
            metadata={"primaryKey": True, "enum": ["web", "app"]},
        ),
"""
UNITS_FIELD = '        StructField("units", IntegerType(), nullable=True),\n'


def change_column(root: Path, contract: tuple[str, str], struct: tuple[str, str]) -> None:
    """Change a column in the contract and in its StructType, as one commit does."""
    replace(root, CONTRACT, *contract)
    replace(root, SCHEMA_MODULE, *struct)


BREAKING = {
    "a new required column": (
        (
            UNITS,
            f"{UNITS}      - name: orders\n        physicalType: int\n        required: true\n",
        ),
        (
            UNITS_FIELD,
            f'{UNITS_FIELD}        StructField("orders", IntegerType(), nullable=False),\n',
        ),
        "new column orders is required",
    ),
    "an optional column made required": (
        (UNITS, UNITS.replace("false", "true")),
        (UNITS_FIELD, UNITS_FIELD.replace("nullable=True", "nullable=False")),
        "column units was optional and is now required",
    ),
    "a type of another kind": (
        (UNITS, UNITS.replace("int", "string")),
        (UNITS_FIELD, UNITS_FIELD.replace("IntegerType", "StringType")),
        "column units changes from int to string",
    ),
    "a narrower type": (
        ("decimal(12,2)", "decimal(10,2)"),
        ("DecimalType(12, 2)", "DecimalType(10, 2)"),
        "column gmv_eur changes from decimal(12,2) to decimal(10,2)",
    ),
    "a column leaving the key": (
        ("        primaryKey: true\n        enum:\n", "        enum:\n"),
        ('metadata={"primaryKey": True, "enum"', 'metadata={"enum"'),
        "column channel leaves the primary key",
    ),
    "an optional column joining the key": (
        (UNITS, f"{UNITS}        primaryKey: true\n"),
        (UNITS_FIELD, UNITS_FIELD.replace("=True)", '=True, metadata={"primaryKey": True})')),
        "column units is optional and in the primary key, which can't hold a null. Leave it out",
    ),
    "a key column made optional": (
        (CHANNEL, CHANNEL.replace("required: true", "required: false")),
        (CHANNEL_FIELD, CHANNEL_FIELD.replace("nullable=False", "nullable=True")),
        "column channel is optional and in the primary key, which can't hold a null. Keep requ",
    ),
    "a key column removed": (
        (CHANNEL, ""),
        (CHANNEL_FIELD, ""),
        "column channel leaves the primary key",
    ),
}


@pytest.mark.parametrize("case", BREAKING)
def test_a_breaking_change_to_a_loaded_output_is_refused_and_never_recorded(
    project: Path, capsys: pytest.CaptureFixture[str], case: str
) -> None:
    contract, struct, message = BREAKING[case]
    before = (project / RECORD).read_bytes()
    change_column(project, contract, struct)

    assert message in refused(project, capsys)
    assert not record(project)

    # Before the StructType is changed too, the advice is the same: change the contract.
    (project / SCHEMA_MODULE).write_text(FILES[SCHEMA_MODULE], encoding="utf-8")
    output = refused(project, capsys)
    assert message in output
    assert "StructType differ" not in output
    assert (project / RECORD).read_bytes() == before


@pytest.mark.parametrize("case", BREAKING)
def test_an_output_that_is_not_loaded_may_take_any_change(project: Path, case: str) -> None:
    replace(project, CONTRACT, "property: destination", "property: table")
    assert record(project)
    contract, struct, _ = BREAKING[case]
    change_column(project, contract, struct)
    assert record(project)


def move_main(root: Path, old: str | None = None, new: str = "") -> None:
    """Give main another daily_sales contract, or none, and no record of it; keep the branch."""
    text, record = ((root / path).read_text(encoding="utf-8") for path in (CONTRACT, RECORD))
    git(root, "rm", "--cached", str(RECORD))
    if old is None:
        git(root, "rm", "--cached", str(CONTRACT))
    else:
        replace(root, CONTRACT, old, new)
        git(root, "add", str(CONTRACT))
    git(root, "-c", "user.name=T", "-c", "user.email=t@example.com", "commit", "-m", "Main")
    git(root, "update-ref", "refs/remotes/origin/main", "HEAD")
    (root / CONTRACT).write_text(text, encoding="utf-8")
    (root / RECORD).write_text(record, encoding="utf-8")
    git(root, "add", "-A")


@pytest.mark.parametrize("case", BREAKING)
def test_a_new_output_may_take_any_change_until_its_contract_is_on_main(
    project: Path, case: str
) -> None:
    """The first draft, recorded on the branch, is no older date in the lake."""
    move_main(project)
    contract, struct, _ = BREAKING[case]
    change_column(project, contract, struct)
    assert record(project)
    git(project, "add", "-A")
    assert yaml_check.check(project) == 0


def test_a_column_removed_from_a_new_output_leaves_no_trace(project: Path) -> None:
    move_main(project)
    change_column(project, (UNITS, ""), (UNITS_FIELD, ""))
    assert record(project)
    columns = json.loads((project / RECORD).read_text(encoding="utf-8"))["loaded_columns"]
    assert "units" not in columns["daily_sales"]


def test_an_output_main_has_without_a_destination_is_held_to_mains_contract(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The load is new, but the output's older dates are in the lake, and its first run reads
    them all."""
    move_main(project, "property: destination", "property: table")
    assert yaml_check.check(project) == 0
    contract, struct, message = BREAKING["an optional column made required"]
    change_column(project, contract, struct)
    assert message in refused(project, capsys)
    assert not record(project)


@pytest.mark.parametrize(
    ("contract", "struct"),
    [
        (
            (UNITS, UNITS.replace("int", "bigint")),
            (UNITS_FIELD, UNITS_FIELD.replace("Integer", "Long")),
        ),
        ((UNITS, ""), (UNITS_FIELD, "")),
        (
            (UNITS, UNITS + UNITS.replace("units", "orders")),
            (UNITS_FIELD, UNITS_FIELD + UNITS_FIELD.replace("units", "orders")),
        ),
    ],
    ids=["a wider type", "a removed column", "a new optional column"],
)
def test_a_change_the_load_can_apply_is_recorded(
    project: Path, contract: tuple[str, str], struct: tuple[str, str]
) -> None:
    change_column(project, contract, struct)
    assert record(project)
    assert yaml_check.check(project) == 0


def test_a_removed_column_comes_back_only_in_a_type_its_older_values_fit(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    change_column(project, (UNITS, ""), (UNITS_FIELD, ""))
    assert record(project)
    columns = json.loads((project / RECORD).read_text(encoding="utf-8"))["loaded_columns"]
    assert columns["daily_sales"]["units"] == "int removed"
    assert record(project)

    after = ("      - name: gmv_eur\n", '        StructField("gmv_eur"')
    text, field = UNITS.replace("int", "string"), UNITS_FIELD.replace("Integer", "String")
    change_column(project, (after[0], text + after[0]), (after[1], field + after[1]))
    assert "column units changes from int to string" in refused(project, capsys)
    assert not record(project)

    change_column(
        project, (text, UNITS.replace("int", "bigint")), ('units", String', 'units", Long')
    )
    assert record(project)


def test_undoing_a_recorded_change_is_refused(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    required = "physicalType: decimal(12,2)\n        required: "
    field = '"gmv_eur", DecimalType(12, 2), nullable='
    change_column(
        project, (f"{required}true", f"{required}false"), (f"{field}False", f"{field}True")
    )
    assert record(project)
    change_column(
        project, (f"{required}false", f"{required}true"), (f"{field}True", f"{field}False")
    )
    output = refused(project, capsys)
    assert "not even to undo or revert an earlier one" in output
    assert "column gmv_eur was optional and is now required" in output


# --- The columns main recorded -------------------------------------------------------------

NOTE = "      - name: note\n        physicalType: string\n        required: false\n"
NOTE_FIELD = '        StructField("note", StringType(), nullable=True),\n'
REQUIRED = "physicalType: decimal(12,2)\n        required: "
FIELD = '"gmv_eur", DecimalType(12, 2), nullable='


@pytest.fixture
def merged(project: Path) -> Path:
    """The project on a branch, after main took a change that made gmv_eur optional."""
    change_column(
        project, (f"{REQUIRED}true", f"{REQUIRED}false"), (f"{FIELD}False", f"{FIELD}True")
    )
    assert record(project)
    commit(project, "Make gmv_eur optional")
    git(project, "update-ref", "refs/remotes/origin/main", "HEAD")
    git(project, "switch", "-c", "change")
    return project


def revert_last_commit(root: Path) -> None:
    """Take the files, the record included, back to the commit before the last."""
    git(root, "checkout", "HEAD^1", "--", ".")


def test_a_revert_of_a_merged_change_is_refused_although_the_record_goes_back_too(
    merged: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    revert_last_commit(merged)
    assert "column gmv_eur was optional and is now required" in refused(merged, capsys)
    assert not record(merged)


@pytest.fixture
def added(project: Path) -> Path:
    """The project on a branch, after main took a change that added the text column note."""
    change_column(project, (UNITS, UNITS + NOTE), (UNITS_FIELD, UNITS_FIELD + NOTE_FIELD))
    assert record(project)
    commit(project, "Add note")
    git(project, "update-ref", "refs/remotes/origin/main", "HEAD")
    git(project, "switch", "-c", "change")
    return project


def test_a_revert_of_an_added_column_is_refused_until_the_column_is_recorded_as_removed(
    added: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    revert_last_commit(added)
    output = refused(added, capsys)
    assert f"- {RECORD} (its columns of daily_sales: out of date, as after a revert)" in output
    assert "run engineering-automation modify run ." in output

    assert record(added)
    columns = json.loads((added / RECORD).read_text(encoding="utf-8"))["loaded_columns"]
    assert columns["daily_sales"]["note"] == "string removed"
    assert yaml_check.check(added) == 0

    text, field = NOTE.replace("string", "int"), NOTE_FIELD.replace("String", "Integer")
    change_column(added, (UNITS, UNITS + text), (UNITS_FIELD, UNITS_FIELD + field))
    assert "column note changes from string to int" in refused(added, capsys)
    assert not record(added)


def test_a_revert_that_takes_a_columns_wider_type_back_is_refused_until_it_is_recorded(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """units is dropped as int, comes back as bigint, and that is reverted: the dates in between
    hold bigint values, so the record must not go back to int."""
    change_column(project, (UNITS, ""), (UNITS_FIELD, ""))
    assert record(project)
    commit(project, "Drop units")
    after = ("      - name: gmv_eur\n", '        StructField("gmv_eur"')
    text, field = UNITS.replace("int", "bigint"), UNITS_FIELD.replace("Integer", "Long")
    change_column(project, (after[0], text + after[0]), (after[1], field + after[1]))
    assert record(project)
    commit(project, "Bring units back as bigint")
    git(project, "update-ref", "refs/remotes/origin/main", "HEAD")

    revert_last_commit(project)
    assert "its columns of daily_sales: out of date" in refused(project, capsys)
    assert record(project)
    columns = json.loads((project / RECORD).read_text(encoding="utf-8"))["loaded_columns"]
    assert columns["daily_sales"]["units"] == "bigint removed"
    assert yaml_check.check(project) == 0


def test_ci_refuses_the_merge_of_such_a_revert(
    added: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    git(added, "update-ref", "-d", "refs/remotes/origin/main")
    revert_last_commit(added)
    commit(added, "Revert, as the merge commit GitHub checks out")
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    assert "its columns of daily_sales: out of date" in refused(added, capsys)


def test_ci_compares_with_the_commit_the_pull_request_merges_into(
    merged: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    git(merged, "update-ref", "-d", "refs/remotes/origin/main")
    revert_last_commit(merged)
    commit(merged, "Revert, as the merge commit GitHub checks out")
    assert yaml_check.check(merged) == 0

    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    assert "column gmv_eur was optional and is now required" in refused(merged, capsys)


def test_ci_without_the_commit_it_compares_with_is_refused(
    project: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    assert "quality's checkout needs fetch-depth: 2" in refused(project, capsys)


def test_a_branch_that_is_only_behind_main_passes(merged: Path) -> None:
    git(merged, "switch", "-c", "behind", "HEAD^1")
    assert yaml_check.check(merged) == 0


def test_a_project_whose_main_has_no_record_yet_passes(project: Path) -> None:
    git(project, "rm", "--cached", str(RECORD))
    git(project, "-c", "user.name=T", "-c", "user.email=t@example.com", "commit", "-m", "Before")
    git(project, "update-ref", "refs/remotes/origin/main", "HEAD")
    git(project, "add", str(RECORD))
    assert yaml_check.check(project) == 0


# --- Files that can't be read --------------------------------------------------------------


@pytest.mark.parametrize(
    ("path", "old", "new", "message"),
    [
        (CONTRACT, "name: units", "name: <column>", "schema[0].properties[2].name"),
        (CONTRACT, "name: units", "name: channel", "one column name twice"),
        (CONTRACT, "physicalType: int", "physicalType: integer", "column units: 'integer' is no"),
        (CONTRACT, "physicalType: decimal(12,2)", "physicalType: decimal(2,12)", "column gmv_eur"),
        (CONTRACT, "        required: false\n", "", "column units: required and primaryKey"),
        (CONTRACT, "- value: web", "- web", "column channel: enum must be a list"),
        (CONTRACT, "name: units", "name: [units]", "columns whose names are text"),
        (CONTRACT, "id: daily_sales", "on: daily_sales", "a key isn't text"),
        (CONTRACT, "decimal(12,2)", "decimal(39,2)", "column gmv_eur: 'decimal(39,2)' is no"),
        (CONTRACT, "    properties:\n", "    columns:\n", "isn't a list of named columns"),
        (SPEC, "job:", "job: [", "isn't valid YAML"),
        (SETTINGS, "monthly_budget_usd: 25", "25", "holds no keys"),
        (MAIN_TF, "  # <<< AMEND:JOBS\n", "", "the AMEND:JOBS markers aren't one pair"),
        (MAIN_TF, "  # >>> AMEND:JOBS\n", "", "the AMEND:JOBS markers aren't one pair"),
        (
            MAIN_TF,
            "  # <<< AMEND:JOBS\n",
            "  # <<< AMEND:JOBS\n  # >>> AMEND:JOBS\n  # <<< AMEND:JOBS\n",
            "the AMEND:JOBS markers aren't one pair",
        ),
    ],
)
def test_a_file_that_cannot_be_read_is_refused_and_named(
    project: Path, capsys: pytest.CaptureFixture[str], path: Path, old: str, new: str, message: str
) -> None:
    replace(project, path, old, new)
    output = refused(project, capsys)
    assert f"- {path}: " in output
    assert message in output
    assert "Changed since" not in output
    assert not record(project)


def test_a_missing_main_tf_is_refused(project: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (project / MAIN_TF).unlink()
    assert f"- {MAIN_TF}: " in refused(project, capsys)


def test_a_record_with_a_merge_conflict_is_refused_and_kept(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    text = (project / RECORD).read_text(encoding="utf-8")
    (project / RECORD).write_text(f"<<<<<<< HEAD\n{text}", encoding="utf-8")
    assert "after a merge conflict" in refused(project, capsys)
    assert not record(project)
    assert (project / RECORD).read_text(encoding="utf-8").startswith("<<<<<<<")


def test_two_branches_recordings_never_merge_unnoticed(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Each branch changed one file and recorded it; the two lines stand far apart."""
    git(project, "switch", "-c", "ours")
    replace(project, MAIN_TF, "timeout_minutes = 60", "timeout_minutes = 90")
    assert record(project)
    commit(project, "Raise the timeout")
    git(project, "switch", "-c", "theirs", "origin/main")
    replace(project, SETTINGS, "25", "30")
    assert record(project)
    commit(project, "Raise the budget")
    git(project, "switch", "ours")
    # CI's runner has no Git identity, which a merge needs as a commit does.
    merged = subprocess.run(
        ["git", "-c", "user.name=T", "-c", "user.email=t@example.com", "merge", "theirs"],
        cwd=project,
        capture_output=True,
        text=True,
    )
    assert f"Merge conflict in {RECORD}" in merged.stdout

    # Put together by hand, with each side's own line, it still isn't one command's.
    ours, theirs = (
        json.loads(
            subprocess.run(
                ["git", "show", f"{branch}:{RECORD}"], cwd=project, capture_output=True, check=True
            ).stdout
        )
        for branch in ("ours", "theirs")
    )
    part = f"{MAIN_TF} AMEND:JOBS"
    theirs["files"][part] = ours["files"][part]
    (project / RECORD).write_text(json.dumps(theirs, indent=2, sort_keys=True), encoding="utf-8")
    commit(project, "Merge main")
    assert "records. Run git checkout origin/main --" in refused(project, capsys)
    assert not record(project)


@pytest.fixture
def merge(project: Path) -> Path:
    """The branch in the middle of merging main: main raised the budget, the branch a timeout,
    and the record's conflict is resolved to main's side."""
    git(project, "switch", "-c", "timeout")
    replace(project, MAIN_TF, "timeout_minutes = 60", "timeout_minutes = 90")
    assert record(project)
    commit(project, "Raise the timeout")
    git(project, "switch", "-c", "budget", "origin/main")
    replace(project, SETTINGS, "25", "30")
    assert record(project)
    commit(project, "Raise the budget")
    git(project, "update-ref", "refs/remotes/origin/main", "HEAD")
    git(project, "switch", "timeout")
    identity = ["-c", "user.name=T", "-c", "user.email=t@example.com"]
    subprocess.run(
        ["git", *identity, "merge", "--no-commit", "budget"], cwd=project, capture_output=True
    )
    assert (project / ".git/MERGE_HEAD").is_file()
    git(project, "checkout", "budget", "--", str(RECORD))
    return project


def test_a_merge_is_committed_before_its_files_are_recorded(
    merge: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The recording needs the merge commit, so the check can't ask for it first; the next
    commit, and CI, are held to the record again."""
    assert yaml_check.check(merge) == 0
    assert "After it, run engineering-automation modify run ." in capsys.readouterr().out
    commit(merge, "Merge main")
    assert f"- {MAIN_TF} AMEND:JOBS (changed)" in refused(merge, capsys)
    assert record(merge)
    git(merge, "add", "-A")
    assert yaml_check.check(merge) == 0


def test_a_merge_is_still_refused_for_a_breaking_change(
    merge: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    contract, struct, message = BREAKING["an optional column made required"]
    change_column(merge, contract, struct)
    output = refused(merge, capsys)
    assert message in output
    assert "Changed since" not in output


def test_the_record_holds_one_line_per_file(project: Path) -> None:
    text = (project / RECORD).read_text(encoding="utf-8")
    entries = json.loads(text)
    assert str(SPEC) in entries["files"]
    for path in entries["files"]:
        assert sum(f'"{path}"' in line for line in text.splitlines()) == 1
    assert entries["loaded_columns"]["daily_sales"]["gmv_eur"] == "decimal(12,2) required"
    assert "orders_raw" not in entries["loaded_columns"]


def test_the_user_is_never_sent_to_a_generated_file(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Every way out is a change to the YAML or a command."""
    replace(project, SCHEMA_MODULE, '"units", IntegerType()', '"units", LongType()')
    replace(project, FUNCTIONS, "return orders", "return orders.distinct()")
    output = refused(project, capsys)
    assert "Change src" not in output
    assert output.count("engineering-automation modify run .") == 2
