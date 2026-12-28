"""The YAML check: refuses a commit whose YAML and generated files were not brought in line.

A pre-commit hook runs it on every commit, and CI's `quality` job runs the same hooks on every
pull request:

    python -m scripts.yaml_check            # check; writes nothing
    python -m scripts.yaml_check --record   # record the files as they are: `make record-yaml`

It never runs `modify`, calls no model and needs no network. Job specs, contracts and settings
files are what a person edits; the functions, test data, job code and Terraform maps follow
from them. Once both sides are in line, `--record` writes a fingerprint of every file of both
into `revisions/yaml-check.json`, which is committed with them. The check then refuses:

1. a contract it can't read, an unfilled skeleton included, and any other YAML file that isn't
   valid YAML;
2. one of five changes to the columns of a loaded output (a contract with a `destination`) that
   the load can't apply to the dates already in the lake, or to its table's primary key;
3. a contract whose columns differ from its StructType in `schema_definitions.py`;
4. a YAML file or a generated file changed, added or removed since the last recording, or a
   recording that no longer holds every column a loaded output had, as after a revert;
5. a recording put together from two branches': each side was in line on its own, but nobody has
   looked at the two together. The record's checksum over its own content tells, and it makes Git
   report a conflict whenever both branches recorded something.

For the second, an output whose contract main doesn't have yet is left out: no older dates of it
are in the lake. The fourth is left out twice: before a project's first recording, while no
job, extract or load has code, since nothing can be out of line with the YAML yet; and while a
merge is being committed, since the recording can see all of main's changes only afterwards.

Passing means: both sides were recorded together and neither has changed since. It can't tell
whether a function does what its description says; the tests compare each function with the
rows a person reviewed.

`--record` refuses the first three as well, so none of them can be recorded. For the second,
both compare a contract with the columns recorded last, on this branch and on main. The
StructType wouldn't show the change, since a commit changes the contract and its StructType
together. Nor would this branch's recording alone show a revert of a merged change, since that
takes the recording back too.
"""

import hashlib
import json
import os
import re
import runpy
import subprocess
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql.types import (
    BooleanType,
    ByteType,
    DataType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from kpi_lakehouse.runtime.load import converts_exactly

ROOT = Path(__file__).resolve().parent.parent
PACKAGE = "src/kpi_lakehouse"
CONTRACT_SUFFIX = "_data_contract.yaml"
SCHEMA_MODULE = f"{PACKAGE}/utils/schema/schema_definitions.py"
TERRAFORM_MAIN = "infra/terraform/main.tf"
# A job's record is revisions/<job>.json, and no job's name holds a hyphen.
RECORD = "revisions/yaml-check.json"
RECORD_COMMAND = "make record-yaml"
MAINS_RECORD = f"git checkout origin/main -- {RECORD}"

# The files a person edits: job specs, contracts and settings files.
YAML_FILES = re.compile(rf"{PACKAGE}/(jobs/[^/]+/[^/]+|contracts/[^/]+|[^/]+)\.yaml")
# The files that follow from them, one alternative a line: a job's code; the extracts' and
# loads' entry scripts; a job's test data; its unit tests; its integration and end-to-end
# tests. tests/fixtures/extracts/ and tests/unit/runtime/, utils/ and scripts/ belong to no
# job. The StructType module and main.tf are read in ways of their own.
GENERATED_FILES = re.compile(
    rf"{PACKAGE}/jobs/[^/]+/[^/]+\.py"
    rf"|{PACKAGE}/(extracts|loads)/(?!__init__)[^/]+\.py"
    r"|tests/fixtures/(?!extracts/)[^/]+/[^/]+\.py"
    r"|tests/unit/(?!(runtime|utils|scripts)/)[^/]+/[^/]+\.py"
    r"|tests/integration/test_[^/]+_integration\.py"
    r"|tests/end_to_end/test_[^/]+_e2e\.py"
)
MARKER = re.compile(r"\s*# (>>>|<<<) (AMEND:[A-Z]+)\s*")
PLACEHOLDER = re.compile(r"\s*<.+>\s*")

# A contract's physicalType, as the StructType module writes it; decimal(p,s) is read apart.
SIMPLE_TYPES: dict[str, DataType] = {
    "string": StringType(),
    "int": IntegerType(),
    "bigint": LongType(),
    "smallint": ShortType(),
    "tinyint": ByteType(),
    "double": DoubleType(),
    "float": FloatType(),
    "boolean": BooleanType(),
    "date": DateType(),
    "timestamp": TimestampType(),
}
DECIMAL = re.compile(r"decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)")

# The rules of a column that its StructField carries in its metadata, by their ODCS names. A
# bound is held as text, since metadata is JSON, and so is each enum value of a TEXT_TYPES column.
BOUND_RULES = ("minimum", "exclusiveMinimum", "maximum", "exclusiveMaximum")
PLAIN_RULES = ("minLength", "maxLength", "pattern", "format", "timezone", "defaultTimezone")
TEXT_TYPES = (DecimalType, DateType, TimestampType)


class UnreadableError(ValueError):
    """A YAML file, the StructType module, main.tf or the record can't be read as it should."""


@dataclass(frozen=True)
class Column:
    """One column of a contract: what its StructField holds, and what a loaded table depends on.

    Attributes:
        name: The column's name.
        type_text: Its `physicalType`, as the contract writes it.
        required: Whether the contract says `required: true`.
        key: Whether it is one of the contract's `primaryKey` columns.
        metadata: The rules its StructField carries.
    """

    name: str
    type_text: str
    required: bool
    key: bool
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def layout(self) -> str:
        """What the record holds of a loaded output's column, e.g. `decimal(12,2) required key`."""
        flags = (("required", self.required), ("key", self.key))
        return " ".join([self.type_text.replace(" ", ""), *(name for name, on in flags if on)])


@dataclass
class Snapshot:
    """The project's files as they are, or as they were when they were last recorded.

    Attributes:
        files: Each YAML file a person edits, each file that follows from them, and each marked
            part of main.tf, by path, to its fingerprint.
        loaded_columns: Each loaded output's columns, contract to column to `Column.layout`. A
            column the contract no longer has stays, with its last type and `removed`, since
            older dates still hold it.
    """

    files: dict[str, str] = field(default_factory=dict)
    loaded_columns: dict[str, dict[str, str]] = field(default_factory=dict)


@dataclass
class Findings:
    """What the check refuses, one list per kind, each entry a finished line.

    Attributes:
        unreadable: Files that can't be read.
        breaking: Changes to a loaded output the load can't apply.
        struct_types: Contracts that differ from their StructType.
        unrecorded: Files changed, added or removed since the last recording.
    """

    unreadable: list[str] = field(default_factory=list)
    breaking: list[str] = field(default_factory=list)
    struct_types: list[str] = field(default_factory=list)
    unrecorded: list[str] = field(default_factory=list)


def fingerprint(content: bytes) -> str:
    """Give the 12 hex characters that stand for a file's content.

    Args:
        content: The bytes to stand for.

    Returns:
        The first 12 hex characters of their SHA-256.
    """
    return hashlib.sha256(content).hexdigest()[:12]


def list_files(root: Path, *, new_files: bool) -> list[str]:
    """List the project's files as Git knows them, so files outside the commit don't count.

    Args:
        root: The project's folder.
        new_files: Also list files not added to Git yet, as the recording does: it runs before
            `git add`.

    Returns:
        The paths of the files that exist, relative to the project's folder, sorted.
    """
    options = ["--others", "--exclude-standard"] if new_files else []
    listed = subprocess.run(
        ["git", "ls-files", "-z", "--cached", *options],
        cwd=root,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return sorted({path for path in listed.split("\0") if path and (root / path).is_file()})


def read_yaml(path: Path) -> dict[str, Any]:
    """Read a YAML file whose top level is a mapping, as every file the check reads is.

    Args:
        path: The file.

    Returns:
        Its content.

    Raises:
        UnreadableError: If it isn't valid YAML, or its top level isn't a mapping.
    """
    try:
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (yaml.YAMLError, ValueError) as exc:
        raise UnreadableError(f"it isn't valid YAML: {' '.join(str(exc).split())}") from exc
    if not isinstance(document, dict):
        raise UnreadableError("it holds no keys at its top level")
    return document


def yaml_fingerprint(document: Mapping[str, Any]) -> str:
    """Give a YAML file's fingerprint, from what it says rather than how it is written.

    Comments, blank lines and the order of keys don't count. Neither does a job spec's
    `review:` value: it is pasted in after the test data is final, and recording it would
    make every review ask for a new recording.

    Args:
        document: The file's content.

    Returns:
        Its fingerprint.

    Raises:
        UnreadableError: If a key isn't text, as `on` and `no`, which YAML reads as true or false.
    """
    content = dict(document)
    if isinstance(content.get("job"), dict):
        content["job"] = {key: value for key, value in content["job"].items() if key != "review"}
    try:
        return fingerprint(json.dumps(content, sort_keys=True, default=str).encode())
    except TypeError as exc:
        raise UnreadableError(
            "a key isn't text (YAML reads on, off, yes and no as true or false)"
        ) from exc


def placeholders(value: Any, path: str = "") -> list[str]:
    """List every value of a contract still shaped like `<...>`, as a skeleton holds them.

    Args:
        value: The contract's content, or a part of it.
        path: Where the part stands; left out by the caller.

    Returns:
        Each unfilled value's path, such as `schema[0].properties[1].name`.
    """
    if isinstance(value, str):
        return [path] if PLACEHOLDER.fullmatch(value) else []
    if isinstance(value, dict):
        parts = [(f"{path}.{key}" if path else str(key), part) for key, part in value.items()]
    elif isinstance(value, list):
        parts = [(f"{path}[{index}]", part) for index, part in enumerate(value)]
    else:
        return []
    return [found for part_path, part in parts for found in placeholders(part, part_path)]


def column_type(text: str) -> DataType:
    """Turn a contract's `physicalType` into its PySpark type.

    Args:
        text: The type as the contract writes it, such as `bigint` or `decimal(12,2)`.

    Returns:
        The PySpark type.

    Raises:
        UnreadableError: If it is no type a contract may use.
    """
    if text in SIMPLE_TYPES:
        return SIMPLE_TYPES[text]
    decimal = DECIMAL.fullmatch(text)
    if decimal and 1 <= int(decimal[1]) <= 38 and int(decimal[2]) <= int(decimal[1]):
        return DecimalType(int(decimal[1]), int(decimal[2]))
    raise UnreadableError(
        f"{text!r} is no column type; write one of {', '.join(SIMPLE_TYPES)} or decimal(p,s)"
    )


def column_metadata(entry: Mapping[str, Any], data_type: DataType) -> dict[str, Any]:
    """Give the rules a column's StructField carries, as the StructType module writes them.

    Args:
        entry: The column's entry in the contract.
        data_type: Its type.

    Returns:
        The rules the column sets, by their ODCS names.
    """
    options = entry.get("logicalTypeOptions") or {}
    metadata: dict[str, Any] = {}
    if entry.get("primaryKey"):
        metadata["primaryKey"] = True
    if entry.get("enum"):
        values = [item["value"] for item in entry["enum"]]
        as_text = isinstance(data_type, TEXT_TYPES)
        metadata["enum"] = [str(value) for value in values] if as_text else values
    metadata |= {name: str(options[name]) for name in BOUND_RULES if options.get(name) is not None}
    metadata |= {name: options[name] for name in PLAIN_RULES if options.get(name) is not None}
    return metadata


def contract_columns(document: Mapping[str, Any]) -> list[Column]:
    """Read a contract's columns.

    Args:
        document: The contract's content.

    Returns:
        Its columns, in order.

    Raises:
        UnreadableError: If a value is still unfilled, or a column lacks a part the check
            reads or holds it in another shape; the message names the column.
    """
    unfilled = placeholders(document)
    if unfilled:
        raise UnreadableError(f"fill in every value shaped like <...>: {', '.join(unfilled)}")
    try:
        entries = document["schema"][0]["properties"]
        names = [entry["name"] for entry in entries]
    except (KeyError, IndexError, TypeError) as exc:
        raise UnreadableError("schema[0].properties isn't a list of named columns") from exc
    if not names or not all(isinstance(name, str) for name in names):
        raise UnreadableError("schema[0].properties must hold columns whose names are text")
    if len(set(names)) != len(names):
        raise UnreadableError("schema[0].properties holds one column name twice")
    columns = []
    for name, entry in zip(names, entries, strict=True):
        flags = (entry.get("required"), entry.get("primaryKey", False))
        if not all(isinstance(flag, bool) for flag in flags):
            raise UnreadableError(f"column {name}: required and primaryKey must be true or false")
        type_text = str(entry.get("physicalType"))
        try:
            metadata = column_metadata(entry, column_type(type_text))
        except UnreadableError as exc:
            raise UnreadableError(f"column {name}: {exc}") from exc
        except (KeyError, TypeError, AttributeError) as exc:
            raise UnreadableError(
                f"column {name}: enum must be a list of `- value: ...` entries, and "
                "logicalTypeOptions a mapping"
            ) from exc
        columns.append(Column(name, type_text, flags[0], flags[1], metadata))
    return columns


def is_loaded(document: Mapping[str, Any]) -> bool:
    """Tell whether a contract's output is loaded into a database.

    Args:
        document: The contract's content.

    Returns:
        True when it names a `destination`.
    """
    entries = document.get("customProperties") or []
    return any(isinstance(e, dict) and e.get("property") == "destination" for e in entries)


def breaking_changes(path: str, old: Mapping[str, str], new: list[Column]) -> list[str]:
    """Name each change to a loaded output that the load can't apply.

    An older date folder keeps the columns it was written with, so its rows must fit the new
    ones, and the table's primary key can't hold a null. The check refuses a change that could
    break a row, whether or not such a row exists, since it doesn't read the lake.

    Args:
        path: The contract's file.
        old: The columns as recorded, name to `Column.layout`, removed ones included.
        new: The contract's columns now.

    Returns:
        One line per change: the file, the column, what changed and what to do instead.
    """
    lines = []
    for column in new:
        type_text, *flags = old.get(column.name, f"{column.layout.split()[0]} removed").split()
        if column.required and "removed" in flags:
            lines.append(
                f"{path}: new column {column.name} is required, but older dates don't have it. "
                "Add it with required: false."
            )
        elif column.required and "required" not in flags:
            lines.append(
                f"{path}: column {column.name} was optional and is now required, but an older "
                "date may hold a null in it. Keep required: false."
            )
        if not converts_exactly(column_type(type_text), column_type(column.type_text)):
            lines.append(
                f"{path}: column {column.name} changes from {type_text} to {column.type_text}, "
                "which an older value may not fit. Keep the type, or add an optional column "
                "with the new one."
            )
        if column.key and not column.required and ("required" in flags or "key" not in flags):
            remedy = "Keep required: true" if "key" in flags else "Leave it out of the key"
            lines.append(
                f"{path}: column {column.name} is optional and in the primary key, which can't "
                f"hold a null. {remedy}."
            )
    key = {column.name for column in new if column.key}
    lines += [
        f"{path}: column {name} leaves the primary key, but two older rows may differ only in "
        "it. Keep it in the key."
        for name, layout in old.items()
        if "key" in layout.split() and name not in key
    ]
    return lines


def struct_types(path: Path) -> dict[str, StructType]:
    """Load the StructTypes of `schema_definitions.py` by running the file on its own.

    It runs the source itself: an import could take Python's compiled copy instead, which misses
    an edit of the same length made within the second.

    Args:
        path: The module's file.

    Returns:
        Contract name to its StructType.

    Raises:
        UnreadableError: If the module is missing or doesn't run.
    """
    try:
        module = runpy.run_path(str(path))
    except Exception as exc:
        raise UnreadableError(f"it doesn't run: {exc}") from exc
    return {
        name.removesuffix("_schema"): value
        for name, value in module.items()
        if isinstance(value, StructType)
    }


def struct_type_differences(columns: list[Column], struct: StructType) -> list[str]:
    """Compare a contract's columns with its StructType, column by column.

    Args:
        columns: The contract's columns.
        struct: The StructType `schema_definitions.py` holds for it.

    Returns:
        What differs: a column on one side only, a type, `nullable`, a rule, or the order.
    """
    expected = {
        c.name: StructField(c.name, column_type(c.type_text), not c.required, c.metadata)
        for c in columns
    }
    actual = {f.name: f for f in struct.fields}
    differences = [f"{name} is missing in the StructType" for name in expected.keys() - actual]
    differences += [f"{name} is only in the StructType" for name in actual.keys() - expected]
    for name in expected.keys() & actual.keys():
        want, have = expected[name], actual[name]
        if want.dataType != have.dataType:
            types = f"{want.dataType.simpleString()}, not {have.dataType.simpleString()}"
            differences.append(f"{name} is {types}")
        if want.nullable != have.nullable:
            differences.append(f"{name} is {'optional' if want.nullable else 'required'}")
        if want.metadata != have.metadata:
            differences.append(f"{name} has the rules {want.metadata}, not {have.metadata}")
    if not differences and list(expected) != struct.fieldNames():
        differences.append("its columns are in another order, or the StructType repeats one")
    return sorted(differences)


def contracts_in_use(specs: list[dict[str, Any]], files: list[str]) -> set[str]:
    """Name the contracts that need a StructType: those a job or an extract uses.

    Args:
        specs: Every job spec's content.
        files: The project's files.

    Returns:
        The contracts the job specs read or write, and those with an extract's entry script.
    """
    used = {
        Path(path).stem
        for path in files
        if path.startswith(f"{PACKAGE}/extracts/") and GENERATED_FILES.fullmatch(path)
    }
    for spec in specs:
        job = spec.get("job")
        if isinstance(job, dict):
            ends = [*(job.get("sources") or []), job.get("sink")]
            used |= {str(e["contract"]) for e in ends if isinstance(e, dict) and "contract" in e}
    return used


def terraform_parts(text: str) -> dict[str, str]:
    """Split out the parts of main.tf between its AMEND markers, which follow from the YAML.

    Args:
        text: The file's text.

    Returns:
        Each marker's name, such as `AMEND:JOBS`, to the text between its two lines.

    Raises:
        UnreadableError: If a marker is missing its other end, stands twice, or overlaps.
    """
    parts: dict[str, str] = {}
    name, body = "", list[str]()
    for line in text.splitlines():
        marker = MARKER.fullmatch(line)
        if marker is None:
            body.append(line)
        elif marker[1] == ">>>" and not name and marker[2] not in parts:
            name, body = marker[2], []
        elif marker[1] == "<<<" and marker[2] == name:
            parts[name], name = "\n".join(body), ""
        else:
            raise UnreadableError(f"the {marker[2]} markers aren't one pair")
    if name:
        raise UnreadableError(f"the {name} markers aren't one pair")
    return parts


def git_output(root: Path, *arguments: str) -> str | None:
    """Run a Git command that only reads.

    Args:
        root: The project's folder.
        arguments: The command, without `git`.

    Returns:
        What it prints, or None when it fails.
    """
    result = subprocess.run(["git", *arguments], cwd=root, capture_output=True, text=True)
    return result.stdout if result.returncode == 0 else None


def main_commit(root: Path) -> str | None:
    """Find the commit of main this one is compared with, without the network.

    On a person's machine that is main where this branch last met it, not main's newest
    commit: a branch that is only behind main would be refused for main's own changes. In CI
    it is the commit the pull request merges into, the first parent of the merge commit
    GitHub checks out.

    Args:
        root: The project's folder.

    Returns:
        The commit; None when this repository doesn't know main.

    Raises:
        UnreadableError: In CI, if the checkout lacks that commit.
    """
    in_ci = os.environ.get("GITHUB_ACTIONS") == "true"
    find = ["rev-parse", "--verify", "HEAD^1"] if in_ci else ["merge-base", "HEAD", "origin/main"]
    commit = git_output(root, *find)
    if commit is None:
        if in_ci:
            raise UnreadableError(
                "main's record is missing: quality's checkout needs fetch-depth: 2"
            )
        return None
    return commit.strip()


def main_columns(root: Path, commit: str) -> dict[str, dict[str, str]]:
    """Read every output's columns on main: as main recorded them, else from its contract.

    A contract main has without a `destination` has no recorded columns, but its older dates are
    in the lake all the same, and the first load of the output reads them.

    Args:
        root: The project's folder.
        commit: The commit of main, from `main_commit`.

    Returns:
        Contract to column to `Column.layout`, for each contract main has; no column for one
        that can't be read there, which main's own check refuses.

    Raises:
        UnreadableError: If main's record isn't one.
    """
    text = git_output(root, "show", f"{commit}:{RECORD}")
    recorded = parse_record(text).loaded_columns if text is not None else {}
    listed = git_output(root, "ls-tree", "--name-only", commit, f"{PACKAGE}/contracts/") or ""
    columns: dict[str, dict[str, str]] = {}
    for path in listed.splitlines():
        if not path.endswith(CONTRACT_SUFFIX):
            continue
        name = Path(path).name.removesuffix(CONTRACT_SUFFIX)
        columns[name] = recorded.get(name, {})
        if name not in recorded:
            contract = git_output(root, "show", f"{commit}:{path}")
            try:
                found = contract_columns(yaml.safe_load(contract or ""))
            except (yaml.YAMLError, UnreadableError, TypeError, AttributeError):
                continue
            columns[name] = {c.name: c.layout for c in found}
    return columns


def merging(root: Path) -> bool:
    """Tell whether the commit being made is a merge's, which Git's pre-commit hook runs in."""
    return git_output(root, "rev-parse", "-q", "--verify", "MERGE_HEAD") is not None


def read_record(path: Path) -> Snapshot | None:
    """Read what the last recording wrote.

    Args:
        path: The record's file.

    Returns:
        The files as they were recorded, or None when nothing was recorded yet.

    Raises:
        UnreadableError: If the file isn't a record, or not one recording's: a merge can put two
            branches' records together without a conflict in any line.
    """
    if not path.is_file():
        return None
    text = path.read_text(encoding="utf-8")
    snapshot = parse_record(text)
    if json.loads(text).get("checksum") != checksum(snapshot):
        raise UnreadableError(
            "it isn't what one recording wrote, as after a merge that took parts of two "
            f"branches' records. Take main's whole file ({MAINS_RECORD}), then run "
            f"{RECORD_COMMAND}, after the merge is committed"
        )
    return snapshot


def checksum(snapshot: Snapshot) -> str:
    """Give the fingerprint of a recording as a whole, which its record holds beside it.

    Args:
        snapshot: The files and columns recorded.

    Returns:
        Their fingerprint.
    """
    return fingerprint(json.dumps(vars(snapshot), sort_keys=True).encode())


def parse_record(text: str) -> Snapshot:
    """Turn a record's text into the files and columns it holds.

    Args:
        text: The text of `revisions/yaml-check.json`.

    Returns:
        The files as they were recorded.

    Raises:
        UnreadableError: If it isn't a record, as after a merge conflict left in it.
    """
    try:
        parts = dict(json.loads(text))
        parts.pop("checksum", None)
        return Snapshot(**parts)
    except (ValueError, TypeError) as exc:
        raise UnreadableError(
            f"it isn't a record; after a merge conflict, take main's whole file ({MAINS_RECORD}), "
            f"then run {RECORD_COMMAND}, after the merge is committed"
        ) from exc


def write_record(path: Path, snapshot: Snapshot) -> None:
    """Write the record, one line per file, with the checksum over all of them.

    Two branches that both recorded something changed the checksum's line, so Git reports a
    conflict when they are merged, whatever else they changed.

    Args:
        path: The record's file.
        snapshot: The files as they are.
    """
    path.parent.mkdir(exist_ok=True)
    content = {"checksum": checksum(snapshot), **vars(snapshot)}
    path.write_text(json.dumps(content, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def unrecorded_changes(now: Mapping[str, str], recorded: Mapping[str, str], gone: str) -> list[str]:
    """Name every file that differs from its last recording.

    Args:
        now: The files as they are, path to fingerprint.
        recorded: The files as they were recorded.
        gone: What to say of a file that is recorded but no longer there.

    Returns:
        One line per file, saying whether it is changed, new or gone.
    """
    lines = []
    for path in sorted(now.keys() | recorded.keys()):
        if path not in recorded:
            lines.append(f"{path} (new)")
        elif path not in now:
            lines.append(f"{path} ({gone})")
        elif now[path] != recorded[path]:
            lines.append(f"{path} (changed)")
    return lines


def outdated_columns(now: Snapshot, recorded: Snapshot) -> list[str]:
    """Name every loaded output whose recorded columns are wrong though its contract is recorded.

    A revert of a merged change takes the recording back with the contract, so their fingerprints
    agree, but the dates loaded in between still hold a column the recording has forgotten.

    Args:
        now: The files as they are, with the columns `examine` worked out from main's too.
        recorded: The last recording.

    Returns:
        One line per output; a contract that changed is left to `unrecorded_changes`.
    """
    lines = []
    for name, columns in sorted(now.loaded_columns.items()):
        path = f"{PACKAGE}/contracts/{name}{CONTRACT_SUFFIX}"
        same_contract = now.files.get(path) == recorded.files.get(path)
        if same_contract and columns != recorded.loaded_columns.get(name):
            lines.append(
                f"{RECORD} (its columns of {name}: out of date, as after a revert; run git fetch "
                "before recording)"
            )
    return lines


def examine(root: Path, files: list[str], recorded: Snapshot | None) -> tuple[Snapshot, Findings]:
    """Read every file the check covers, and find what is wrong with them.

    Args:
        root: The project's folder.
        files: The project's files, from `list_files`.
        recorded: The last recording, or None.

    Returns:
        The files as they are, and the findings; what was recorded is compared by the caller.
    """
    now, findings = Snapshot(), Findings()
    contracts: dict[str, list[Column]] = {}
    specs: list[dict[str, Any]] = []
    unread: set[str] = set()
    on_main: dict[str, dict[str, str]] = {}
    try:
        commit = main_commit(root)
        on_main = main_columns(root, commit) if commit is not None else {}
    except UnreadableError as exc:
        findings.unreadable.append(f"{RECORD}: {exc}.")
    for path in filter(YAML_FILES.fullmatch, files):
        try:
            document = read_yaml(root / path)
            now.files[path] = yaml_fingerprint(document)
            if path.startswith(f"{PACKAGE}/jobs/"):
                specs.append(document)
            if not path.endswith(CONTRACT_SUFFIX):
                continue
            name = Path(path).name.removesuffix(CONTRACT_SUFFIX)
            contracts[name] = contract_columns(document)
        except UnreadableError as exc:
            findings.unreadable.append(f"{path}: {exc}.")
            unread.add(path)
            continue
        if is_loaded(document):
            now.loaded_columns[name] = {c.name: c.layout for c in contracts[name]}
            breaking: list[str] = []
            # An output main doesn't have yet has no older dates: its first draft binds nothing.
            older = [on_main[name]] if name in on_main else []
            if older and recorded and name in recorded.loaded_columns:
                older.append(recorded.loaded_columns[name])
            for old in older:
                if not old:
                    continue
                breaking += [
                    line
                    for line in breaking_changes(path, old, contracts[name])
                    if line not in breaking
                ]
                for column in old.keys() - now.loaded_columns[name].keys():
                    now.loaded_columns[name][column] = f"{old[column].split()[0]} removed"
            if breaking:
                # The contract has to change, so its StructType isn't held to it as it is.
                findings.breaking += breaking
                del contracts[name]

    for path in filter(GENERATED_FILES.fullmatch, files):
        now.files[path] = fingerprint((root / path).read_bytes())
    try:
        parts = terraform_parts((root / TERRAFORM_MAIN).read_text(encoding="utf-8"))
        now.files |= {
            f"{TERRAFORM_MAIN} {name}": fingerprint(part.encode()) for name, part in parts.items()
        }
    except (OSError, UnreadableError) as exc:
        findings.unreadable.append(f"{TERRAFORM_MAIN}: {exc}.")
        unread.add(TERRAFORM_MAIN)
    # Named once, as unreadable: not also as changed, new or gone.
    before = recorded.files if recorded else {}
    now.files = {path: value for path, value in now.files.items() if path not in unread} | {
        path: value for path, value in before.items() if path.split(" ")[0] in unread
    }

    try:
        structs = struct_types(root / SCHEMA_MODULE)
    except UnreadableError as exc:
        findings.unreadable.append(f"{SCHEMA_MODULE}: {exc}.")
        return now, findings
    in_use = contracts_in_use(specs, files)
    for name, columns in contracts.items():
        if name in structs:
            differences = struct_type_differences(columns, structs[name])
        else:
            differences = ["it has no StructType"] if name in in_use else []
        if differences:
            findings.struct_types.append(f"{name}: by its contract, {'; '.join(differences)}.")
    contract_files = {Path(p).name for p in files if p.endswith(CONTRACT_SUFFIX)}
    findings.struct_types += [
        f"{name}: a StructType without a contract."
        for name in sorted(structs)
        if f"{name}{CONTRACT_SUFFIX}" not in contract_files
    ]
    return now, findings


def report(findings: Findings) -> str:
    """Write the findings for the person committing, each kind with what to do about it.

    Args:
        findings: What the check refuses.

    Returns:
        The text; empty when there is nothing to refuse.
    """
    kinds = [
        (findings.unreadable, "Can't be read. Fix the file:"),
        (
            findings.breaking,
            "A loaded output can't take this change, not even to undo or revert an earlier one. "
            "Change the contract:",
        ),
        (
            findings.struct_types,
            f"The contract and its StructType differ. Change {SCHEMA_MODULE} to match:",
        ),
        (
            findings.unrecorded,
            "Changed since the last recording. Bring the YAML, the functions, the test data "
            f"and Terraform in line with each other, run {RECORD_COMMAND}, then git add "
            f"{RECORD} and every file you changed. If they are recorded already, one of them "
            "still has edits that aren't added:",
        ),
    ]
    return "\n\n".join(
        "\n".join([heading, *(f"  - {line}" for line in lines)])
        for lines, heading in kinds
        if lines
    )


def check(root: Path) -> int:
    """Check the files of the commit, or of the checkout in CI, against the last recording.

    Args:
        root: The project's folder.

    Returns:
        The exit code: 0 when there is nothing to refuse, else 1.
    """
    files = list_files(root, new_files=False)
    recorded, problem = None, ""
    try:
        recorded = read_record(root / RECORD) if RECORD in files else None
    except UnreadableError as exc:
        problem = f"{RECORD}: {exc}."
    now, findings = examine(root, files, recorded)
    in_merge = merging(root)
    if problem:
        findings.unreadable.append(problem)
    elif in_merge or (recorded is None and not any(map(GENERATED_FILES.fullmatch, files))):
        pass
    elif recorded is None:
        findings.unrecorded.append(f"{RECORD} (not in the commit: run {RECORD_COMMAND})")
    else:
        gone = "recorded, but not in the commit: deleted, or not added to Git"
        findings.unrecorded += unrecorded_changes(now.files, recorded.files, gone)
        findings.unrecorded += outdated_columns(now, recorded)
    text = report(findings)
    print(f"YAML check: refused.\n\n{text}" if text else "YAML check: passed.")
    if in_merge and not text:
        print(
            f"This commit is a merge, so the files weren't compared with {RECORD}. After it, run "
            f"{RECORD_COMMAND} and commit the record: until then, the pull request's quality "
            "check refuses it."
        )
    return 1 if text else 0


def record(root: Path) -> int:
    """Record the files as they are, unless one can't be read or breaks a rule of its own.

    It can't tell whether a function, a test row or a Terraform value matches the YAML, so it
    lists what it records: each file is the person's word that it does.

    Args:
        root: The project's folder.

    Returns:
        The exit code: 0 when recorded, else 1, with the record left as it was.
    """
    try:
        recorded = read_record(root / RECORD)
    except UnreadableError as exc:
        print(f"Not recorded.\n\n{report(Findings(unreadable=[f'{RECORD}: {exc}.']))}")
        return 1
    now, findings = examine(root, list_files(root, new_files=True), recorded)
    text = report(findings)
    if text:
        print(f"Not recorded.\n\n{text}")
        return 1
    old = recorded or Snapshot()
    changes = unrecorded_changes(now.files, old.files, "deleted") + outdated_columns(now, old)
    write_record(root / RECORD, now)
    if recorded is None:
        print(f"Recorded {len(changes)} files for the first time.")
    elif changes:
        print("Recorded, as in line with each other:")
        print("\n".join(f"  - {line}" for line in changes))
    else:
        print("Nothing changed since the last recording.")
    print(f"Commit {RECORD} together with the files you changed.")
    return 0


def main(arguments: list[str]) -> int:
    """Run the check, or the recording with `--record`.

    Args:
        arguments: The command line's arguments.

    Returns:
        The exit code.
    """
    if arguments not in ([], ["--record"]):
        print("Usage: python -m scripts.yaml_check [--record]")
        return 2
    return record(ROOT) if arguments else check(ROOT)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
