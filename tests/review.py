"""The review state of each job's test data: the value `make review` prints and the tests check.

A job's input rows and expected rows are reviewed together. The review is recorded in the
job spec as `review:`, the fingerprint of the two files as they were when you reviewed them;
any later change to either gives another fingerprint and reopens it.

Run `make review JOB=<job>` (or `python -m tests.review <job>`) to see a job's state.
"""

import ast
import hashlib
import os
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
PACKAGE = "kpi_lakehouse"
JOBS_DIR = ROOT / "src" / PACKAGE / "jobs"
FIXTURES_DIR = ROOT / "tests" / "fixtures"
# An expected list as `create-job` renders it, which `expected-outputs` drafts: nothing but
# whitespace between the brackets. One holding only a comment says its transformation
# returns no rows.
BLANK_LIST = re.compile(r"\[\s*\]")
# Set to 1 by `generate codegen`'s test runs only: the tests then skip the review check.
CODEGEN_TEST_RUN = "DEPIPE_CODEGEN_TEST_RUN"


def _spec_path(job: str) -> Path:
    """Locate a job's spec, the file whose `review:` value records the review."""
    return JOBS_DIR / job / f"{job}.yaml"


def _reviewed_paths(job: str) -> tuple[Path, Path]:
    """Locate the two files a job's review covers: its input rows and its expected rows."""
    return FIXTURES_DIR / job / "inputs.py", FIXTURES_DIR / job / "expected.py"


def jobs() -> list[str]:
    """List every job with a spec, so an unknown job name can be answered with the real ones.

    Returns:
        The job names, sorted.
    """
    return sorted(p.name for p in JOBS_DIR.iterdir() if _spec_path(p.name).is_file())


def fingerprint(job: str) -> str:
    """Compute the value that records a job's review, from the two files it covers.

    Each file is hashed after its length in bytes and a newline, so moving text from the end
    of one file to the start of the other changes the value.

    Args:
        job: The job's name.

    Returns:
        The first 12 hex characters of the SHA-256 of the input rows and the expected rows,
        in that order.
    """
    digest = hashlib.sha256()
    for path in _reviewed_paths(job):
        part = path.read_bytes()
        digest.update(f"{len(part)}\n".encode())
        digest.update(part)
    return digest.hexdigest()[:12]


def recorded(job: str) -> object:
    """Read the `review:` value from a job's spec: None until you set it.

    Args:
        job: The job's name.

    Returns:
        The value as YAML reads it.
    """
    spec = yaml.safe_load(_spec_path(job).read_text(encoding="utf-8"))
    return spec["job"].get("review")


def _empty_lists(path: Path, *, blank_only: bool = False) -> list[str]:
    """Name the module-level `<NAME>_ROWS` lists in a fixture module that hold no rows.

    With `blank_only`, a list holding only a comment isn't named: only one with nothing but
    whitespace between its brackets, as `expected-outputs` drafts it.
    """
    text = path.read_text(encoding="utf-8")
    empty = []
    for node in ast.parse(text).body:
        target = node.targets[0] if isinstance(node, ast.Assign) else getattr(node, "target", None)
        value = getattr(node, "value", None)
        if not (
            isinstance(target, ast.Name)
            and target.id.endswith("_ROWS")
            and isinstance(value, ast.List)
            and not value.elts
        ):
            continue
        if blank_only and not BLANK_LIST.fullmatch(ast.get_source_segment(text, value) or ""):
            continue
        empty.append(target.id)
    return empty


def _missing_files(job: str) -> list[Path]:
    """List the files a job's review covers that don't exist, as before `create-job` runs."""
    return [path for path in _reviewed_paths(job) if not path.is_file()]


def _matches(job: str) -> bool:
    """Say whether the spec's `review:` value is the fingerprint of the files as they are now."""
    return not _missing_files(job) and recorded(job) == fingerprint(job)


def is_reviewed(job: str) -> bool:
    """Say whether a job's test data is reviewed and unchanged since, which its tests require.

    Args:
        job: The job's name.

    Returns:
        True when the spec's `review:` value is the fingerprint of the files as they are now,
        or when `generate codegen`'s test run set the variable CODEGEN_TEST_RUN names to 1;
        otherwise False, as while either of the files doesn't exist.
    """
    return os.environ.get(CODEGEN_TEST_RUN) == "1" or _matches(job)


def state(job: str) -> str:
    """Describe a job's review state and the next step, as `make review` and the tests print it.

    Args:
        job: The job's name.

    Returns:
        One of four states: unknown job, not reviewed, reviewed and unchanged, or changed
        since the review.
    """
    if job not in jobs():
        return f"Unknown job {job!r}. The jobs are: {', '.join(jobs())}."
    if missing := _missing_files(job):
        listed = "".join(f"\n  {p.relative_to(ROOT)}" for p in missing)
        return (
            f"{job} is not reviewed. These files don't exist yet:{listed}\n"
            f"Next: render the job: engineering-automation generate create-job . {job}"
        )
    inputs, expected = _reviewed_paths(job)
    spec = _spec_path(job).relative_to(ROOT)
    files = "".join(f"\n  {p.relative_to(ROOT)}" for p in (inputs, expected))
    value = fingerprint(job)
    line = f'review: "{value}"'
    old = recorded(job)
    if old is None:
        if empty := _empty_lists(inputs):
            return (
                f"{job} is not reviewed. Next: write its input rows ({', '.join(empty)}): "
                f"engineering-automation generate input-rows . {job}"
            )
        if empty := _empty_lists(expected, blank_only=True):
            return (
                f"{job} is not reviewed. Next: draft its expected rows ({', '.join(empty)}): "
                f"engineering-automation generate expected-outputs . {job}"
            )
        return (
            f"{job} is not reviewed. Review these together:{files}\n"
            f"then set this line in {spec}:\n  {line}"
        )
    if old == value:
        return f"{job} is reviewed, and its test data hasn't changed since ({line})."
    old_line = f'review: "{old}"' if isinstance(old, str) else f"review: {old}"
    return (
        f"The test data of {job} has changed since its review. Review these again:{files}\n"
        f"then, in {spec}, replace\n  {old_line}\nwith\n  {line}"
    )


def main(argv: list[str]) -> int:
    """Print one job's review state for `make review JOB=<job>`, or list the jobs without one.

    Args:
        argv: The command-line arguments after the program name: a job name, or none.

    Returns:
        0 when the job is reviewed and unchanged, or when no job is named; 1 otherwise.
    """
    if not argv:
        print(f"Name a job: make review JOB=<job>. The jobs are: {', '.join(jobs())}.")
        return 0
    job = argv[0]
    print(state(job))
    return 0 if job in jobs() and _matches(job) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
