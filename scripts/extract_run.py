"""Start a data source's extract in dev or prod and wait for its run (the manual extract workflow).

.github/workflows/extract.yml runs it twice: in its check job with --dry-run, before prod's
reviewer is asked, then in its extract job, with the chosen environment's scripts role:

    python -m scripts.extract_run --environment prod --data-source orders_raw \
        --start-date 2026-12-01 --end-date 2026-12-03

A data source is a source contract read by an extract, named as the contract is (orders_raw).
Without dates the run is an ordinary one, as the extract's schedule starts it; with both, it
re-imports the days from the first to the last. Before calling AWS it refuses a single date, a
date that isn't a day written YYYY-MM-DD, a first date after the last, and a data source that
can't have an extract: in prod, one with no entry script,
src/kpi_lakehouse/extracts/<data_source>.py; in dev, a name no contract can have, since dev may
hold an extract main doesn't have yet. Glue refuses a job the environment doesn't hold, and the
extract refuses the rest itself when its run starts: a re-import of a data source read as
snapshot or full, and a date after today.

It starts the Glue run of kpi_lakehouse-<environment>-extract-<data_source>, waits for it to end,
writes the result to the log and the job summary, and exits 1 unless the run succeeded. With
--dry-run it shows the Glue job and its run arguments, without calling AWS.
"""

import argparse
import os
import re
import sys
import time
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError

EXTRACTS_DIR = Path(__file__).resolve().parent.parent / "src" / "kpi_lakehouse" / "extracts"
# The prefix of every Glue name in an environment, <data_product>-<environment> (main.tf).
DATA_PRODUCT = "kpi_lakehouse"
POLL_SECONDS = 30
# Glue's run states before a run ends; every other state is final.
RUNNING_STATES = {"STARTING", "RUNNING", "STOPPING", "WAITING"}
DAY = re.compile(r"\d{4}-\d{2}-\d{2}")
# A contract's name: snake case.
CONTRACT_NAME = re.compile(r"[a-z][a-z0-9_]*")


def extract_data_sources() -> list[str]:
    """List the data sources with an extract: one entry script per source contract in extracts/.

    Returns:
        The contracts' names, sorted.
    """
    return sorted(path.stem for path in EXTRACTS_DIR.glob("*.py") if path.stem != "__init__")


def check_data_source(environment: str, data_source: str) -> None:
    """Refuse a data source that can't have an extract in the environment.

    prod holds main's code, so its extracts are the entry scripts here. dev holds the code the
    last pull request's dev-run uploaded, which may add an extract main doesn't have yet, so
    there only the name is checked, and Glue refuses a job dev doesn't hold.

    Args:
        environment: dev or prod.
        data_source: The source contract's name, as typed into the workflow's form.

    Raises:
        SystemExit: In prod, if src/kpi_lakehouse/extracts/<data_source>.py doesn't exist,
            naming the data sources that have one; in dev, if no contract can have the name.
    """
    if environment == "prod":
        data_sources = extract_data_sources()
        if data_source not in data_sources:
            raise SystemExit(
                f"{data_source!r} has no extract: there is no "
                f"src/kpi_lakehouse/extracts/{data_source}.py. "
                f"The data sources with an extract: {', '.join(data_sources)}."
            )
    elif not CONTRACT_NAME.fullmatch(data_source):
        raise SystemExit(
            f"{data_source!r} isn't a contract's name: lowercase letters, digits and _, starting "
            "with a letter."
        )


def parse_day(which: str, text: str) -> date:
    """Read one of the dates typed into the form, which must be a day written YYYY-MM-DD.

    Args:
        which: "first" or "last", for the message.
        text: The date as typed.

    Returns:
        The day.

    Raises:
        SystemExit: If the text isn't a day written YYYY-MM-DD.
    """
    try:
        if not DAY.fullmatch(text):
            raise ValueError
        return date.fromisoformat(text)
    except ValueError:
        raise SystemExit(f"The {which} date {text!r} isn't a day written YYYY-MM-DD.") from None


def run_arguments(start_date: str, end_date: str) -> dict[str, str]:
    """Build the run's arguments: none for an ordinary run, both dates for a re-import.

    Args:
        start_date: The first day to re-import, YYYY-MM-DD; empty for an ordinary run.
        end_date: The last day to re-import, YYYY-MM-DD; empty for an ordinary run.

    Returns:
        `--START_DATE` and `--END_DATE`, as runtime/extract.py's parse_arguments reads them, or
        nothing. They replace no other argument: the run keeps its job's defaults.

    Raises:
        SystemExit: If only one date is given, if a date isn't a day written YYYY-MM-DD, or if
            the first date is after the last.
    """
    if not start_date and not end_date:
        return {}
    if not (start_date and end_date):
        raise SystemExit("A re-import needs a first and a last date, and an ordinary run neither.")
    if parse_day("first", start_date) > parse_day("last", end_date):
        raise SystemExit(f"The first date, {start_date}, is after the last, {end_date}.")
    return {"--START_DATE": start_date, "--END_DATE": end_date}


def job_name(environment: str, data_source: str) -> str:
    """Name the data source's extract in Glue as modules/extract does: <prefix>-extract-<name>.

    Args:
        environment: dev or prod.
        data_source: The source contract's name.

    Returns:
        The Glue job's name, e.g. kpi_lakehouse-prod-extract-orders_raw.
    """
    return f"{DATA_PRODUCT}-{environment}-extract-{data_source}"


def describe(name: str, arguments: dict[str, str]) -> str:
    """Show the run to start: its Glue job, the kind of run, and each argument on a line.

    Args:
        name: The extract's Glue job.
        arguments: The run's arguments, from run_arguments.

    Returns:
        The lines, e.g. `<job>: a re-import of 3 days, ...` and `  --START_DATE 2026-12-01`.
    """
    if arguments:
        first = date.fromisoformat(arguments["--START_DATE"])
        last = date.fromisoformat(arguments["--END_DATE"])
        days = (last - first).days + 1
        kind = f"a re-import of {days} day{'' if days == 1 else 's'}, {first} to {last}"
    else:
        kind = "an ordinary run, as its schedule starts it"
    lines = [f"{name}: {kind}"] + [f"  {key} {value}" for key, value in arguments.items()]
    return "\n".join(lines) + "\n"


def summarize(markdown: str) -> None:
    """Add text to the job's summary on the run's page, when running in GitHub Actions.

    Args:
        markdown: The text, as Markdown.
    """
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as file:
            file.write(markdown)


def log_groups(environment: str) -> str:
    """Name the environment's Glue log groups (modules/finops in the main stack), for messages.

    Args:
        environment: dev or prod.

    Returns:
        The output group, which holds the run records, and the error group.
    """
    prefix = f"/aws-glue/{DATA_PRODUCT}-{environment}"
    return f"{prefix}/output, which holds its run record, and {prefix}/error"


def start_run(glue: Any, name: str, arguments: dict[str, str]) -> str:
    """Start the extract's Glue run.

    Args:
        glue: A Glue client, with the environment's scripts role.
        name: The extract's Glue job.
        arguments: The run's arguments, which replace only the job's defaults they name.

    Returns:
        The run's ID.

    Raises:
        SystemExit: If Glue refuses to start it, e.g. when the environment has no such job
            (EntityNotFoundException), or a run of it is still going (an extract runs one run
            at a time).
    """
    try:
        response = glue.start_job_run(JobName=name, Arguments=arguments)
    except ClientError as error:
        raise SystemExit(f"Glue didn't start {name}: {error}") from None
    run_id: str = response["JobRunId"]
    return run_id


def wait_for_run(glue: Any, name: str, run_id: str) -> dict[str, Any]:
    """Ask Glue every POLL_SECONDS for the run's state, printing each change, until it ends.

    Args:
        glue: A Glue client, with the environment's scripts role.
        name: The extract's Glue job.
        run_id: The run's ID.

    Returns:
        Glue's description of the ended run (GetJobRun's JobRun).
    """
    state = ""
    while True:
        time.sleep(POLL_SECONDS)
        run: dict[str, Any] = glue.get_job_run(JobName=name, RunId=run_id)["JobRun"]
        if run["JobRunState"] != state:
            state = run["JobRunState"]
            print(f"{datetime.now(UTC):%H:%M:%S} UTC: {state}", flush=True)
        if state not in RUNNING_STATES:
            return run


def report(name: str, run: dict[str, Any], environment: str) -> str:
    """Write the run's result as a Markdown table, then where the run's logs are.

    Args:
        name: The extract's Glue job.
        run: Glue's description of the ended run.
        environment: dev or prod.

    Returns:
        The Markdown.
    """
    seconds = run.get("ExecutionTime")
    duration = "" if seconds is None else f"{seconds // 60}m {seconds % 60}s"
    error = " ".join(run.get("ErrorMessage", "").split()).replace("|", "\\|")
    return (
        "| Job | Run ID | State | Duration | Error |\n| --- | --- | --- | --- | --- |\n"
        f"| {name} | {run['Id']} | {run['JobRunState']} | {duration} | {error} |\n\n"
        f"The run's log streams are named after its run ID, in {log_groups(environment)}.\n"
    )


def annotate(data_source: str, run: dict[str, Any]) -> None:
    """Print a GitHub Actions error annotation for a failed run, shown on the run's page.

    Args:
        data_source: The source contract's name, the annotation's title.
        run: Glue's description of the ended run.
    """
    message = f"{run['JobRunState']}: {run.get('ErrorMessage', '')}"
    for char, code in (("%", "%25"), ("\r", "%0D"), ("\n", "%0A")):
        message = message.replace(char, code)
    print(f"::error title={data_source}::{message}")


def main(argv: list[str] | None = None) -> int:
    """Check the inputs and start the run, then wait for it; with --dry-run only show the run.

    Returns:
        0 when the run succeeded (or after a dry run), else 1.

    Raises:
        SystemExit: If an input can't start a run (see check_data_source and run_arguments), if Glue
            refuses to start it, or if its state can't be read while waiting.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--environment", required=True, choices=["dev", "prod"])
    parser.add_argument(
        "--data-source", required=True, help="the source contract's name, e.g. orders_raw"
    )
    parser.add_argument("--start-date", default="", help="first day to re-import, YYYY-MM-DD")
    parser.add_argument("--end-date", default="", help="last day to re-import, YYYY-MM-DD")
    parser.add_argument("--dry-run", action="store_true", help="check and show, call no AWS")
    args = parser.parse_args(argv)

    check_data_source(args.environment, args.data_source)
    arguments = run_arguments(args.start_date, args.end_date)
    name = job_name(args.environment, args.data_source)
    text = describe(name, arguments)
    print(text, end="", flush=True)
    summarize(f"```text\n{text}```\n")
    if args.dry_run:
        return 0

    glue = boto3.client("glue")
    run_id = start_run(glue, name, arguments)
    print(f"Started run {run_id}; its state is read every {POLL_SECONDS} s.", flush=True)
    try:
        run = wait_for_run(glue, name, run_id)
    except (BotoCoreError, ClientError) as error:
        raise SystemExit(
            f"The state of run {run_id} couldn't be read: {error}. The run keeps going in Glue: "
            f"its state is on the job's page in the Glue console, and its log streams, named "
            f"after its run ID, are in {log_groups(args.environment)}."
        ) from None
    result = report(name, run, args.environment)
    print(result, end="")
    summarize(result)
    if run["JobRunState"] != "SUCCEEDED":
        annotate(args.data_source, run)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
