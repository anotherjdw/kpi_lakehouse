"""The dev run: every job once in the dev environment, on its own reviewed rows, then its load.

CI's dev-run job runs it as its last step, after applying the Terraform to dev and uploading
the code (environments spec §3.3):

    python -m scripts.dev_run --scripts-bucket <bucket> --glue-jobs '<glue_job_names>' \
        --load-jobs '<load_jobs>' --report <file>

where the bucket, the job names and the loads come from `terraform output` in dev. For every
job it writes the input rows of tests/fixtures/<job>/sources.py to a temporary folder, uploads
them to s3://<bucket>/seed/<job>/, starts the job's Glue run as a backfill over the rows' own
dates, then waits for every run to end. As soon as a job whose output is loaded into a database
has succeeded, it starts that output's load, which reads what the run just wrote and rebuilds
the table in dev's schema. It writes the results table to the log, the job summary and the
--report file, which the job posts on the pull request, and exits 1 when any job or load
failed. With --dry-run it writes the seed, lists its files and prints each job's and each
load's run arguments, without calling AWS.

Which loads there are, it reads from the job specs, their output contracts and
destination_servers.yaml. When Terraform's differ, it stops before anything starts.
"""

import argparse
import importlib
import json
import os
import subprocess
import sys
import tempfile
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any, NamedTuple

import boto3
import yaml
from botocore.exceptions import ClientError
from pyspark.sql import SparkSession
from tests.helpers import SourceFixture, processing_dates, write_sources

ROOT = Path(__file__).resolve().parent.parent
FIXTURES_DIR = ROOT / "tests" / "fixtures"
PACKAGE_DIR = ROOT / "src" / "kpi_lakehouse"
POLL_SECONDS = 30
# Glue's run states before a run ends; every other state is final.
RUNNING_STATES = {"STARTING", "RUNNING", "STOPPING", "WAITING"}
# dev's own Glue log groups (--custom-logGroup-prefix, modules/finops in the main stack).
LOG_GROUPS = "/aws-glue/kpi_lakehouse-dev/output and /aws-glue/kpi_lakehouse-dev/error"
# What Terraform puts before a load's name in its Glue job's name (modules/load); the dry run
# shows it, a real run takes the names from Terraform.
GLUE_PREFIX = "kpi_lakehouse-dev"


class RunResult(NamedTuple):
    """How one job's or load's dev run ended.

    Attributes:
        job: The job's name, or load-<contract>.
        run_id: Glue's run ID; empty when the run could not be started.
        state: Glue's final run state; START_FAILED; or NOT_STARTED, for a load whose job
            didn't succeed.
        seconds: The run's execution time in seconds; None when it never started.
        error: Glue's or AWS's error message, or why a load wasn't started; empty when the run
            succeeded.
    """

    job: str
    run_id: str
    state: str
    seconds: int | None
    error: str


class Load(NamedTuple):
    """One output loaded into a database table.

    Attributes:
        job: The ETL job whose output it is.
        contract: The output's contract, which names the load.
        dataset: The contract's physicalName, which names the load's watermark file.
        server: The contract's destination, a server of destination_servers.yaml.
    """

    job: str
    contract: str
    dataset: str
    server: str

    @property
    def name(self) -> str:
        """The load's name in the report and the run record."""
        return f"load-{self.contract}"


def seeded_jobs() -> list[str]:
    """List every job with a sources.py: the jobs the dev run seeds and starts.

    Returns:
        The job names, sorted.
    """
    return sorted(path.parent.name for path in FIXTURES_DIR.glob("*/sources.py"))


def job_sources(job: str) -> Mapping[str, SourceFixture]:
    """Read a job's SOURCES map, the one its integration and end-to-end tests use."""
    module = importlib.import_module(f"tests.fixtures.{job}.sources")
    sources: Mapping[str, SourceFixture] = module.SOURCES
    return sources


def read_loads(package_dir: Path) -> tuple[list[Load], list[Load]]:
    """Find every output with a destination, from the files a person edits.

    A job whose code isn't there yet, its spec only filled in, has no load, as Terraform has none.

    Args:
        package_dir: The folder of the job specs, the contracts and destination_servers.yaml.

    Returns:
        The loads dev has, then those it hasn't, since their server has no dev entry; each by
        job name.

    Raises:
        SystemExit: If a job spec, its output contract or destination_servers.yaml can't be
            read, or a contract names a destination that destination_servers.yaml doesn't have.
    """

    def read(path: Path) -> Any:
        return yaml.safe_load(path.read_text(encoding="utf-8"))

    in_dev: list[Load] = []
    elsewhere: list[Load] = []
    path = package_dir / "destination_servers.yaml"
    try:
        environments = {
            name: server["environments"] or {} for name, server in read(path)["servers"].items()
        }
        for path in sorted(package_dir.glob("jobs/*/*.yaml")):
            if not path.with_suffix(".py").is_file():
                continue
            job = read(path)["job"]
            contract = job["sink"]["contract"]
            document = read(package_dir / "contracts" / f"{contract}_data_contract.yaml")
            properties = document.get("customProperties") or []
            server = next((p["value"] for p in properties if p["property"] == "destination"), None)
            if server is None:
                continue
            load = Load(job["name"], contract, document["schema"][0]["physicalName"], server)
            if server not in environments:
                raise SystemExit(
                    f"The contract {contract} names the destination {server}, which "
                    "destination_servers.yaml doesn't have."
                )
            (in_dev if "dev" in environments[server] else elsewhere).append(load)
    except (OSError, yaml.YAMLError, AttributeError, KeyError, TypeError, IndexError) as error:
        raise SystemExit(
            f"The loads can't be read: {path}, or the output contract it names, isn't filled in "
            f"({type(error).__name__}: {error})."
        ) from error
    return in_dev, elsewhere


def load_arguments(load: Load, seed_uri: str) -> dict[str, str]:
    """Build a load's run arguments, which replace its defaults for this one run.

    It reads the folder its job's run wrote, and keeps its watermark beside it. The next dev
    run replaces the seed folder, watermark included, so every dev run rebuilds the table and
    never reads or marks dev's own data bucket.

    Args:
        load: The load.
        seed_uri: Its job's seed folder, e.g. s3://<bucket>/seed/kpi_daily_sales.

    Returns:
        The arguments, by name with their leading --.
    """
    return {
        "--INPUT_PATH": f"{seed_uri}/output/",
        "--STATE_PATH": f"{seed_uri}/_load_state/{load.dataset}.json",
    }


def run_arguments(sources: Mapping[str, SourceFixture], seed_uri: str) -> dict[str, str]:
    """Build a job's run arguments, which replace its defaults for this one run.

    Each source is read from its seed folder, a partitioned one from the first to the last
    date its rows fall on, and the output goes to the seed's own output folder, never to the
    dev data buckets.

    Args:
        sources: The job's SOURCES map.
        seed_uri: The job's seed folder, e.g. s3://<bucket>/seed/orders.

    Returns:
        The arguments, by name with their leading --.
    """
    arguments = {"--PROCESSING_TYPE": "backfill", "--OUTPUT_PATH": f"{seed_uri}/output/"}
    for alias, source in sources.items():
        arguments[f"--{source.argument}"] = f"{seed_uri}/{alias}/"
    for alias, dates in processing_dates(sources).items():
        prefix = sources[alias].argument.removesuffix("_INPUT_PATH")
        arguments[f"--{prefix}_START_DATE"] = dates[0]
        arguments[f"--{prefix}_END_DATE"] = dates[-1]
    return arguments


def local_spark() -> SparkSession:
    """Start the local Spark session that writes the seed, in UTC as Glue runs.

    The process's own time zone is set to UTC first: a fixture timestamp has no zone, and
    write_sources reads it in the process's zone, so the seed holds the time Glue reads.
    """
    os.environ["TZ"] = "UTC"
    time.tzset()
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    return (
        SparkSession.builder.master("local[*]")
        .appName("kpi_lakehouse-dev-run")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def write_seed(jobs: list[str], root: Path) -> None:
    """Write every job's input rows under root/<job>/<alias>/, as the job's tests write them."""
    spark = local_spark()
    for job in jobs:
        write_sources(spark, job_sources(job), root / job)
    spark.stop()


def stop_leftover_runs(glue: Any, glue_jobs: Mapping[str, str]) -> None:
    """Stop the job and load runs an earlier dev run left going, and wait until they have ended.

    A dev run cancelled in GitHub Actions, or past its time limit there, leaves its Glue runs
    going. They would still be reading seed/<job>/ and writing seed/<job>/output/ while this
    run replaces both, so they are stopped before anything is uploaded. A leftover load would
    also keep this run's from starting, since a load runs one at a time, and could save a
    watermark beside the new seed. In dev nothing else starts a job or a load: schedules are
    off, and a conditional trigger only fires after a run that a trigger started.
    """

    def going(job: str) -> list[str]:
        pages = glue.get_paginator("get_job_runs").paginate(JobName=glue_jobs[job])
        runs = [run for page in pages for run in page["JobRuns"]]
        return [run["Id"] for run in runs if run["JobRunState"] in RUNNING_STATES]

    stopping = {job: ids for job in glue_jobs if (ids := going(job))}
    for job, ids in stopping.items():
        print(f"Stopping {len(ids)} run(s) of {job} left by an earlier dev run.")
        glue.batch_stop_job_run(JobName=glue_jobs[job], JobRunIds=ids)
    while stopping:
        time.sleep(POLL_SECONDS)
        stopping = {job: ids for job in stopping if (ids := going(job))}


def upload_seed(jobs: list[str], root: Path, bucket: str) -> None:
    """Replace each job's seed folder in S3 with what was written locally.

    `--delete` removes every other object under seed/<job>/, the previous run's output
    included, so a run never reads rows from an earlier pull request.
    """
    for job in jobs:
        subprocess.run(
            [
                "aws",
                "s3",
                "sync",
                "--delete",
                "--only-show-errors",
                str(root / job),
                f"s3://{bucket}/seed/{job}/",
            ],
            check=True,
        )


def start_run(glue: Any, name: str, glue_job: str, arguments: dict[str, str]) -> str | RunResult:
    """Start one Glue run; one Glue refuses counts as failed, and the rest still run.

    Returns:
        The run's ID, or its result when it could not be started.
    """
    try:
        run_id: str = glue.start_job_run(JobName=glue_job, Arguments=arguments)["JobRunId"]
    except ClientError as error:
        return RunResult(name, "", "START_FAILED", None, str(error))
    return run_id


def run_all(
    glue: Any, jobs: list[str], loads: list[Load], glue_jobs: Mapping[str, str], bucket: str
) -> list[RunResult]:
    """Start every job, start each load once its job has succeeded, and wait for every run.

    Glue is asked every POLL_SECONDS for each run still going. A load whose job didn't succeed
    isn't started: there is no new output to load.

    Args:
        glue: The Glue client.
        jobs: The ETL jobs.
        loads: The loads, each of one of the jobs.
        glue_jobs: The Glue job's name of every job and load.
        bucket: dev's scripts bucket, which holds the seed.

    Returns:
        Every job's result, in job order, then every load's.
    """
    results: dict[str, RunResult] = {}
    going: dict[str, str] = {}
    load_of = {load.job: load for load in loads}

    def start(name: str, arguments: dict[str, str]) -> None:
        started = start_run(glue, name, glue_jobs[name], arguments)
        if isinstance(started, RunResult):
            end(started)
        else:
            going[name] = started

    def end(result: RunResult) -> None:
        results[result.job] = result
        load = load_of.get(result.job)
        if load is None:
            return
        if result.state == "SUCCEEDED":
            start(load.name, load_arguments(load, f"s3://{bucket}/seed/{load.job}"))
        else:
            reason = f"{load.job} ended {result.state}"
            results[load.name] = RunResult(load.name, "", "NOT_STARTED", None, reason)

    for job in jobs:
        start(job, run_arguments(job_sources(job), f"s3://{bucket}/seed/{job}"))
    while going:
        time.sleep(POLL_SECONDS)
        for name, run_id in list(going.items()):
            run = glue.get_job_run(JobName=glue_jobs[name], RunId=run_id)["JobRun"]
            state = run["JobRunState"]
            if state not in RUNNING_STATES:
                del going[name]
                error = run.get("ErrorMessage", "")
                end(RunResult(name, run_id, state, run.get("ExecutionTime"), error))
    return [results[name] for name in [*jobs, *(load.name for load in loads)]]


def not_in_dev(elsewhere: list[Load]) -> str:
    """Name the loads dev hasn't, and why, for the report and the dry run."""
    loads = ", ".join(f"{load.name} ({load.server} has no dev entry)" for load in elsewhere)
    return f"Not loaded in dev: {loads}."


def report(results: list[RunResult], elsewhere: list[Load]) -> str:
    """Write the results as a Markdown table, then the loads dev hasn't, then where the logs are.

    Args:
        results: Every job's and load's result.
        elsewhere: The loads whose server has no dev entry, from `read_loads`.
    """
    lines = ["| Job | Run ID | State | Duration | Error |", "| --- | --- | --- | --- | --- |"]
    for result in results:
        duration = (
            "" if result.seconds is None else f"{result.seconds // 60}m {result.seconds % 60}s"
        )
        error = " ".join(result.error.split()).replace("|", "\\|")
        lines.append(f"| {result.job} | {result.run_id} | {result.state} | {duration} | {error} |")
    lines.append("")
    if elsewhere:
        lines += [not_in_dev(elsewhere), ""]
    lines.append(f"Each run's log stream is named after its run ID, in {LOG_GROUPS}.")
    return "\n".join(lines) + "\n"


def annotate(results: list[RunResult]) -> None:
    """Print one GitHub Actions error annotation per failed run, shown in the Checks tab."""
    for result in results:
        if result.state != "SUCCEEDED":
            message = f"{result.state}: {result.error}"
            for char, code in (("%", "%25"), ("\r", "%0D"), ("\n", "%0A")):
                message = message.replace(char, code)
            print(f"::error title={result.job}::{message}")


def check_jobs(jobs: list[str], glue_jobs: Mapping[str, str]) -> None:
    """Refuse a dev run that would leave out a job: the seeded jobs and Glue's must be the same.

    Raises:
        SystemExit: Naming every job with a sources.py and no Glue job, or the other way round.
    """
    no_glue_job = sorted(set(jobs) - set(glue_jobs))
    no_sources = sorted(set(glue_jobs) - set(jobs))
    problems = [f"no Glue job: {', '.join(no_glue_job)}"] if no_glue_job else []
    problems += (
        [f"no tests/fixtures/<job>/sources.py: {', '.join(no_sources)}"] if no_sources else []
    )
    if problems:
        raise SystemExit("The dev run covers every job, but " + "; ".join(problems) + ".")


def check_loads(
    loads: list[Load], elsewhere: list[Load], load_jobs: Mapping[str, Mapping[str, str]]
) -> None:
    """Refuse a dev run whose loads differ between the YAML files and Terraform.

    Terraform has a load in dev when main.tf's `loads` map holds it and its server has a dev
    entry in the `servers` map beside it, so either may be what differs.

    Args:
        loads: The loads dev has by the files, from `read_loads`.
        elsewhere: The loads it hasn't, by the files.
        load_jobs: Terraform's, its `load_jobs` output: ETL job to the load's Glue job name,
            contract and dataset.

    Raises:
        SystemExit: Naming each load, the side it is missing from and where to change it.
    """
    in_files = {load.name: load for load in loads}
    in_terraform = {f"load-{entry['contract']}": (job, entry) for job, entry in load_jobs.items()}
    no_dev_entry = {load.name: load.server for load in elsewhere}
    changes = []
    for name in sorted(in_files.keys() | in_terraform.keys()):
        if name not in in_terraform:
            server = in_files[name].server
            changes.append(
                f"add {name}, or the dev entry of its server {server} (only the YAML files have it)"
            )
        elif name in no_dev_entry:
            changes.append(
                f"remove the dev entry of the server {no_dev_entry[name]}, not {name} itself "
                "(only Terraform has that entry)"
            )
        elif name not in in_files:
            changes.append(f"remove {name} (only Terraform has it)")
        else:
            load, (job, entry) = in_files[name], in_terraform[name]
            if (load.job, load.dataset) != (job, entry["dataset"]):
                changes.append(
                    f"correct {name} (job {load.job} and dataset {load.dataset} in the YAML "
                    f"files, {job} and {entry['dataset']} in Terraform)"
                )
    if changes:
        raise SystemExit(
            "The YAML files and Terraform disagree about the loads, so nothing was started. "
            f"Between the AMEND:LOADS markers of infra/terraform/main.tf: {'; '.join(changes)}. "
            "If the YAML is the mistake, correct the contract's destination or "
            "destination_servers.yaml instead. Then run make record-yaml, commit and push."
        )


def main(argv: list[str] | None = None) -> int:
    """Run every job and load in dev and wait, or with --dry-run only show what it would do.

    Returns:
        0 when every run succeeded (or after a dry run), else 1.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scripts-bucket", help="dev's scripts bucket (terraform output)")
    parser.add_argument("--glue-jobs", help="JSON of terraform output -json glue_job_names")
    parser.add_argument("--load-jobs", help="JSON of terraform output -json load_jobs")
    parser.add_argument("--dry-run", action="store_true", help="write and list, call no AWS")
    parser.add_argument("--report", type=Path, help="also write the results table to this file")
    args = parser.parse_args(argv)
    if not args.dry_run and not (args.scripts_bucket and args.glue_jobs and args.load_jobs):
        parser.error("--scripts-bucket, --glue-jobs and --load-jobs are required without --dry-run")

    jobs = seeded_jobs()
    loads, elsewhere = read_loads(PACKAGE_DIR)
    glue_jobs: dict[str, str] = json.loads(args.glue_jobs) if args.glue_jobs else {}
    if not args.dry_run:
        load_jobs = json.loads(args.load_jobs)
        check_jobs(jobs, glue_jobs)
        check_loads(loads, elsewhere, load_jobs)
        glue_jobs |= {load.name: load_jobs[load.job]["glue_job_name"] for load in loads}

    root = Path(tempfile.mkdtemp(prefix="dev-run-seed-"))
    write_seed(jobs, root)

    if args.dry_run:
        bucket = args.scripts_bucket or "<scripts-bucket>"
        print(f"Seed written to {root}:")
        for path in sorted(p for p in root.rglob("*") if p.is_file()):
            print(f"  {path.relative_to(root)}")
        for job in jobs:
            arguments = run_arguments(job_sources(job), f"s3://{bucket}/seed/{job}")
            print(f"\n{job}:")
            for name, value in arguments.items():
                print(f"  {name} {value}")
        for load in loads:
            print(f"\n{load.name}, as {GLUE_PREFIX}-{load.name}, once {load.job} has succeeded:")
            for name, value in load_arguments(load, f"s3://{bucket}/seed/{load.job}").items():
                print(f"  {name} {value}")
        if elsewhere:
            print(f"\n{not_in_dev(elsewhere)}")
        print(f"\n{len(jobs)} jobs and {len(loads)} loads.")
        return 0

    glue = boto3.client("glue")
    stop_leftover_runs(glue, glue_jobs)
    upload_seed(jobs, root, args.scripts_bucket)
    results = run_all(glue, jobs, loads, glue_jobs, args.scripts_bucket)

    table = report(results, elsewhere)
    print(table)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as file:
            file.write(table)
    if args.report:
        args.report.write_text(table, encoding="utf-8")
    annotate(results)
    return 0 if all(result.state == "SUCCEEDED" for result in results) else 1


if __name__ == "__main__":
    sys.exit(main())
