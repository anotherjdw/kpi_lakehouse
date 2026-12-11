"""The dev run: every job once in the dev environment, each on its own reviewed input rows.

CI's dev-run job runs it as its last step, after applying the Terraform to dev and uploading
the code (environments spec §3.3):

    python -m scripts.dev_run --scripts-bucket <bucket> --glue-jobs '<glue_job_names>' \
        --report <file>

where the bucket and job names come from `terraform output` in dev. For every job it writes
the input rows of tests/fixtures/<job>/sources.py to a temporary folder, uploads them to
s3://<bucket>/seed/<job>/, starts the job's Glue run as a backfill over the rows' own dates,
then waits for every run to end. It writes the results table to the log, the job summary and
the --report file, which the job posts on the pull request, and exits 1 when any job failed.
With --dry-run it writes the seed, lists its files and prints each job's run arguments,
without calling AWS.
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
from botocore.exceptions import ClientError
from pyspark.sql import SparkSession
from tests.helpers import SourceFixture, processing_dates, write_sources

FIXTURES_DIR = Path(__file__).resolve().parent.parent / "tests" / "fixtures"
POLL_SECONDS = 30
# Glue's run states before a run ends; every other state is final.
RUNNING_STATES = {"STARTING", "RUNNING", "STOPPING", "WAITING"}
# dev's own Glue log groups (--custom-logGroup-prefix, modules/finops in the main stack).
LOG_GROUPS = "/aws-glue/kpi_lakehouse-dev/output and /aws-glue/kpi_lakehouse-dev/error"


class RunResult(NamedTuple):
    """How one job's dev run ended.

    Attributes:
        job: The job's name.
        run_id: Glue's run ID; empty when the run could not be started.
        state: Glue's final run state, or START_FAILED.
        seconds: The run's execution time in seconds; None when it never started.
        error: Glue's or AWS's error message; empty when the run succeeded.
    """

    job: str
    run_id: str
    state: str
    seconds: int | None
    error: str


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


def stop_leftover_runs(glue: Any, jobs: list[str], glue_jobs: Mapping[str, str]) -> None:
    """Stop the runs an earlier dev run left going, and wait until they have ended.

    A dev run cancelled in GitHub Actions, or past its time limit there, leaves its Glue runs
    going. They would still be reading seed/<job>/ and writing seed/<job>/output/ while this
    run replaces both, so they are stopped before anything is uploaded. In dev nothing else
    starts a job: schedules are off, and a conditional trigger only fires after a run that a
    trigger started.
    """

    def going(job: str) -> list[str]:
        pages = glue.get_paginator("get_job_runs").paginate(JobName=glue_jobs[job])
        runs = [run for page in pages for run in page["JobRuns"]]
        return [run["Id"] for run in runs if run["JobRunState"] in RUNNING_STATES]

    stopping = {job: ids for job in jobs if (ids := going(job))}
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


def start_runs(
    glue: Any, jobs: list[str], glue_jobs: Mapping[str, str], bucket: str
) -> dict[str, str | RunResult]:
    """Start every job's Glue run; a job Glue refuses counts as failed, and the rest still run.

    Returns:
        Per job, its run ID, or its result when the run could not be started.
    """
    started: dict[str, str | RunResult] = {}
    for job in jobs:
        arguments = run_arguments(job_sources(job), f"s3://{bucket}/seed/{job}")
        try:
            response = glue.start_job_run(JobName=glue_jobs[job], Arguments=arguments)
            started[job] = response["JobRunId"]
        except ClientError as error:
            started[job] = RunResult(job, "", "START_FAILED", None, str(error))
    return started


def wait_for_runs(
    glue: Any, glue_jobs: Mapping[str, str], started: dict[str, str | RunResult]
) -> list[RunResult]:
    """Ask Glue every POLL_SECONDS for each run still going, until every run has ended.

    Returns:
        Every job's result, in job order.
    """
    results = {job: run for job, run in started.items() if isinstance(run, RunResult)}
    while len(results) < len(started):
        time.sleep(POLL_SECONDS)
        for job, run_id in started.items():
            if job in results or isinstance(run_id, RunResult):
                continue
            run = glue.get_job_run(JobName=glue_jobs[job], RunId=run_id)["JobRun"]
            if run["JobRunState"] not in RUNNING_STATES:
                results[job] = RunResult(
                    job,
                    run_id,
                    run["JobRunState"],
                    run.get("ExecutionTime"),
                    run.get("ErrorMessage", ""),
                )
    return [results[job] for job in started]


def report(results: list[RunResult]) -> str:
    """Write the results as a Markdown table, followed by where each run's logs are."""
    lines = ["| Job | Run ID | State | Duration | Error |", "| --- | --- | --- | --- | --- |"]
    for result in results:
        duration = (
            "" if result.seconds is None else f"{result.seconds // 60}m {result.seconds % 60}s"
        )
        error = " ".join(result.error.split()).replace("|", "\\|")
        lines.append(f"| {result.job} | {result.run_id} | {result.state} | {duration} | {error} |")
    lines.append("")
    lines.append(f"Each run's log stream is named after its run ID, in {LOG_GROUPS}.")
    return "\n".join(lines) + "\n"


def annotate(results: list[RunResult]) -> None:
    """Print one GitHub Actions error annotation per failed job, shown in the Checks tab."""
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


def main(argv: list[str] | None = None) -> int:
    """Seed, start and wait for every job's dev run, or with --dry-run only show what it would do.

    Returns:
        0 when every run succeeded (or after a dry run), else 1.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scripts-bucket", help="dev's scripts bucket (terraform output)")
    parser.add_argument("--glue-jobs", help="JSON of terraform output -json glue_job_names")
    parser.add_argument("--dry-run", action="store_true", help="write and list, call no AWS")
    parser.add_argument("--report", type=Path, help="also write the results table to this file")
    args = parser.parse_args(argv)
    if not args.dry_run and not (args.scripts_bucket and args.glue_jobs):
        parser.error("--scripts-bucket and --glue-jobs are required without --dry-run")

    jobs = seeded_jobs()
    glue_jobs: dict[str, str] = json.loads(args.glue_jobs) if args.glue_jobs else {}
    if not args.dry_run:
        check_jobs(jobs, glue_jobs)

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
        print(f"\n{len(jobs)} jobs.")
        return 0

    glue = boto3.client("glue")
    stop_leftover_runs(glue, jobs, glue_jobs)
    upload_seed(jobs, root, args.scripts_bucket)
    results = wait_for_runs(glue, glue_jobs, start_runs(glue, jobs, glue_jobs, args.scripts_bucket))

    table = report(results)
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
