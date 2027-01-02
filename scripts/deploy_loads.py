"""What a deployment does about loads it deletes or moves: drop their tables, then load again.

A table outlives its load: once Terraform has deleted a load, or pointed it at another cluster,
database or schema, nothing can reach the table it wrote. CI's dev-run and prod jobs therefore
run this around `terraform apply`:

    python -m scripts.deploy_loads find --plan <plan.json>
    python -m scripts.deploy_loads drop --plan <plan.json> --scripts-bucket <bucket> --zip <zip>
    python -m scripts.deploy_loads start --plan <plan.json> --scripts-bucket <bucket>

where the plan is `terraform show -json` of the plan about to be applied. `find` calls no AWS: it
prints what goes and what moves, and tells the job's later steps whether there is anything to do.
`drop` runs before the apply. It uploads runtime/drop_table.py and the package zip under the
bucket's deploy/ folder, starts them as a run of each load's own Glue job, which still reaches
the old place, and waits; a drop that fails stops the deployment, which can be run again. It
stops nothing where no table can be: the run itself accepts a failed drop in a place no load ever
finished in (runtime/load.py), and this script one on a cluster that no longer exists.
`start` runs after the apply and the uploads, in prod: it starts each moved load once, which
fills its table in the new place, and waits. In dev the dev run starts every load anyway.

A deployment may stop between the two, once Terraform has moved a load. Run again, its plan
shows no move any more, so `drop` leaves a mark per load to start in the bucket, and `start`
also starts the loads still marked. A mark is an object of one byte; an empty one is done with,
since the role may write to the bucket and list it, but neither read nor delete there.
"""

import argparse
import json
import os
import socket
import sys
import time
from pathlib import Path
from typing import Any, NamedTuple

import boto3
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parent.parent
PROJECT = "kpi_lakehouse"
DROP_SCRIPT = ROOT / "src" / PROJECT / "runtime" / "drop_table.py"
DROP_SCRIPT_KEY = "deploy/drop_table.py"
MARKS_PREFIX = "deploy/loads_to_start/"
ZIP_KEY = f"deploy/{PROJECT}.zip"
# The loads' Glue jobs in a plan: modules/load's aws_glue_job.load, one per contract.
LOAD_ADDRESS = 'module.load.aws_glue_job.load["'
POLL_SECONDS = 15
# How long a load that is still running may hold up its drop: Glue runs one at a time.
START_ATTEMPTS = 80
# Glue's run states before a run ends; every other state is final.
RUNNING_STATES = {"STARTING", "RUNNING", "STOPPING", "WAITING"}


class LoadedTable(NamedTuple):
    """The table one load writes, and the Glue job that writes it.

    Attributes:
        contract: The output's contract, which names the load.
        glue_job: The load's Glue job.
        place: The cluster's endpoint, the database and the schema.
        table: The table's name.
        etl_job: In dev, the ETL job whose output it loads: a dev run's loads keep their
            watermark in that job's seed folder. Empty in prod.
    """

    contract: str
    glue_job: str
    place: tuple[str, str, str]
    table: str
    etl_job: str = ""

    def __str__(self) -> str:
        """The table and its load, as the log names them."""
        host, database, schema = self.place
        return f"{schema}.{self.table} (load-{self.contract}, database {database} on {host})"


def loaded_table(contract: str, job: dict[str, Any], etl_jobs: dict[str, str]) -> LoadedTable:
    """Read the table a load writes from its Glue job in a plan.

    Args:
        contract: The output's contract.
        job: The load's Glue job, on one side of the plan.
        etl_jobs: Each deployed load's contract to its ETL job.
    """
    arguments = job["default_arguments"]
    place = (arguments["--DB_HOST"], arguments["--DB_NAME"], arguments["--DB_SCHEMA"])
    # The watermark file is named after the dataset, which names the table too.
    table = Path(arguments["--STATE_PATH"]).stem
    etl_job = etl_jobs.get(contract, "") if arguments["--environment"] == "dev" else ""
    return LoadedTable(contract, job["name"], place, table, etl_job)


def read_plan(path: Path) -> tuple[list[LoadedTable], list[LoadedTable]]:
    """Read the loads before and after a plan is applied.

    Args:
        path: The plan, from `terraform show -json`.

    Returns:
        The tables the loads write now, then the ones they write afterwards, each by contract.
    """
    plan = json.loads(path.read_text(encoding="utf-8"))
    # The main stack's output load_jobs, keyed by the ETL job.
    deployed = plan.get("output_changes", {}).get("load_jobs", {}).get("before") or {}
    etl_jobs = {load["contract"]: etl_job for etl_job, load in deployed.items()}
    before, after = [], []
    for resource in plan.get("resource_changes", []):
        if not resource["address"].startswith(LOAD_ADDRESS):
            continue
        for side, tables in (("before", before), ("after", after)):
            if resource["change"][side] is not None:
                job = resource["change"][side]
                tables.append(loaded_table(resource["index"], job, etl_jobs))
    return sorted(before), sorted(after)


def tables_to_drop(before: list[LoadedTable], after: list[LoadedTable]) -> list[LoadedTable]:
    """Pick the tables no load writes any more once the plan is applied.

    A table whose contract alone was renamed is written by another load afterwards, and stays.
    """
    kept = {(load.place, load.table) for load in after}
    return [load for load in before if (load.place, load.table) not in kept]


def loads_to_start(before: list[LoadedTable], after: list[LoadedTable]) -> list[LoadedTable]:
    """Pick the loads whose table was dropped in one place and has to be filled in another.

    A new load, which no table was dropped for, waits for its ETL job as every load does.
    """
    dropped = tables_to_drop(before, after)
    moved = {load.contract for load in dropped} | {load.table for load in dropped}
    written = {(load.place, load.table) for load in before}
    return [
        load
        for load in after
        if (load.place, load.table) not in written and {load.contract, load.table} & moved
    ]


def start_run(glue: Any, load: LoadedTable, arguments: dict[str, str]) -> str:
    """Start one run of a load's Glue job, after any run of it that is still going.

    Returns:
        The run's ID.

    Raises:
        SystemExit: If Glue refuses the run, or an earlier run is still going after
            `START_ATTEMPTS` polls.
    """
    for _ in range(START_ATTEMPTS):
        try:
            run_id: str = glue.start_job_run(JobName=load.glue_job, Arguments=arguments)["JobRunId"]
        except ClientError as error:
            if error.response["Error"]["Code"] != "ConcurrentRunsExceededException":
                raise SystemExit(f"{load.glue_job} couldn't be started: {error}") from error
            time.sleep(POLL_SECONDS)
        else:
            return run_id
    raise SystemExit(f"{load.glue_job} is still running; run this job again once it has ended.")


def run_and_wait(
    glue: Any, runs: list[tuple[LoadedTable, dict[str, str]]]
) -> dict[LoadedTable, str]:
    """Start a run per load, wait for them all and print how each ended.

    Args:
        glue: The Glue client.
        runs: Each load with its run's arguments.

    Returns:
        Each load whose run didn't succeed, with a line saying why.
    """
    going = {load: start_run(glue, load, arguments) for load, arguments in runs}
    failed = {}
    while going:
        time.sleep(POLL_SECONDS)
        for load, run_id in list(going.items()):
            run = glue.get_job_run(JobName=load.glue_job, RunId=run_id)["JobRun"]
            state = run["JobRunState"]
            if state in RUNNING_STATES:
                continue
            del going[load]
            print(f"{load}: {state} ({load.glue_job}, run {run_id})")
            if state != "SUCCEEDED":
                failed[load] = f"{load}: {state}: {run.get('ErrorMessage', '')}"
    return failed


def find(before: list[LoadedTable], after: list[LoadedTable]) -> None:
    """Print what the plan drops and moves, and tell the CI job's later steps what to drop."""
    drops, starts = tables_to_drop(before, after), loads_to_start(before, after)
    for load in drops:
        print(f"No load writes it after this deployment, so its table is dropped first: {load}")
    for load in starts:
        print(f"Moved here, so its load is started after the deployment: {load}")
    if not drops:
        print("Every loaded table keeps its load.")
    if output := os.environ.get("GITHUB_OUTPUT"):
        with open(output, "a", encoding="utf-8") as file:
            file.write(f"drop={str(bool(drops)).lower()}\n")


def mark(s3: Any, bucket: str, contract: str, *, waiting: bool) -> None:
    """Note in the scripts bucket whether a moved load still has to be started."""
    s3.put_object(Bucket=bucket, Key=MARKS_PREFIX + contract, Body=b"1" if waiting else b"")


def marked_loads(s3: Any, bucket: str) -> set[str]:
    """Name the loads a deployment moved and no run has filled in their new place since."""
    listed = s3.list_objects_v2(Bucket=bucket, Prefix=MARKS_PREFIX).get("Contents", [])
    return {entry["Key"].removeprefix(MARKS_PREFIX) for entry in listed if entry["Size"]}


def cluster_is_gone(host: str) -> bool:
    """Tell whether a cluster was deleted: AWS then takes its endpoint's name away.

    Only the answer that there is no such name counts, not a name server that can't be reached.

    Args:
        host: The cluster's endpoint, whose name anyone can look up, though only the database's
            network can reach the address.
    """
    try:
        socket.getaddrinfo(host, None)
    except socket.gaierror as error:
        return error.errno == socket.EAI_NONAME
    return False


def drop_arguments(load: LoadedTable, bucket: str) -> dict[str, str]:
    """Build the arguments of the run that drops one load's table.

    The job's own script and zip may be gone, as dev's bucket expires them, or be too old to
    know the drop, so the run brings both.
    """
    arguments = {
        "--scriptLocation": f"s3://{bucket}/{DROP_SCRIPT_KEY}",
        "--extra-py-files": f"s3://{bucket}/{ZIP_KEY}",
        "--PROJECT": PROJECT,
        "--TABLE": load.table,
        "--CONTRACT": load.contract,
    }
    if load.etl_job:
        # As scripts/dev_run.py's load_arguments names it.
        state = f"s3://{bucket}/seed/{load.etl_job}/_load_state/{load.table}.json"
        arguments["--STATE_PATH"] = state
    return arguments


def drop(
    tables: list[LoadedTable], moved: list[LoadedTable], bucket: str, package: Path
) -> list[str]:
    """Drop each table through its load's Glue job, with this checkout's code.

    Args:
        tables: The tables to drop.
        moved: The loads to start after the apply, marked before anything is dropped.
        bucket: The environment's scripts bucket.
        package: The package zip built from this checkout.

    Returns:
        One line per drop that failed on a cluster that still exists.
    """
    s3 = boto3.client("s3")
    for load in moved:
        mark(s3, bucket, load.contract, waiting=True)
    s3.upload_file(str(DROP_SCRIPT), bucket, DROP_SCRIPT_KEY)
    s3.upload_file(str(package), bucket, ZIP_KEY)
    runs = [(load, drop_arguments(load, bucket)) for load in tables]
    failed = run_and_wait(boto3.client("glue"), runs)
    for load in [load for load in failed if cluster_is_gone(load.place[0])]:
        print(f"Its cluster no longer exists, so the table is gone with it: {load}")
        del failed[load]
    return list(failed.values())


def start(moved: list[LoadedTable], after: list[LoadedTable], bucket: str) -> list[str]:
    """Start each moved load once, and each an earlier, stopped deployment left to start.

    Args:
        moved: The loads this deployment moved.
        after: Every load there is after it; a marked load that is gone needs no start.
        bucket: The environment's scripts bucket.

    Returns:
        One line per run that failed; its load stays marked, so the next deployment starts it.
    """
    s3 = boto3.client("s3")
    marked = marked_loads(s3, bucket)
    waiting = [load for load in after if load in moved or load.contract in marked]
    for load in waiting:
        if load not in moved:
            print(f"Moved by an earlier deployment that stopped, so it is started now: {load}")
    failed = run_and_wait(boto3.client("glue"), [(load, {}) for load in waiting])
    done = (marked | {load.contract for load in moved}) - {load.contract for load in failed}
    for contract in sorted(done):
        mark(s3, bucket, contract, waiting=False)
    return list(failed.values())


def main(argv: list[str] | None = None) -> int:
    """Run one of the three commands.

    Returns:
        0 when everything it started succeeded, else 1.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=("find", "drop", "start"))
    parser.add_argument("--plan", type=Path, required=True, help="terraform show -json's output")
    parser.add_argument("--scripts-bucket", help="the environment's scripts bucket")
    parser.add_argument(
        "--zip", type=Path, help="the package zip built from this checkout, for drop"
    )
    args = parser.parse_args(argv)
    if args.command != "find" and not args.scripts_bucket:
        parser.error("drop and start need --scripts-bucket")
    if args.command == "drop" and not args.zip:
        parser.error("drop needs --zip")

    before, after = read_plan(args.plan)
    if args.command == "find":
        find(before, after)
        return 0
    moved = loads_to_start(before, after)
    if args.command == "drop":
        failed = drop(tables_to_drop(before, after), moved, args.scripts_bucket, args.zip)
        advice = (
            "Nothing was deployed, since the table would stay behind with nothing to update or "
            "drop it. Once the cause is gone, run this job again. If the load's login was "
            "deleted or lost its rights in the database, give them back first."
        )
    else:
        failed = start(moved, after, args.scripts_bucket)
        advice = (
            "The deployment is done, but these tables are empty or missing until a load works. "
            "Once the cause is gone, run this job again."
        )
    for line in failed:
        print(f"::error::{line}")
    if failed:
        print(advice)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
