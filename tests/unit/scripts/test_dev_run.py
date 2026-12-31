"""Tests of the dev run (scripts/dev_run.py) with a stand-in for Glue: nothing here calls AWS."""

import json
import re
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest
import yaml
from botocore.exceptions import ClientError
from scripts import dev_run, yaml_check
from scripts.dev_run import Load, RunResult

from kpi_lakehouse.runtime import load as load_module

DAILY = Load("daily", "daily_sales", "sales_by_day", "serving")
WEEKLY = Load("weekly", "weekly_sales", "weekly_sales", "serving")
PROD_ONLY = Load("other", "x", "x", "y")
GLUE_JOBS = {name: f"dev-{name}" for name in ("daily", "other", "weekly")}
GLUE_NAMES = GLUE_JOBS | {load.name: f"dev-{load.name}" for load in (DAILY, WEEKLY)}


class FakeGlue:
    """Glue's client: each started run goes through the states set for its job, one a poll."""

    def __init__(self, states: Mapping[str, list[str]], refused: tuple[str, ...] = ()) -> None:
        self.states = states
        self.refused = refused
        self.calls: list[str] = []
        self.arguments: dict[str, dict[str, str]] = {}
        self.left: dict[str, Iterator[str]] = {}
        self.leftovers: dict[str, list[str]] = {}
        # How many more times a stopped leftover run is still seen stopping.
        self.stopping: dict[str, int] = {}

    def start_job_run(self, JobName: str, Arguments: dict[str, str]) -> dict[str, str]:
        self.calls.append(f"start {JobName}")
        if JobName in self.refused:
            raise ClientError({"Error": {"Code": "Busy", "Message": "no"}}, "StartJobRun")
        self.arguments[JobName] = Arguments
        self.left[JobName] = iter(self.states.get(JobName, ["SUCCEEDED"]))
        return {"JobRunId": f"run-{JobName}"}

    def get_job_run(self, JobName: str, RunId: str) -> dict[str, dict[str, Any]]:
        state = next(self.left[JobName])
        self.calls.append(f"{JobName} {state}")
        error = {"ErrorMessage": "it broke"} if state == "FAILED" else {}
        return {"JobRun": {"JobRunState": state, "ExecutionTime": 95, **error}}

    def get_paginator(self, operation: str) -> "FakeGlue":
        assert operation == "get_job_runs"
        return self

    def paginate(self, JobName: str) -> list[dict[str, list[dict[str, str]]]]:
        runs = self.leftovers.get(JobName, [])
        state = "STOPPING" if JobName in self.stopping else "RUNNING"
        if state == "STOPPING":
            self.stopping[JobName] -= 1
            if self.stopping[JobName] < 0:
                self.calls.append(f"{JobName} stopped")
                state = "STOPPED"
        return [{"JobRuns": [{"Id": run, "JobRunState": state} for run in runs]}]

    def batch_stop_job_run(self, JobName: str, JobRunIds: list[str]) -> None:
        self.calls.append(f"stop {JobName}")
        self.stopping[JobName] = 2


@pytest.fixture(autouse=True)
def no_wait_no_sources(monkeypatch: pytest.MonkeyPatch) -> None:
    """Polls don't wait, and the made-up jobs read nothing."""
    monkeypatch.setattr(dev_run.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(dev_run, "job_sources", lambda job: {})


def run_all(glue: FakeGlue) -> dict[str, RunResult]:
    """Run the three jobs and the two loads; the results by name, whose order is checked."""
    results = dev_run.run_all(glue, list(GLUE_JOBS), [DAILY, WEEKLY], GLUE_NAMES, "bucket")
    names = [result.job for result in results]
    assert names == ["daily", "other", "weekly", "load-daily_sales", "load-weekly_sales"]
    return {result.job: result for result in results}


# --- Which loads there are -----------------------------------------------------------------


def write_project(root: Path, destinations: dict[str, str | None], servers: str) -> Path:
    """Write a job per entry, with its code, whose output contract names that destination, and
    the servers."""
    for job, destination in destinations.items():
        spec = root / "jobs" / job / f"{job}.yaml"
        spec.parent.mkdir(parents=True)
        spec.write_text(f"job:\n  name: {job}\n  sink:\n    contract: {job}_out\n")
        spec.with_suffix(".py").touch()
        contract = root / "contracts" / f"{job}_out_data_contract.yaml"
        contract.parent.mkdir(exist_ok=True)
        text = f"schema:\n  - physicalName: {job}_table\ncustomProperties:\n"
        text += "  - property: layer\n    value: processed\n"
        if destination:
            text += f"  - property: destination\n    value: {destination}\n"
        contract.write_text(text)
    (root / "destination_servers.yaml").write_text(servers)
    return root


def test_loads_are_the_outputs_with_a_destination_that_has_a_dev_entry(tmp_path: Path) -> None:
    root = write_project(
        tmp_path,
        {"a": "serving", "b": None, "c": "prod_only"},
        "servers: {serving: {environments: {dev: {}, prod: {}}}, "
        "prod_only: {environments: {prod: {}}}}",
    )
    loads, elsewhere = dev_run.read_loads(root)
    assert loads == [Load("a", "a_out", "a_table", "serving")]
    assert elsewhere == [Load("c", "c_out", "c_table", "prod_only")]


def test_a_server_whose_only_entry_was_removed_has_no_loads_in_dev(tmp_path: Path) -> None:
    root = write_project(tmp_path, {"a": "serving"}, "servers: {serving: {environments: }}")
    assert dev_run.read_loads(root) == ([], [Load("a", "a_out", "a_table", "serving")])


def test_a_project_without_loads_has_none(tmp_path: Path) -> None:
    root = write_project(tmp_path, {"a": None}, "servers: {}")
    assert dev_run.read_loads(root) == ([], [])


def test_a_job_without_code_has_no_load_yet(tmp_path: Path) -> None:
    """Its spec and contract are filled in, but Terraform gets the load with the job's code."""
    root = write_project(
        tmp_path, {"a": "serving"}, "servers: {serving: {environments: {dev: {}}}}"
    )
    (root / "jobs/a/a.py").unlink()
    assert dev_run.read_loads(root) == ([], [])


def test_a_destination_no_server_has_is_refused(tmp_path: Path) -> None:
    root = write_project(tmp_path, {"a": "servng"}, "servers: {serving: {environments: {}}}")
    with pytest.raises(SystemExit, match="a_out names the destination servng, which"):
        dev_run.read_loads(root)


@pytest.mark.parametrize(
    ("path", "text"),
    [
        ("jobs/a/a.yaml", "job:\n  name: a\n  sink:\n    contract: <contract>\n"),
        ("jobs/a/a.yaml", "job:\n  name: a\n"),
        ("jobs/a/a.yaml", "job: [\n"),
        ("destination_servers.yaml", "servers:\n"),
    ],
)
def test_a_file_that_is_not_filled_in_is_named(tmp_path: Path, path: str, text: str) -> None:
    root = write_project(tmp_path, {"a": None}, "servers: {}")
    (root / path).write_text(text)
    with pytest.raises(SystemExit, match=f"The loads can't be read: .*{path}, or the output"):
        dev_run.read_loads(root)


def terraform(*loads: Load) -> dict[str, dict[str, str]]:
    """Terraform's `load_jobs` output for these loads."""
    return {
        load.job: {
            "glue_job_name": f"dev-{load.name}",
            "contract": load.contract,
            "dataset": load.dataset,
        }
        for load in loads
    }


@pytest.mark.parametrize(
    ("in_files", "in_terraform", "difference"),
    [
        ([DAILY, WEEKLY], [DAILY], "load-weekly_sales into the server serving is only in the YAML"),
        ([DAILY], [DAILY, WEEKLY], "load-weekly_sales is only in Terraform"),
        (
            [DAILY],
            [DAILY._replace(dataset="other")],
            "loads sales_by_day of the job daily in the YAML files, other of daily in Terraform",
        ),
        ([DAILY], [DAILY._replace(job="other")], "sales_by_day of other in Terraform"),
    ],
)
def test_loads_that_differ_from_terraform_are_refused(
    in_files: list[Load], in_terraform: list[Load], difference: str
) -> None:
    with pytest.raises(SystemExit) as refused:
        dev_run.check_loads(in_files, [], terraform(*in_terraform))
    assert difference in str(refused.value)
    assert "run engineering-automation modify run . on the branch" in str(refused.value)


def test_loads_that_agree_with_terraform_pass() -> None:
    dev_run.check_loads([DAILY, WEEKLY], [PROD_ONLY], terraform(WEEKLY, DAILY))
    dev_run.check_loads([], [], {})


def test_a_dev_entry_only_terraform_has_is_named_as_the_servers() -> None:
    """The load itself may still be wanted in every other environment."""
    with pytest.raises(SystemExit, match="server serving of load-daily_sales has a dev entry only"):
        dev_run.check_loads([], [DAILY], terraform(DAILY))


def loads_region() -> dict[str, Any]:
    """The servers and loads main.tf holds between its AMEND:LOADS markers.

    That part holds only plain values, so it reads as YAML once each `name = value` is written
    `name: value` and each line that ends a value ends in a comma."""
    main_tf = (dev_run.ROOT / yaml_check.TERRAFORM_MAIN).read_text(encoding="utf-8")
    region = yaml_check.terraform_parts(main_tf)["AMEND:LOADS"]
    text = re.sub(r"(\w+) += ", r"\1: ", region)
    text = re.sub(r"([^\s{\[,])$", r"\1,", text, flags=re.M)
    parsed: dict[str, Any] = yaml.safe_load("{" + text + "}")
    return parsed


def test_the_projects_loads_agree_in_the_yaml_files_main_tf_and_the_entry_scripts() -> None:
    """A pull request that changes only a contract or destination_servers.yaml skips the dev
    run, and with it the comparison above; this one runs in CI's quality job on every pull
    request.

    Between its AMEND:LOADS markers main.tf holds every load, with its server, and the settings
    and environments of every server a load names, with nulls written resolved: a server no
    contract names yet is only in the YAML file. Each load needs its entry
    script, which CI uploads and its Glue job runs."""
    in_dev, elsewhere = dev_run.read_loads(dev_run.PACKAGE_DIR)
    servers_file = dev_run.PACKAGE_DIR / "destination_servers.yaml"
    servers = {
        name: {
            "timeout_minutes": server["timeout_minutes"] or 60,
            "worker_type": server["worker_type"] or "G.1X",
            "number_of_workers": server["number_of_workers"] or 2,
            "environments": server["environments"] or {},
        }
        for name, server in yaml.safe_load(servers_file.read_text(encoding="utf-8"))[
            "servers"
        ].items()
        if name in {load.server for load in (*in_dev, *elsewhere)}
    }

    region = loads_region()
    in_terraform = {
        Load(load["job"], contract, load["dataset"], load["destination"])
        for contract, load in region["loads"].items()
    }
    # The cost per hour follows from the workers and AWS's prices, so no YAML file holds it.
    for server in region["servers"].values():
        del server["cost_per_hour_usd"]
    scripts = {path.stem for path in (dev_run.PACKAGE_DIR / "loads").glob("*.py")} - {"__init__"}

    change = "Run engineering-automation modify run . on the branch"
    assert {*in_dev, *elsewhere} == in_terraform, change
    assert servers == region["servers"], change
    assert {load.contract for load in in_terraform} == scripts, change


# --- The order of the runs -----------------------------------------------------------------


def test_a_load_starts_once_its_own_job_has_succeeded_and_not_later() -> None:
    glue = FakeGlue(
        {"dev-daily": ["RUNNING", "SUCCEEDED"], "dev-other": ["RUNNING", "RUNNING", "SUCCEEDED"]}
    )
    results = run_all(glue)

    assert {result.state for result in results.values()} == {"SUCCEEDED"}
    calls = glue.calls
    assert calls.index("dev-daily SUCCEEDED") < calls.index("start dev-load-daily_sales")
    assert calls.index("start dev-load-daily_sales") < calls.index("dev-other SUCCEEDED")
    assert calls.count("start dev-load-daily_sales") == 1


def test_a_load_whose_job_failed_is_not_started() -> None:
    glue = FakeGlue({"dev-daily": ["FAILED"]}, refused=("dev-weekly",))
    results = run_all(glue)

    assert results["daily"].state == "FAILED"
    assert results["load-daily_sales"] == RunResult(
        "load-daily_sales", "", "NOT_STARTED", None, "daily ended FAILED"
    )
    assert results["load-weekly_sales"].state == "NOT_STARTED"
    assert results["load-weekly_sales"].error == "weekly ended START_FAILED"
    assert not [call for call in glue.calls if call.startswith("start dev-load")]
    assert results["other"].state == "SUCCEEDED"


def test_a_failed_or_refused_load_is_reported() -> None:
    glue = FakeGlue(
        {"dev-load-daily_sales": ["WAITING", "FAILED"]}, refused=("dev-load-weekly_sales",)
    )
    results = run_all(glue)

    assert results["load-daily_sales"].state == "FAILED"
    assert results["load-daily_sales"].error == "it broke"
    assert results["load-weekly_sales"].state == "START_FAILED"
    assert results["weekly"].state == "SUCCEEDED"


def test_leftover_runs_of_jobs_and_loads_are_stopped() -> None:
    glue = FakeGlue({})
    glue.leftovers = {"dev-other": ["old-1"], "dev-load-daily_sales": ["old-2"]}
    dev_run.stop_leftover_runs(glue, GLUE_NAMES)
    assert glue.calls[:2] == ["stop dev-other", "stop dev-load-daily_sales"]
    assert sorted(glue.calls[2:]) == ["dev-load-daily_sales stopped", "dev-other stopped"]


# --- A load's arguments --------------------------------------------------------------------


def test_a_load_reads_its_jobs_output_and_its_arguments_are_the_ones_it_declares() -> None:
    """Glue ignores an argument a job doesn't declare, and the load would then read its
    default, dev's own bucket."""
    seed = "s3://bucket/seed/daily"
    arguments = dev_run.load_arguments(DAILY, seed)
    assert arguments["--INPUT_PATH"] == dev_run.run_arguments({}, seed)["--OUTPUT_PATH"]
    assert arguments["--STATE_PATH"] == f"{seed}/_load_state/sales_by_day.json"

    others = {"DB_HOST": "h", "DB_PORT": "5432", "DB_NAME": "d", "DB_USER": "u", "DB_SCHEMA": "s"}
    others |= {"READERS": "none", "KEEP_TABLES_PATH": "k", "PROJECT": "p", "environment": "dev"}
    argv = [part for name, value in others.items() for part in (f"--{name}", value)]
    parsed = vars(
        load_module.parse_arguments(argv + [p for pair in arguments.items() for p in pair])
    )
    for name, value in arguments.items():
        assert parsed[name.removeprefix("--")] == value


# --- The whole command ---------------------------------------------------------------------


@pytest.fixture
def project(monkeypatch: pytest.MonkeyPatch) -> FakeGlue:
    """The made-up jobs and loads in place of the project's, with nothing written or uploaded."""
    glue = FakeGlue({})
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    monkeypatch.setattr(dev_run, "seeded_jobs", lambda: list(GLUE_JOBS))
    monkeypatch.setattr(dev_run, "read_loads", lambda folder: ([DAILY], [PROD_ONLY]))
    monkeypatch.setattr(dev_run, "write_seed", lambda jobs, root: None)
    monkeypatch.setattr(
        dev_run, "upload_seed", lambda jobs, root, bucket: glue.calls.append("upload")
    )
    monkeypatch.setattr(dev_run.boto3, "client", lambda service: glue)
    return glue


def command(report: Path, *loads: Load) -> list[str]:
    """The command line CI's dev-run job gives."""
    return [
        "--scripts-bucket", "bucket",
        "--glue-jobs", json.dumps(GLUE_JOBS),
        "--load-jobs", json.dumps(terraform(*loads)),
        "--report", str(report),
    ]  # fmt: skip


def test_the_command_reports_every_run_and_the_loads_dev_has_not(
    project: FakeGlue, tmp_path: Path
) -> None:
    project.leftovers = {"dev-load-daily_sales": ["old"]}
    assert dev_run.main(command(tmp_path / "report.md", DAILY)) == 0

    assert project.calls[:3] == [
        "stop dev-load-daily_sales",
        "dev-load-daily_sales stopped",
        "upload",
    ]
    assert project.arguments["dev-load-daily_sales"] == dev_run.load_arguments(
        DAILY, "s3://bucket/seed/daily"
    )
    text = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert "| load-daily_sales | run-dev-load-daily_sales | SUCCEEDED | 1m 35s |  |" in text
    assert "Not loaded in dev: load-x (y has no dev entry)." in text


def test_the_command_fails_when_a_load_fails(
    project: FakeGlue, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    project.states = {"dev-load-daily_sales": ["FAILED"]}
    assert dev_run.main(command(tmp_path / "report.md", DAILY)) == 1
    assert "::error title=load-daily_sales::FAILED: it broke" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("refused", "state"),
    [("dev-load-daily_sales", "START_FAILED"), ("dev-daily", "NOT_STARTED")],
)
def test_the_command_fails_when_a_load_never_ran(
    project: FakeGlue, tmp_path: Path, refused: str, state: str
) -> None:
    project.refused = (refused,)
    assert dev_run.main(command(tmp_path / "report.md", DAILY)) == 1
    text = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert f"| load-daily_sales |  | {state} |" in text


def test_the_command_starts_nothing_when_a_job_has_no_glue_job(
    project: FakeGlue, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(dev_run, "seeded_jobs", lambda: [*GLUE_JOBS, "new"])
    with pytest.raises(SystemExit, match="no Glue job: new"):
        dev_run.main(command(tmp_path / "report.md", DAILY))
    assert project.calls == []


def test_the_command_starts_nothing_when_terraform_lacks_a_load(
    project: FakeGlue, tmp_path: Path
) -> None:
    with pytest.raises(SystemExit, match="load-daily_sales into the server serving is only"):
        dev_run.main(command(tmp_path / "report.md"))
    assert project.calls == []


def test_the_command_needs_terraforms_loads(project: FakeGlue, tmp_path: Path) -> None:
    arguments = command(tmp_path / "report.md", DAILY)
    del arguments[4:6]
    with pytest.raises(SystemExit):
        dev_run.main(arguments)
    assert project.calls == []


def test_the_dry_run_shows_the_projects_loads_without_calling_aws(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The project's own loads, under the names modules/load gives their Glue jobs."""
    monkeypatch.setattr(dev_run, "write_seed", lambda jobs, root: None)
    monkeypatch.delattr(dev_run.boto3, "client")
    assert dev_run.main(["--dry-run"]) == 0

    output = capsys.readouterr().out
    loads, _ = dev_run.read_loads(dev_run.PACKAGE_DIR)
    for load in loads:
        assert f"{load.name}, as {dev_run.GLUE_PREFIX}-{load.name}, once {load.job} has" in output
        for name, value in dev_run.load_arguments(
            load, f"s3://<scripts-bucket>/seed/{load.job}"
        ).items():
            assert f"  {name} {value}\n" in output
    assert f"{len(dev_run.seeded_jobs())} jobs and {len(loads)} loads." in output
    module = (dev_run.ROOT / "infra/terraform/modules/load/main.tf").read_text(encoding="utf-8")
    assert '"${var.name_prefix}-load-${each.key}"' in module


def test_the_dry_run_names_the_loads_dev_has_not(
    project: FakeGlue, capsys: pytest.CaptureFixture[str]
) -> None:
    assert dev_run.main(["--dry-run"]) == 0
    assert "Not loaded in dev: load-x (y has no dev entry)." in capsys.readouterr().out
    assert project.calls == []
