"""Tests of the deployment's handling of loads it deletes or moves (scripts/deploy_loads.py)."""

import json
import socket
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError
from scripts import deploy_loads, dev_run

from kpi_lakehouse.runtime.load import parse_drop_arguments


def glue_job(
    contract: str,
    schema: str = "serving",
    table: str = "",
    host: str = "db",
    environment: str = "prod",
) -> Any:
    """A load's Glue job as a plan holds it, one side of a change."""
    return {
        "name": f"{environment}-load-{contract}",
        "default_arguments": {
            "--DB_HOST": host,
            "--DB_PORT": "5432",
            "--DB_NAME": "shop",
            "--DB_USER": "load_prod",
            "--DB_SCHEMA": schema,
            "--STATE_PATH": f"s3://processed/_load_state/{table or contract}.json",
            "--environment": environment,
        },
    }


def write_plan(path: Path, changes: dict[str, tuple[Any, Any]]) -> Path:
    """Write a plan: contract to its Glue job before and after, None on the side it isn't."""
    resources = [
        {
            "address": f'module.load.aws_glue_job.load["{contract}"]',
            "index": contract,
            "change": {"before": before, "after": after},
        }
        for contract, (before, after) in changes.items()
    ]
    # A resource of another kind, and an ETL job named like a load, are none of this.
    for address in ("module.s3.aws_s3_bucket.raw", 'module.glue.aws_glue_job.etl["sales"]'):
        resources.append(
            {"address": address, "index": "sales", "change": {"before": {}, "after": None}}
        )
    plan = path / "plan.json"
    # The main stack's output load_jobs, as it is deployed: sales_job writes the output sales.
    deployed = {"sales_job": {"contract": "sales", "dataset": "sales", "glue_job_name": "x"}}
    outputs = {"load_jobs": {"before": deployed, "after": {}}}
    content = {"resource_changes": resources, "output_changes": outputs}
    plan.write_text(json.dumps(content), encoding="utf-8")
    return plan


SALES = glue_job("sales")


@pytest.mark.parametrize(
    ("changes", "drops", "starts"),
    [
        ({"sales": (SALES, SALES)}, [], []),
        ({"sales": (None, SALES)}, [], []),
        ({"sales": (SALES, None)}, ["sales"], []),
        ({"sales": (SALES, glue_job("sales", schema="reporting"))}, ["sales"], ["sales"]),
        ({"sales": (SALES, glue_job("sales", host="other-db"))}, ["sales"], ["sales"]),
        ({"sales": (SALES, glue_job("sales", table="daily"))}, ["sales"], ["sales"]),
        # The contract alone is renamed: its table goes on under the new load.
        ({"sales": (SALES, None), "sales_2": (None, glue_job("sales_2", table="sales"))}, [], []),
        # Renamed and moved at once, beside a new load, which waits for its ETL job.
        (
            {
                "sales": (SALES, None),
                "sales_2": (None, glue_job("sales_2", schema="reporting", table="sales")),
                "new": (None, glue_job("new")),
            },
            ["sales"],
            ["sales_2"],
        ),
    ],
    ids=["same", "new", "removed", "schema", "cluster", "table", "renamed", "renamed and moved"],
)
def test_a_plan_says_which_tables_go_and_which_loads_start(
    tmp_path: Path, changes: dict[str, tuple[Any, Any]], drops: list[str], starts: list[str]
) -> None:
    before, after = deploy_loads.read_plan(write_plan(tmp_path, changes))
    assert [load.contract for load in deploy_loads.tables_to_drop(before, after)] == drops
    assert [load.contract for load in deploy_loads.loads_to_start(before, after)] == starts


class FakeAws:
    """Stands in for the Glue and S3 clients, recording each call."""

    def __init__(self, states: dict[str, list[str]], busy: int = 0) -> None:
        self.states = states
        self.busy = busy
        self.uploads: list[str] = []
        self.marks: dict[str, bytes] = {}
        self.started: dict[str, dict[str, str]] = {}

    def upload_file(self, path: str, bucket: str, key: str) -> None:
        assert Path(path).is_file()
        self.uploads.append(f"s3://{bucket}/{key}")

    def put_object(self, Bucket: str, Key: str, Body: bytes) -> None:
        self.marks[Key] = Body

    def list_objects_v2(self, Bucket: str, Prefix: str) -> dict[str, Any]:
        found = [{"Key": k, "Size": len(v)} for k, v in self.marks.items() if k.startswith(Prefix)]
        return {"Contents": found} if found else {}

    def start_job_run(self, JobName: str, Arguments: dict[str, str]) -> dict[str, str]:
        if self.busy:
            self.busy -= 1
            code = {"Error": {"Code": "ConcurrentRunsExceededException", "Message": "busy"}}
            raise ClientError(code, "StartJobRun")
        self.started[JobName] = Arguments
        return {"JobRunId": "jr_1"}

    def get_job_run(self, JobName: str, RunId: str) -> dict[str, Any]:
        states = self.states.get(JobName, ["SUCCEEDED"])
        state = states.pop(0) if len(states) > 1 else states[0]
        return {"JobRun": {"JobRunState": state, "ErrorMessage": "it broke"}}


@pytest.fixture
def aws(monkeypatch: pytest.MonkeyPatch) -> FakeAws:
    fake = FakeAws({"prod-load-sales": ["RUNNING", "SUCCEEDED"]})
    monkeypatch.setattr(deploy_loads.boto3, "client", lambda name: fake)
    monkeypatch.setattr(deploy_loads.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(deploy_loads.socket, "getaddrinfo", lambda host, port: [])
    return fake


def drop_command(plan: Path) -> list[str]:
    """The drop as CI runs it, with a zip."""
    package = plan.parent / "kpi_lakehouse.zip"
    package.touch()
    return ["drop", "--plan", str(plan), "--scripts-bucket", "scripts", "--zip", str(package)]


def test_the_drop_brings_its_own_code_and_the_arguments_its_script_needs(
    aws: FakeAws, tmp_path: Path
) -> None:
    """dev's bucket expires what an earlier deployment uploaded, and an older job doesn't know
    the drop, so nothing deployed before is relied on but the job's database arguments."""
    plan = write_plan(tmp_path, {"sales": (SALES, None)})
    assert deploy_loads.main(drop_command(plan)) == 0

    assert aws.uploads == [
        "s3://scripts/deploy/drop_table.py",
        "s3://scripts/deploy/kpi_lakehouse.zip",
    ]
    arguments = aws.started["prod-load-sales"]
    assert [arguments["--scriptLocation"], arguments["--extra-py-files"]] == aws.uploads
    own = SALES["default_arguments"] | arguments
    parsed = parse_drop_arguments([part for pair in own.items() for part in pair])
    assert (parsed.TABLE, parsed.CONTRACT, parsed.PROJECT) == ("sales", "sales", "kpi_lakehouse")
    assert (parsed.DB_SCHEMA, parsed.environment) == ("serving", "prod")


def test_a_failed_drop_stops_the_deployment(
    aws: FakeAws, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    aws.states["prod-load-sales"] = ["FAILED"]
    assert deploy_loads.main(drop_command(write_plan(tmp_path, {"sales": (SALES, None)}))) == 1
    output = capsys.readouterr().out
    assert "::error::serving.sales (load-sales, database shop on db): FAILED: it broke" in output
    assert "Nothing was deployed" in output


@pytest.mark.parametrize(
    ("answer", "code"), [(socket.EAI_NONAME, 0), (socket.EAI_AGAIN, 1)], ids=["gone", "no answer"]
)
def test_a_failed_drop_on_a_deleted_cluster_stops_nothing(
    aws: FakeAws,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    answer: int,
    code: int,
) -> None:
    """A name server that can't be reached doesn't mean the cluster is gone."""

    def look_up(host: str, port: None) -> None:
        assert host == "db"
        raise socket.gaierror(answer, "no such name")

    monkeypatch.setattr(deploy_loads.socket, "getaddrinfo", look_up)
    aws.states["prod-load-sales"] = ["FAILED"]
    plan = write_plan(tmp_path, {"sales": (SALES, None)})
    assert deploy_loads.main(drop_command(plan)) == code
    assert ("Its cluster no longer exists" in capsys.readouterr().out) == (code == 0)


def test_a_drop_in_dev_reads_the_watermark_the_dev_run_saved(aws: FakeAws, tmp_path: Path) -> None:
    """dev's loads run only in the dev run, which keeps their watermark in the job's seed folder."""
    in_dev = glue_job("sales", environment="dev")
    plan = write_plan(tmp_path, {"sales": (in_dev, None)})
    assert deploy_loads.main(drop_command(plan)) == 0
    load = dev_run.Load("sales_job", "sales", "sales", "serving")
    expected = dev_run.load_arguments(load, "s3://scripts/seed/sales_job")
    assert aws.started["dev-load-sales"]["--STATE_PATH"] == expected["--STATE_PATH"]

    assert deploy_loads.main(drop_command(write_plan(tmp_path, {"sales": (SALES, None)}))) == 0
    assert "--STATE_PATH" not in aws.started["prod-load-sales"]


def test_a_drop_waits_for_a_run_of_the_load_that_is_still_going(
    aws: FakeAws, tmp_path: Path
) -> None:
    aws.busy = 3
    assert deploy_loads.main(drop_command(write_plan(tmp_path, {"sales": (SALES, None)}))) == 0
    aws.busy = deploy_loads.START_ATTEMPTS
    with pytest.raises(SystemExit, match="prod-load-sales is still running"):
        deploy_loads.main(drop_command(write_plan(tmp_path, {"sales": (SALES, None)})))


def start_command(plan: Path) -> list[str]:
    """The start as CI runs it."""
    return ["start", "--plan", str(plan), "--scripts-bucket", "scripts"]


MOVED = glue_job("sales", schema="reporting")
MARK = "deploy/loads_to_start/sales"


def test_a_moved_load_is_started_as_it_is_deployed(aws: FakeAws, tmp_path: Path) -> None:
    plan = write_plan(tmp_path, {"sales": (SALES, MOVED)})
    assert deploy_loads.main(start_command(plan)) == 0
    assert aws.started == {"prod-load-sales": {}}
    assert aws.uploads == []


def test_a_deployment_run_again_starts_the_load_a_stopped_one_moved(
    aws: FakeAws, tmp_path: Path
) -> None:
    """Terraform has moved the load by then, so the second plan shows no move."""
    assert deploy_loads.main(drop_command(write_plan(tmp_path, {"sales": (SALES, MOVED)}))) == 0
    assert aws.marks == {MARK: b"1"}
    aws.started.clear()

    again = write_plan(tmp_path, {"sales": (MOVED, MOVED), "other": (glue_job("other"),) * 2})
    aws.states["prod-load-sales"] = ["FAILED"]
    assert deploy_loads.main(start_command(again)) == 1
    assert aws.marks == {MARK: b"1"}
    aws.states["prod-load-sales"] = ["SUCCEEDED"]
    assert deploy_loads.main(start_command(again)) == 0

    assert aws.started == {"prod-load-sales": {}}
    assert aws.marks == {MARK: b""}
    aws.started.clear()
    assert deploy_loads.main(start_command(again)) == 0
    assert aws.started == {}


def test_a_marked_load_that_is_gone_since_is_started_no_more(aws: FakeAws, tmp_path: Path) -> None:
    aws.marks[MARK] = b"1"
    assert deploy_loads.main(start_command(write_plan(tmp_path, {}))) == 0
    assert (aws.started, aws.marks) == ({}, {MARK: b""})


@pytest.mark.parametrize(
    ("after", "expected"),
    [
        (SALES, "drop=false\n"),
        (None, "drop=true\n"),
        (glue_job("sales", schema="reporting"), "drop=true\n"),
    ],
)
def test_find_tells_the_later_steps_what_there_is_to_do_without_calling_aws(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, after: Any, expected: str
) -> None:
    monkeypatch.delattr(deploy_loads.boto3, "client")
    monkeypatch.setenv("GITHUB_OUTPUT", str(tmp_path / "output"))
    plan = write_plan(tmp_path, {"sales": (SALES, after)})
    assert deploy_loads.main(["find", "--plan", str(plan)]) == 0
    assert (tmp_path / "output").read_text(encoding="utf-8") == expected


@pytest.mark.parametrize("command", [["drop", "--scripts-bucket", "scripts"], ["start"]])
def test_the_drop_needs_its_zip_and_both_need_the_bucket(
    tmp_path: Path, command: list[str]
) -> None:
    with pytest.raises(SystemExit):
        deploy_loads.main([*command, "--plan", str(tmp_path / "plan.json")])


def test_the_plan_is_read_as_modules_load_writes_it() -> None:
    """The address and arguments the script reads are the module's own."""
    module = (deploy_loads.ROOT / "infra/terraform/modules/load/main.tf").read_text("utf-8")
    assert 'resource "aws_glue_job" "load" {' in module
    assert "/_load_state/${each.value.dataset}.json" in module
    for name in ("--DB_HOST", "--DB_NAME", "--DB_SCHEMA", "--STATE_PATH", "--PROJECT"):
        assert f'"{name}"' in module
