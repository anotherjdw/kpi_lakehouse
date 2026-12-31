# Deployment

## Project Setup

```bash
make install          # .venv from python3.11, pip install -e ".[dev]" into it, then pre-commit install
make test             # full suite
make check            # lint + typecheck + test
```

Glue 5.0 runs Python 3.11, so `make install` builds `.venv` with
`python3.11`, which must be on your `PATH`, and every other target runs the tools in
`.venv/bin`. To run a tool yourself, activate it first: `source .venv/bin/activate`.

`make install` also installs the pre-commit hooks into `.git/hooks/`, so every `git commit` runs
ruff, ruff format, mypy and the YAML check, as CI's `quality` job does. The hooks find `ruff`,
`mypy` and `python` on your `PATH`, so commit from a shell where `.venv` is active. In a folder that isn't a git
repository yet, it says so instead: run `git init`, then `.venv/bin/pre-commit install`. When a
hook rewrites a file (ruff format wraps a long line, for example), the commit stops; `git add`
the file and commit again. If it is a file the YAML check covers, run
`engineering-automation modify run .` before that `git add`. The YAML check runs on every `git commit`, so "Executable `python` not found" means
`.venv` isn't active.

### The YAML check

The YAML check refuses a commit when a job spec, a contract or a settings file was changed and
the files that follow from it weren't, or the other way round. Those files are each job's code,
test data and tests, the extracts' and loads' entry scripts, the StructType module, and the
parts of `main.tf` between the `AMEND` markers. The check only reads files; it never runs
`modify`.

After a change to any of them:

1. Run `engineering-automation modify run .` on your branch. It brings the functions, the test data and
   Terraform in line with the YAML, and records every file for the check once nothing failed.
2. If the test data changed, review it and set the job's `review:` value (`make review JOB=<job>`).
3. `git add` your files and `revisions/yaml-check.json`, then commit.

When you undo a change to the YAML, run `modify run` again: Terraform may hold the change already.

It also refuses a contract it can't read, an unfilled skeleton included, a contract that differs
from its StructType, and five changes to the columns of a loaded output (see the README's
"Changing the columns of a loaded output"). `modify run` refuses four of those five before it changes
anything; no command accepts a contract with the fifth, an optional column in a loaded output's key.

- **After merging `main` into a branch,** run `engineering-automation modify run .` once the merge is committed,
  then commit what it changes. When both branches recorded something, Git always reports a conflict in
  `revisions/yaml-check.json`, since the record holds a checksum over itself: each side was in line on its
  own, but nothing has compared the two together. Take `main`'s whole file
  (`git checkout origin/main -- revisions/yaml-check.json`), which holds the columns a loaded output has in
  `prod`; the check refuses one put together from both sides. GitHub's "Update branch" button can't resolve
  that conflict, so merge on your machine. While a merge is being committed, the check doesn't compare the
  files with the record, because `modify run` can compare the branch with `main` only afterwards. It still refuses a file it can't read and a
  forbidden column change, and `quality` refuses the pull request until the record is right.
- **While rebasing onto `main`,** take `main`'s whole file with the same command. Git
  runs no hook in a rebase, so run `engineering-automation modify run .` once the rebase is done, and commit what it changes.
- **After `git revert`, or a merge Git completes without conflicts,** Git has run no hook either. Run
  `python -m scripts.yaml_check` yourself, or the pull request's `quality` check is the first to tell you.
  If you reverted a pull request that added a column to a loaded output, run
  `engineering-automation modify run .` and commit the record: dates loaded in between still hold that
  column, so it has to stay recorded, as removed.
- **To commit only part of your work,** stash the rest first (`git add` the part, then
  `git stash -k -u`), then run `engineering-automation modify run .`. It records the files as they are on
  disk, unstaged edits and new files included, while the check looks at what is being committed.
- **In a Git worktree,** run `make install` there first. Otherwise the check reads the load's rule
  from the checkout `.venv` was made in.
- **To save unfinished work,** `SKIP=yaml-check git commit` leaves this one check out. The pull
  request's `quality` check still refuses it, so it can't be merged.

### Tests

Individual test tiers, one folder each: `make test-unit` (`tests/unit`), `make test-integration`
(`tests/integration`), `make test-e2e` (`tests/end_to_end`). Every test runs on a local Spark
session, so Java must be installed.

Copy `.env.example` to `.env` and fill in the values before running anything that touches
AWS.

## Deployment Setup

CI/CD runs from `.github/workflows/ci.yml`; its header describes every job. No change reaches `prod` before it has
run in `dev`:

- **On a pull request into `main`:** `quality` (the pre-commit hooks, ruff, mypy and the tests) and `terraform` (format
  and validation) run without AWS. `plan` then posts a read-only plan of `prod` as a comment. Last, `dev-run` applies the
  Terraform to `dev`, uploads the code zip and the job, extract and load scripts, and runs every job once on its reviewed
  input rows. It starts the load of each output that has a `destination` as soon as that output's job has succeeded, and
  posts one table with every result. It is skipped, and passes, when the pull request changes only files nothing in `dev`
  uses, such as documents.
- **On the merge:** `tree-check` makes sure `main` holds exactly the files whose `dev-run` passed. Then `prod` waits for
  your approval in the `prod` GitHub Environment, plans, applies, uploads the code and activates the cost allocation tags.

`make plan ENV=dev` shows a plan from your machine. For `ENV=prod`, first set `TF_VAR_alert_email` and
`TF_VAR_cost_alert_email` to the values of the repository secrets `ALERT_EMAIL` and `COST_ALERT_EMAIL`, each a JSON
list; Terraform asks for them otherwise. `python -m scripts.dev_run --dry-run` shows each job's and
each load's run arguments without calling AWS.

The loads stand in three places: the YAML files, `main.tf` between its `AMEND:LOADS` markers, and the entry scripts in
`loads/`. When a load, its server or any of a server's settings differs between them, a test in `quality` fails and shows
the difference; `dev-run` compares the loads with what Terraform applied once more, and starts nothing when they differ.
Run `engineering-automation modify run .` on the branch, then commit and push.

**One-time setup (admin), before the first push:** the jobs that assume an AWS role fail until this setup is complete.

Follow every step of "One-time setup" in `infra/terraform/bootstrap/README.md`, in order.
It is the only complete version of these instructions; it covers:

- creating the GitHub repository and connecting this project to it, without pushing;
- making sure the Terraform state bucket exists;
- applying the bootstrap Terraform root as an admin, once per environment, which creates the GitHub OIDC
  provider and each environment's three CI/CD roles (if your AWS account already has a GitHub OIDC
  provider, import it first, as its "Notes" section describes), and writes the repository's CI settings: the `dev` and
  `prod` Environments, the role ARNs, the region and `main`'s rules;
- adding the repository secrets `ALERT_EMAIL` and `COST_ALERT_EMAIL`, the only settings made by hand;
- the first push.

### When a loaded table goes or moves

Take the `destination` out of a contract, delete its job, or remove an environment's entry from
`destination_servers.yaml`, and the table goes with the next deployment, in `dev` in the pull request's
`dev-run` and in `prod` after the merge. Before Terraform deletes the load, CI runs `runtime/drop_table.py`
through the load's own Glue job (`scripts/deploy_loads.py`). The views built on the table go with it. If the
drop fails, nothing is deployed; once the cause is gone, run the job again. A failed drop stops nothing where no
table can be: in a place no load ever finished in, or on a cluster that no longer exists. A run the ETL job starts
between the drop and the deployment ends without building the table again. If a deployment is given up after the
drop, the table comes back with the first load run more than an hour later.

Point a server at another schema, database or cluster, and the old table is dropped in the same way. Right
after the deployment, CI starts the load once, which fills the table in its new place; a deployment that stops
in between leaves that to the next one. Meanwhile, readers find the table in neither place. `dev-run` starts
every load anyway. Before the merge, apply the bootstrap for a new cluster or login, as for a new load. It keeps
the way into the old place open while that is deployed, and closes it with the next apply after the move.
Give an output another table name, and the new table starts empty: the output is written to a new folder from then on, so run its job for the earlier dates to bring them back.

### Filling a table again

A load notices most reasons to build its table again: changed columns, a missing table, another place. It
can't notice a change made in the database itself, such as rows edited by hand or a restored backup. For
that, start the load's Glue job once with the argument `--REBUILD true`: it fills the table from every date
folder. A schema belongs to one project and environment, which its comment names; another project's load
refuses it, since each would drop the other's tables.
