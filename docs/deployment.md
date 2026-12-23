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
the file and commit again. If it is a file the YAML check covers, run `make record-yaml` before
that `git add`. The YAML check runs on every commit, so "Executable `python` not found" means
`.venv` isn't active.

### The YAML check

The YAML check refuses a commit when a job spec, a contract or a settings file was changed and
the files that follow from it weren't, or the other way round. Those files are each job's code,
test data and tests, the extracts' and loads' entry scripts, the StructType module, and the
parts of `main.tf` between the `AMEND` markers. The check only reads files; it never runs
`modify`.

After a change to any of them:

1. Bring the YAML, the functions, the test data and Terraform in line with each other.
2. If the test data changed, review it and set the job's `review:` value (`make review JOB=<job>`).
3. Run `make record-yaml`. It lists every file it records. Read the list: it can't tell whether
   a function or a Terraform value matches the YAML, so each file on it is your word that it does.
4. `git add` your files and `revisions/yaml-check.json`, then commit.

It also refuses a contract it can't read, an unfilled skeleton included, a contract that differs
from its StructType, and five changes to the columns of a loaded output (see the README's
"Changing the columns of a loaded output"). `make record-yaml` refuses those too.

- **After merging `main` into a branch, or rebasing onto it,** record again when both changed the
  same file or the same part of `main.tf`. If Git reports a conflict in
  `revisions/yaml-check.json`, keep `main`'s side of it, since that holds the columns a loaded
  output has in `prod`. Remove Git's conflict lines, then run `make record-yaml`. In a merge,
  `git checkout --theirs revisions/yaml-check.json` keeps `main`'s side; in a rebase it is
  `--ours`. Git runs no hook in a rebase, so record before `git rebase --continue`.
- **To commit only part of your work,** stash the rest before you record (`git add` the part, then
  `git stash -k -u`). `make record-yaml` records the files as they are on disk, unstaged edits and
  new files included, while the check looks at what is being committed.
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

CI/CD runs from `.github/workflows/ci.yml`. Every push and pull request to the default
branch runs the quality gates, a credential-free `terraform validate`, and a read-only
`terraform plan` (posted as a comment on the PR). A push to the default branch additionally
runs `terraform apply` — gated behind the **`prod` GitHub Environment** — and
then uploads the shared code zip (`lib/kpi_lakehouse.zip`) and each job script to S3. Before the plan, CI also
builds the extract Lambda's zip with `scripts/build_lambda.sh`; `terraform apply` then uploads that zip to the scripts
bucket and updates the Lambda. Only the `plan`, `apply`, and `deploy` jobs assume an AWS role, each a different
least-privilege identity.

**One-time setup (admin), before the first push:** every push runs `ci.yml`, and its
`plan`, `apply` and `deploy` jobs fail until this setup is complete.

Follow every step of "One-time setup" in `infra/terraform/bootstrap/README.md`, in order.
It is the only complete version of these instructions; it covers:

- creating the GitHub repository and connecting this project to it, without pushing;
- making sure the Terraform state bucket exists;
- applying the bootstrap Terraform root as an admin, which creates the GitHub OIDC
  provider and the three CI/CD roles (if your AWS account already has a GitHub OIDC
  provider, import it first, as its "Notes" section describes);
- copying the three role ARNs into the repository's Actions secrets;
- creating the `prod` GitHub Environment with a *Required reviewers* rule;
- adding the `AWS_REGION` repository variable;
- the first push.
