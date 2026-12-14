# Data Engineering Composable Toolkit

## Project Structure

This is a composable collection of data engineering tools organized by role:
- `extract_load/` — EL tools (Airbyte, dlt)
- `orchestration/` — Orchestrators (Dagster, Airflow, Prefect, Temporal)
- `transformation/` — Transform tools (dbt)
- `delivery/` — Outbound delivery tools (file-export)
- `tooling/` — Developer-side tools a project adopts alongside a stack: git hooks, review, dataset diffs (see `tooling/_template/README.md`)
- `stacks/` — Pre-assembled combinations (airbyte-dagster-dbt, dlt-dagster-dbt, dlt-temporal-dbt)
- `infrastructure/` — Shared Docker/Terraform. `terraform/modules/snowflake_rbac/` is the Snowflake role/grant module (read its README for the future-grant precedence rule); `terraform/snowflake/` uses it
- `docs/` — Architecture patterns, tool comparison matrices, `patterns/` write-ups, `adr/` (architecture decision records: read before reversing a structural choice; supersede, never edit), and the two roadmaps
- `migrations/` — One file per PR that changes physical state promotion does not carry (seed reloads, rebuilds, backfills, manual DDL), from `migrations/_template.md`; see `docs/patterns/state-migrations.md`
- `archive/` — Previous experiments (reference only, not maintained)

## Conventions

- **Python**: pinned to 3.13 by each tool's `.python-version` (supported floor 3.11, `requires-python`); dependencies managed via `pyproject.toml` (no requirements.txt)
- **Package manager**: `uv` for all Python operations (`uv run`, `uv pip install`)
- **Task runner**: `just` (Justfile at root, per-tool `mod.just` files)
- **Linting**: `ruff` for Python, `sqlfluff` for SQL (Snowflake dialect)
- **Testing**: `pytest` for all Python tools, `terraform test` for Terraform. dbt: pytest drives dbt in-process, plus `dbt build` of the seeds, then of everything else, on `seeds/example_raw/` fixtures — see `transformation/dbt/CLAUDE.md`
- **Each tool is independent**: own pyproject.toml, own Dockerfile, own README, own tests

## Key Patterns

- **Dagster** is the reference implementation — fully built with assets, sensors, schedules, resources, checks
- **Airflow** and **Prefect** mirror Dagster's feature set: Airbyte sync, dbt build, S3 sensor, daily schedule, freshness checks
- **dbt macros** follow naming: `overrides/` for built-in overrides, `utils/` for helpers, `staging/` for staging-specific, `validation/` for the validation framework
- **dbt environment is `DBT_ENV`**, not the target: the target picks a warehouse, `dbt_env` picks dev/prod behaviour
- **Environment variables** are used for all secrets — never hardcoded
- Resources use `EnvVar()` (Dagster), `Variable.get()` (Airflow), or `Block.load()` (Prefect)

## Common Commands

```bash
just test              # Run all test suites
just lint              # Lint all code
just fmt               # Format all code (rewrites files)
just fmt-check         # Verify formatting without rewriting
just check             # hooks, check-wiring, lint, fmt-check, test -- run this before pushing (~6 min)
just check-wiring      # Every tool wired into justfile, ci.yml, dependabot, README, pre-commit
just pins              # Every tool has a .python-version; Dockerfiles and CI agree with it
uvx pre-commit install # once per clone: run the root .pre-commit-config.yaml on every commit (same checks as CI)
just dagster::test     # Run Dagster tests only (parses the dbt project first)
just airflow::test     # Run Airflow tests only
just dbt::test         # pytest + dbt build (seeds first) on the example fixtures
just dbt::lint         # Lint dbt SQL
```

## CI/CD

GitHub Actions with cross-paradigm impact detection:
- dbt changes trigger dagster + airflow + prefect tests
- airbyte changes trigger orchestrator tests
- Tool-specific changes trigger only that tool's tests
- The dbt job builds the full example project (models, data tests, unit test) on duckdb
- `test-terraform-snowflake` runs fmt/validate/test (mocked provider) on the Snowflake RBAC module and its root config
- `secrets` runs gitleaks (`.gitleaks.toml`: defaults + literal warehouse passwords) over the full history on every PR; it is unconditional and cannot be skipped locally
- `hooks` runs the root `.pre-commit-config.yaml` on every file (hygiene, terraform fmt, sensitive-scan) and fails if a hook rewrote anything; per-tool lint hooks are skipped there because the lint jobs run the same commands
- `dbt-compile-gate.yml` (push to main): parses + compiles the whole dbt project after every merge and keeps one `ci-alarm` issue open while main does not compile. Two green PRs can still break main together; this is the alarm
- `dbt-deprecations.yml` (weekly): `dbt parse --show-all-deprecations` grouped by type and file (`.github/scripts/dbt_deprecations.py`) into one `dbt-deprecations` issue
- `dbt-deps-update.yml` (weekly): `dbt deps --upgrade` within the upper bounds in `packages.yml` (every package is bounded; raise a bound in its own PR). Opens one PR with a `DEPS_PR_TOKEN` secret, otherwise a tracker issue
- `terraform-version-update.yml` (weekly): proposes the newest stable Terraform CLI at least 14 days old for `.terraform-version`, the exact version `ci.yml` installs (`.github/scripts/terraform_pin.py`). Nothing is proposed while `dependabot.yml` carries a `HOLD (<id>)` comment. One PR with `DEPS_PR_TOKEN`, otherwise a tracker issue
- `security-audit.yml` (daily, report-only): `pip-audit` of every tool's `uv.lock`; one `security` issue kept open while anything is vulnerable, via the shared living-issue helper `.github/scripts/tracker_issue.py`
- `delete-merged-branches.yml` (on merge): retargets open PRs stacked on the merged branch to its base, then deletes the branch; any failure before the delete keeps it. **Merge without `--delete-branch`**, or the client-side delete closes the stack first
- `labeler.yml` (`pull_request_target`, never checks out PR code): additive labels from changed paths (`.github/labeler.yml`) and the title prefix (`feat`/`fix`/`docs`/`ci`); creates missing labels first, including stale.yml's `EXEMPT` list (`.github/scripts/pr_labels.py`)
- `pr-title.yml` (`pull_request_target`, advisory): Conventional-Commit title check; a bad title gets one sticky comment, deleted once fixed. The check never fails
- `stale.yml` (daily): stale at 60 idle days, closed 14 later; drafts and the `EXEMPT` labels are skipped. A manual run is a dry run by default
- `wiring` (`.github/scripts/check_wiring.py`) fails when a tool is missing from any shared surface, or a workflow's `--label` is missing from stale.yml's `EXEMPT` (a new tracker label goes in both)
- `CI Success` fans in every job and is the only required check (no-bypass ruleset). **Add every new job to its `needs`** — it fails if the list drifts

## Adding a New Tool

Use the `add-tool` skill in `.claude/skills/` — it does all of this and verifies it.

`<role>/_template/` is a **specification README** stating what a tool of that
role must provide. It is not a code skeleton; there is nothing to copy.

1. Read `<role>/_template/README.md` for the role's requirements
2. Create `<role>/<tool-name>/` with pyproject.toml, `.python-version`, uv.lock,
   README.md, CLAUDE.md, `mod.just`, and `tests/` — model it on `extract_load/dlt/`
3. Wire into the root `justfile`: the `mod` import and the aggregate recipes
4. Wire into `.github/workflows/ci.yml`: paths-filter entry, `test-<tool>` job,
   `lint` matrix row, `lockfiles` job list
5. Add the directory to the shared `package-ecosystem: uv` entry in `.github/dependabot.yml` (not `pip` —
   `pip` leaves `uv.lock` untouched and the `lockfiles` job will fail)
6. Update the root README tool table, add a `lint-<tool>` hook to the root `.pre-commit-config.yaml` (and to the `SKIP` list of ci.yml's `hooks` job), and a `<tool>` entry to `.github/labeler.yml`
7. Verify: `just --list`, `just check-wiring`, `just <tool>::test`, `uv lock --check`

## Claude Hooks

`.claude/settings.json` (committed) registers `.claude/hooks/block-no-verify.py`
as a `PreToolUse` hook: an agent's `git commit/push --no-verify`, `commit -n`,
`core.hooksPath` override, or `LEFTHOOK=0` / `HUSKY=0` /
`PRE_COMMIT_ALLOW_NO_CONFIG=1` / `SKIP=... git commit` is denied. Text inside
quotes and heredocs is ignored, so commit messages may mention them. Tested by
`.github/scripts/test_block_no_verify.py`. Hooks load at session start.

## Claude Skills

`.claude/skills/` holds two families of skills.

**Toolkit skills** — for working **on** this repo:

- `add-tool` — add a new tool under a role and wire it into the justfile, CI,
  dependabot, and the README table
- `add-stack` — compose existing tools into a new `stacks/<name>/`
- `verify-tool` — run the local gauntlet CI does not cover (CI never goes
  through `just`)

**Stack skills** — for working **with** a stack after it has been copied into a
downstream project. These infer the tool root and never assume this repo's
layout:

- `dbt-model` — scaffold a staging/intermediate/mart model and its paired
  `.yml`, honouring the project's macros and sqlfluff rules
- `dbt-source` — declare a raw table in `_sources.yml` with tests, and generate
  the staging model in front of it
- `dagster-asset` — define an asset, walk the registration chain into
  `Definitions`, and add the resource keys it needs
- `dlt-pipeline` — scaffold a dlt source/resource/pipeline with an offline
  mocked test
- `data-profiling` — profile a raw table (nulls, whitespace, casing, distributions, outliers) with generic SQL via `dbt show`, and map findings to tests and cleaning
- `dbt-test` — establish and prove a model's grain, then write its uniqueness test, doc-block descriptions, and only the tests the data supports
- `backfill-runbook` — reprocess a date range: blast radius, retention check, backup, bounded batches with parity checks, write-up
- `run-stack` — bring a stack up locally and prove each hop, in the order that
  avoids the silent dbt-manifest failure

`.claude/skills/CLAUDE.md` states the rules for writing them — chiefly that
skills are *procedure* and `CLAUDE.md` files are *convention*, and that a skill
references conventions rather than restating them.

## Roadmaps

Two Claude Code–executable backlogs, same format:

- `docs/ci-cd-hardening.md` — CI/CD, supply chain, repo hygiene, and agent
  hooks: how **this repo** is checked.
- `docs/toolkit-expansion.md` — features the toolkit **ships**: dbt macros,
  Dagster patterns, Snowflake environment management, developer tools, and
  further stack skills.

If asked to harden CI, add agent skills/hooks, extend the toolkit, or "make
improvements," start with the relevant file: pick the highest-priority unchecked
task from its index, implement it, verify against its Acceptance criteria, and
tick the box. One task per PR.

Each task is self-contained — everything needed to do the work is in its file.
Toolkit content must stay company-agnostic: no company, client, business-domain,
or vendor-dataset names; use neutral examples (`orders`, `customers`).
