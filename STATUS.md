# Status

Current state only; history is in git and the PRs. Update this file in the same PR as the
work it describes.

_Updated 2026-12-13._

## Now

- Round 3 of `docs/toolkit-expansion.md` is done (E35–E55). CI hardening done: #9, #12,
  #13, #19, #21, #22, #23.
- Round 4 (E56–E74, P10–P14) in progress: E56 done.
- duckdb 2.0 in dbt and dagster together (a file 2.0 creates is unreadable by 1.x);
  file-export and release-diff via Dependabot #289, #291. dlt stays on 1.4.4 (via
  `dlt[duckdb]`) and writes only its own pipeline files.
- Python is pinned per tool (`.python-version`, 3.13). `just pins` and CI fail on a tool
  without a pin or a Dockerfile or workflow that differs; `python-next.yml` runs each
  tool's tests on the next minor weekly. Known lag: every tool's `requires-python`
  floor (3.11) is untested.
- Airflow is on 3.4 (#430): DAGs use `airflow.sdk` imports, the image is
  `apache/airflow:3.4.0-python3.13` (no pin exemption left), and the compose stack runs
  api-server, scheduler and dag-processor from the built image.
- CI's Terraform is pinned after HashiCorp's CI breach (HCSEC-2026-64, 2026-12-05):
  `hashicorp/setup-terraform` by commit (v4.0.1) and the CLI at 1.17.3
  (`TERRAFORM_VERSION` in `ci.yml`, raised by hand). Both predate the breach.
  Dependabot is on hold for them (`HOLD (HCSEC-2026-64)` in `dependabot.yml`): no
  version-update PRs for the `terraform` entry or for `hashicorp/*` Actions, so
  `lab roll chores` has none to merge. Lift both when HashiCorp closes the bulletin.

## Next

1. Round 4 in its work order: E57 (Airbyte assets from `AirbyteWorkspace`), then
   E58–E59, E60–E70, E71–E74.
2. CI hardening #14 (broaden Terraform validation), then #24, #15; #10 and #11 wait on
   the `ANTHROPIC_API_KEY` decision (`docs/ci-cd-hardening.md`).
3. Lock refresh: `uv lock --upgrade` per tool to clear the advisories the daily audit
   reports (`python3 .github/scripts/security_audit.py --out x.md`; 495 rows across 7
   tools on 2026-10-30, certifi cleared). Lock with a current uv: Homebrew's 0.10.3
   rewrites markers that CI's uv does not.
4. Airflow/Prefect parity, lower priority than Dagster: port the round-3 Dagster
   patterns that apply (per-deployment schedule times, SQS sensor, warehouse backup)
   so they don't fall far behind. Dagster stays the reference.

## Open decisions

- Dependabot grouping (`.github/dependabot.yml`): the grouped PR title format is
  undocumented. After the first weekly run, check the titles against `lab roll chores`
  (light-labs `_TITLE`), which reads `from X to Y in /dir`; unparsed titles are tiered
  `major`.
- `DEPS_PR_TOKEN` secret, or allow Actions to create PRs, so the compile gate opens PRs
  instead of issues (#19).
- `ANTHROPIC_API_KEY` secret for Claude PR review (#10) and scheduled reviews (#11); both
  skip cleanly without it.
- Lifting the HCSEC-2026-64 hold: nothing watches the bulletin, and nothing tracks
  `TERRAFORM_VERSION` afterwards (Dependabot does not read it). Not decided: who checks
  the bulletin, and what proposes CLI bumps once the hold is off.

## Blocked on

Nothing.
