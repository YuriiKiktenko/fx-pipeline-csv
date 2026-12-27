# AGENTS.md

Shared instructions for AI coding agents working in this repository.

## Project
Batch data pipeline that loads daily ECB FX rates into BigQuery.
Airflow ingests the full-history ZIP, stores it in GCS, loads
and validates the data, and runs dbt to build marts for BI.

- `README.md` - overview, setup and usage
- `docs/design.md` - design and implementation reasoning
- `airflow/dags/fx_csv.py` - DAG and run type logic
- `airflow/dags/fx_csv_lib/` - pipeline steps; settings in `config.py`
- `dbt/fx_dbt/` - staging and mart models

## Local context

If `.private/status.md` exists, read it before starting
work and follow its instructions.

Otherwise, continue using the public documentation.

Never publish private workspace data.

## Development rules
- Keep changes small and limited to the task.
- Preserve existing user changes, including uncommitted and untracked
  files. Do not stash, reset, clean or overwrite them without approval.
- Code and configuration define the actual behavior; `docs/design.md`
  explains the reasoning. If they disagree, report it.
- Separate confirmed facts from assumptions. Report what was not tested.

## Documentation
- Keep each fact in one place and link to it instead of copying it.
- Update `README.md` or `docs/design.md` when setup or behavior changes.

## Security
- Never read, print or copy `.env`, `.env.local`, `.env.docker`,
  `secrets/` or other credentials. `*.example` files are allowed.

## Operations that require approval
Get explicit approval before each of these:
- commit, push, merge or history changes;
- deployment, including `deploy.sh` and `bootstrap_local.sh`;
- DAG runs, backfills and `dbt` commands that write data;
- any change to BigQuery, GCS, IAM or server configuration.

A push to `main` deploys to production.
