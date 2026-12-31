# Architecture Overview

A short map of the project. Setup commands are in the
[README](../README.md); step-by-step reasoning is in the
[design document](design.md).

Status labels: **Implemented** - present in the code; **Planned** - not
built yet; **Unverified** - code exists, but a full successful run has not
been confirmed.

## Purpose

A daily batch pipeline that loads ECB foreign exchange reference rates into
BigQuery and builds marts for BI. The provider publishes one ZIP with the
entire rate history, so the pipeline manages whole-file snapshots first and
then loads individual business dates.

## System overview

```text
 DEVELOPER WORKSTATION (Linux or WSL2)
 +---------------------------------------------------------+
 | VS Code + Python (.venv)    Docker: local Airflow stack |
 | gcloud / bq: provisioning scripts                       |
 +---------------------------------------------------------+
      | git push                        | pipeline runs, provisioning
      v                                 v
 GitHub (main)                   GOOGLE CLOUD: development project
      v                          (own key, see below)
 GitHub Actions                  +---------------------------+
      | SSH: deploy.sh           | GCS raw bucket | BigQuery |
      v                          +---------------------------+
 PRODUCTION VPS (Docker Compose)
 +---------------------------+   GOOGLE CLOUD: production project
 | Airflow: pipeline + dbt   |   +---------------------------+
 | PostgreSQL: Airflow state |-->| GCS raw bucket | BigQuery |
 | Redis: task queue         |   +---------------------------+
 +---------------------------+
```

The local Docker stack has the same components as the VPS.

Local runs use a separate development project with its own service account.
The limits of this separation are described in
[Configuration and authentication](#configuration-and-authentication).

## Data flow

```text
ECB full-history ZIP
  |
  |  PHASE A: snapshot level, keyed by hash_id (SHA-256 of the ZIP)
  v
GCS: zip/hash_id=.../                  ingest_zip_snapshot
  v
GCS: csv/hash_id=.../                  extract_csv_from_zip
  v
fx_raw_snapshots.fxsnap_*              load_raw_from_csv   (wide, text)
  v
fx_raw.fx_raw_long                     build_long_raw      (long, text)
  v
fx_stage.fx_stage_long                 build_long_stage    (typed, validated)
  |
  |  PHASE B: date level, one rate_date per run
  v
fx_core.fx_core_daily                  merge_daily_rates
  |-- detect_late_data    -> fx_meta.fx_late_data_diff
  |-- check_data_quality  -> a failure stops the run before dbt
  v
fx_dbt: staging models -> marts        dbt build
  v
Looker Studio                          (Planned)
```

- **Phase A** turns the provider file into one typed full-history table.
  Snapshot artifacts that already exist are reused.
- **Phase B** loads a single business date from that table into core and checks
  it. Only scheduled and manual runs then refresh the marts; backfills stop
  before dbt.
- `fx_meta` also holds the ingestion log and per-date load metadata.

The DAG is [`fx_csv.py`](../airflow/dags/fx_csv.py), the steps are in
[`fx_csv_lib/`](../airflow/dags/fx_csv_lib/), and the models are in
[`dbt/fx_dbt/`](../dbt/fx_dbt/).

## Run types

| | Scheduled | Manual | Backfill |
|---|---|---|---|
| Trigger | daily, 00:00 UTC | user | user, date range |
| `rate_date` | start of the data interval (previous day) | `rate_date` in the run config | start of each data interval |
| Snapshot | downloads the current ZIP | latest logged snapshot* | latest logged snapshot* |
| Late-data check | yes | no | no |
| dbt | yes | yes | no |

\* Downloads the ZIP only if the log has no usable snapshot.

After a backfill, one manual run refreshes the marts.

## Execution modes

| | Direct Python | Local Docker | Production VPS |
|---|---|---|---|
| Purpose | debug one step | run the whole DAG | scheduled operation |
| Runs | a step module through its `__main__` block | Airflow stack in Docker Compose | the same Compose stack |
| Stack started or updated by | not needed | `./deploy.sh --local` | push to `main` |
| Pipeline started by | VS Code or terminal | Airflow: schedule or user | Airflow: schedule or user |
| Dependencies | `.venv` with `requirements.txt` | `Dockerfile`, `requirements-docker.txt` | same as Local Docker |
| Project settings | `.env.local` | `.env.docker` | `.env.docker` on the server |

**Direct Python** uses a local virtual environment in `.venv`. It does not
include Airflow, so it runs and debugs individual steps, not the DAG.

- **Terminal:** `source activate.sh` activates `.venv`, loads `.env.local` and
  sets `PYTHONPATH`, `DBT_PROFILES_DIR` and the key path. It checks the
  configuration first, including that the key belongs to `GC_PROJECT_ID`.
- **VS Code:** the "Python Debugger: Current File" configuration in
  `.vscode/launch.json` runs the open step module and sets the same variables.
  It does not use `activate.sh`, so these checks do not apply to F5.
- Most `__main__` blocks contain fixed sample hashes or dates that must be
  adjusted.
- This is not a dry run: steps work with the configured GCS bucket and
  BigQuery datasets, and most of them write data.

## Configuration and authentication

| Item | Role |
|---|---|
| `.env.local`, `.env.docker` | `GC_PROJECT_ID` and `FX_ZIP_URL` |
| `.env` | Compose settings: `AIRFLOW_UID`, Postgres, Fernet key |
| `secrets/service-account.json` | Google Cloud key used by the pipeline and dbt |
| `fx_csv_lib/config.py` | dataset names, required currencies, holidays, thresholds |
| `dbt/profiles.yml` | dbt connection, built from environment variables |

Env files and keys are ignored by Git; only `*.example` files are committed.

There are two separate identities. The pipeline uses the service account key
through `GOOGLE_APPLICATION_CREDENTIALS`. The provisioning scripts use the
developer's `gcloud` login to create resources.

**Environment separation** depends on two independent settings:

- **Target:** `GC_PROJECT_ID` determines which resources are used. Dataset
  names are the same everywhere, and the bucket name is derived from the
  project ID.
- **Access:** the credentials and their IAM roles determine whether the
  pipeline may read or write those resources.

The development service account gets roles only in the development project and
on its bucket. Reading production BigQuery and GCS data with it was tested and
denied; write access was not tested.

The provisioning scripts and `activate.sh` check that the key belongs to
`GC_PROJECT_ID`. The pipeline code, F5 and the containers do not. All modes
expect the key at the same path, so one checkout holds one key at a time: do
not put a production key into a development checkout.

## Provisioning

`bootstrap_local.sh` sets up or repairs a development environment. It creates
`.env` and runs these scripts in order; each can also be run separately:

| Script | Creates |
|---|---|
| `scripts/check_prereqs.sh` | nothing; checks tools and login |
| `scripts/create_gcp_project.sh` | Google Cloud project, billing link, `.env.local`, `.env.docker` |
| `scripts/setup_gcs_raw_bucket.sh` | raw bucket |
| `scripts/setup_local_service_account.sh` | service account, roles, key |
| `scripts/setup_bq_schema.sh` | datasets, core and metadata tables |
| `deploy.sh --local` | running Airflow stack |

- **Target:** `GC_PROJECT_ID` from the env files, which must agree. The shell
  environment and the global `gcloud` project are ignored. Projects without the
  label `environment=dev` are refused.
- **Creation is explicit:** only `--create-project` creates a project. The ID is
  saved first, so a rerun continues with the same project. If
  `scripts/create_gcp_project.sh` is run separately, it creates a project unless
  `--existing` is given.
- **Reruns are safe:** existing files and resources are kept. A resource with a
  different definition is an error and is not changed.
- **`--check`** reports the state of the configuration and cloud resources
  without changing them. It does not check the running Docker stack.
- The `.venv` for Direct Python is a separate step, see the README.

**Status:** verified on real infrastructure in December 2026:

- setup of an existing project (Ubuntu in WSL2);
- setup with a new project on a clean Linux Mint 22.1 machine by following the
  README, up to a successful scheduled DAG run, Direct Python and F5;
- continuing with the same project after the Cloud Billing API had interrupted
  the setup twice, and a rerun on a finished environment.

Not verified: the installation steps for a clean Windows machine. The
[offline tests](../tests/provisioning/README.md) cover a number of other failure
scenarios, but failures were not tested comprehensively on real infrastructure.
Production provisioning is not described in this repository.

The DAG creates the snapshot, raw and stage tables itself, and dbt creates its
models. Core and metadata tables must exist beforehand.

## CI/CD and production

```text
push to main -> GitHub Actions -> SSH to the VPS -> deploy.sh --no-init
  -> git reset --hard origin/main -> build image -> dbt deps
  -> docker compose up -d
```

- **A push deploys code; it does not run the DAG.** Airflow starts the
  pipeline on its schedule or when a user triggers it.
- The [workflow](../.github/workflows/deploy.yml) runs on every push to
  `main`, including documentation changes. It uses four repository secrets:
  `VPS_HOST`, `VPS_USER`, `VPS_SSH_KEY`, `VPS_PROJECT_DIR`.
- The workflow does not require Google Cloud credentials. The pipeline uses the
  key stored on the server.
- `--no-init` skips Airflow initialization, including database migrations. The
  first start and Airflow upgrades need a run without it.
- `deploy.sh` without `--local` discards uncommitted changes to tracked files.
  Do not use it that way on a development machine.
- A successful workflow means that the deployment commands finished. It does
  not test the code or check the health of the DAG.

## Key decisions

Reasons are taken from the [design document](design.md).

| Decision | Reason |
|---|---|
| Identify snapshots by content hash | Detect unchanged files and make retries safe |
| Separate Phase A from Phase B | Repeat heavy file processing only for a new snapshot |
| Load raw data as text, type it in stage | Preserve the source; handle bad values in one place |
| Build stage as a candidate, then promote it | Replace the table only after validation passes |
| Replace a whole day in core with delete and insert in one job | Safe reruns without duplicates or partial updates |
| Check late data only on scheduled runs | Avoid redundant and noisy diffs |
| Skip dbt on backfill | Avoid rebuilding the marts for every date |

## Status

| Area | Status |
|---|---|
| Phase A, Phase B, dbt models and tests | Implemented, runs in production |
| Deployment on push to `main` | Implemented, used in production |
| Late-data detection | Implemented; differences are logged, not applied to core |
| Local bootstrap, new or existing project | Implemented, verified on Linux Mint and in WSL2 (see [Provisioning](#provisioning)) |
| README installation steps on a clean Windows machine | Unverified |
| Looker Studio reports | Planned |
| Tests in CI, failure notifications | Not implemented |
