# FX Pipeline (CSV Source): Airflow + GCS + BigQuery + dbt + Looker Studio

## Problem

The data provider exposes a **daily ZIP file** containing a **full historical CSV** with FX rates per date and currency.  
This file is updated once per day and must be ingested, validated, normalised, and stored in an analytics-friendly format.

The goals of this project are:
- automatically ingest the daily ZIP→CSV FX file from a remote endpoint,
- store the raw file in a data lake (GCS),
- transform the historical file into normalised BigQuery tables,
- update historical data when the provider republishes corrected values,
- ensure idempotent loading through MERGE strategies,
- expose a clean analytics layer for BI consumption in Looker Studio.

## Solution Overview

This repository implements an end-to-end batch data pipeline:

1. **Airflow ingestion DAG**
   - download ZIP file and validate its availability  
   - check if the new file differs from the previous version (skip re-processing if unchanged)  
   - store the raw ZIP in GCS (bronze), then extract CSV and load to a raw BigQuery table  
   - normalise the wide CSV into a long format (`rate_date`, `currency`, `rate`) via raw → staged long tables  
   - MERGE the daily slice into a core fact table (gold) using idempotent logic  
   - detect late data (compare provider snapshot vs core) and run post-merge data quality checks  
   - run `dbt build` to refresh staging and mart models  

2. **dbt transformation layer**
   - staging models (long and wide) reading from the core table  
   - dbt tests (schema, nulls, accepted values)  
   - marts for time series, percent change, quality and reporting

3. **Looker Studio (future reports)**
      Reports will be built in Looker Studio by connecting to the BigQuery dataset where dbt writes. 
   
   Planned reports: 
   - time series of FX rates per currency;
   - change over periods; 
   - volatility and range dashboards (rolling 7d and 30d min/max/avg); 
   - data quality monitoring (daily row and currency counts, missing-data and alert flags). 


## Design

**[Architecture overview](docs/architecture.md)** — Short map of the components, data flow, run types and environments.

**[Design document](docs/design.md)** — Detailed design and implementation reasoning for the pipeline. It covers the problem statement, decomposition into Phase A (snapshot management: ZIP ingest, CSV extract, raw load, full-history table) and Phase B (daily/backfill: MERGE, late-data detection, dbt, Looker Studio), plus step-by-step implementation notes with goals, potential problems, mitigations, and technical details for each step.

## Quickstart (Clone & Run)
This guide sets up a development environment with its own Google Cloud project. Supported systems: Linux, and Windows through WSL2. Recommended for Docker: 4 GB of memory, 2 CPUs and 10 GB of free disk space. This is a guideline, not a tested minimum.

### 1. Initial setup

**Windows only:** install WSL2 with Ubuntu. Run in PowerShell as administrator, restart if asked, and create a Linux user when Ubuntu starts:

```powershell
wsl --install -d Ubuntu-24.04
```

Run all commands below in the Ubuntu terminal.

**Both systems:** install Git, for example on Ubuntu or Linux Mint:

```bash
sudo apt update && sudo apt install git
```

### 2. Clone the repository

On Windows, clone into the Linux file system (for example `~/projects`), not under `/mnt/c`.

```bash
git clone https://github.com/YuriiKiktenko/fx-pipeline-csv.git
cd fx-pipeline-csv
```

### 3. Check prerequisites

```bash
./scripts/check_prereqs.sh
```

The report shows what is missing and what to do next. It installs and changes nothing. On a new system, `MISSING` and `SKIPPED` are expected.

### 4. Prepare the system

Follow **A** on Windows or **B** on Linux, then **C** on both. Skip what the report already shows as `OK`.

#### A. Windows / WSL2

Install [Docker Desktop](https://docs.docker.com/desktop/setup/install/windows-install/) in Windows, start it, and enable Ubuntu-24.04 in **Settings → Resources → WSL Integration**. It includes Docker Compose. Continue with **C**.

#### B. Native Linux

Install [Docker Engine](https://docs.docker.com/engine/install/) with the Compose plugin. On Linux Mint, follow the Ubuntu instructions. To run Docker without `sudo`, add your user to the `docker` group, then log out and log in again:

```bash
sudo usermod -aG docker "$USER"
```

> Members of the `docker` group effectively have root privileges on the machine. See the [Docker documentation](https://docs.docker.com/engine/install/linux-postinstall/).

Continue with **C**.

#### C. Common prerequisites

On Windows, install the command-line tools inside Ubuntu.

- Python 3 (`python3`)
- [Google Cloud CLI](https://cloud.google.com/sdk/docs/install) (`gcloud` and `bq`)
- a Google account that may create projects and link an open billing account
- optional: [uv](https://docs.astral.sh/uv/getting-started/installation/), needed only for [Direct Python](#8-direct-python-optional)
- optional: [VS Code](https://code.visualstudio.com/download), installed in Windows itself if you use WSL2

Sign in to Google Cloud:

```bash
gcloud auth login
```

### 5. Verify prerequisites

Run the check again and continue when the summary shows `READY`:

```bash
./scripts/check_prereqs.sh
```

### 6. Bootstrap the environment

```bash
./bootstrap_local.sh --create-project
```

The script creates a project with a random ID, asks which billing account to link, creates the cloud resources, the local env files and the service account key, and starts Airflow in Docker. **The project uses your billing account, so charges are possible.**

If a step fails, fix the reported problem and run the same command again. It continues with the same project and keeps existing files and resources.

**To use an existing development project**, set its ID in both files, then run the script without `--create-project`. These commands create only missing files:

```bash
[ -e .env.local ] || cp .env.local.example .env.local
[ -e .env.docker ] || cp .env.docker.example .env.docker
# set GC_PROJECT_ID=my-project-id in both files: no quotes, spaces or comments
./bootstrap_local.sh
```

The scripts refuse a project without the label `environment=dev`. Never add this label to a production project.

| Command | Purpose |
|---|---|
| `./bootstrap_local.sh --check` | check the cloud resources and local files without changing them; does not check the running Docker stack |
| `./bootstrap_local.sh --help` | all options |
| `./deploy.sh --local` | start or update the Docker stack later |
| `docker compose down` | stop the stack; Airflow history is kept |

> Always use `--local` on a development machine. Without it, `deploy.sh` runs `git reset --hard origin/main` and discards uncommitted changes to tracked files.

The steps can also be run one by one, see [Provisioning](docs/architecture.md#provisioning).

### 7. Run the DAG

1. Open http://127.0.0.1:8080 (login `airflow` / `airflow`) and enable the DAG `fx_csv`. New DAGs start paused.
2. Airflow starts one scheduled run for the previous day. After that, the DAG runs daily at 00:00 UTC while it is enabled.
3. Wait until all 11 tasks succeed. The rates are in the BigQuery table `fx_core.fx_core_daily`, the marts in `fx_dbt`.

The ECB publishes no rates for weekends and TARGET holidays, so a run for such a day loads nothing. A first run for such a day on an empty database has not been tested. In that case, trigger the DAG manually with the latest business day:

```json
{ "rate_date": "YYYY-MM-DD" }
```

### 8. Direct Python (optional)

Runs and debugs single pipeline steps without Airflow. Requires uv. Create the virtual environment once:

```bash
uv venv --python 3.12 .venv
uv pip install --python .venv/bin/python -r requirements.txt
```

Then, in every new Bash terminal:

```bash
source activate.sh && python airflow/dags/fx_csv_lib/ingest_zip.py
```

`activate.sh` checks the configuration first, for example that the key belongs to `GC_PROJECT_ID`. If a check fails, the environment is not activated. If an error occurs later, during the activation itself, the terminal may be partly configured: open a new one.

This is not a dry run: the steps write to the development project. `ingest_zip.py` works in a new project as it is. The other modules contain sample hashes and dates in their `__main__` blocks: replace them with values from your project (`ingest_zip.py` prints the hash), and do not commit that change.

### 9. VS Code (optional)

Uses the `.venv` from step 8.

1. On Windows, install the **WSL** extension and open the project from the Ubuntu terminal with `code .`.
2. Install the **Python** extension. If `.venv` is not used, run **Python: Select Interpreter** and choose `.venv/bin/python`.
3. Open a module such as `airflow/dags/fx_csv_lib/ingest_zip.py` and press F5.

> F5 does not run `activate.sh`, so its checks do not apply. After changing `.env.local` or the key, run `source activate.sh` once in a terminal to check them.

### Troubleshooting

| Problem | Solution |
|---|---|
| `Docker daemon` is `ERROR`, but `sudo docker info` works | Add your user to the `docker` group ([step 4B](#b-native-linux)), then log out and log in again |
| `Docker CLI` is `MISSING` in WSL2, but Docker Desktop is installed | Enable WSL Integration for the distribution ([step 4A](#a-windows--wsl2)) |
| `Windows line endings` | Convert the file to LF: `sed -i 's/\r$//' .env.local` |
| The key file is missing, but the account already has keys | Restore the file, or run `./bootstrap_local.sh --new-key` |
| The key belongs to another project | Move `secrets/service-account.json` away and rerun the bootstrap |

## Deployment

A push to `main` deploys to the production server, see [CI/CD and production](docs/architecture.md#cicd-and-production). There, `./deploy.sh` (without `--local`) syncs to `origin/main` and starts the stack. Use `./deploy.sh --no-init` when Airflow is already initialized. For production, setting your own Postgres credentials and Fernet key in `.env` is recommended, see `.env.example`. The stack also starts with the defaults.

`docker-compose.yaml` uses the image tag `fx-airflow:3.1.6-dbt`; `build` is attached only to `airflow-init`. `deploy.sh` builds the image; to build it explicitly, run `docker compose build airflow-init`.

## Tests

Offline tests of the setup scripts: `python3 tests/provisioning/run.py`, see [their README](tests/provisioning/README.md).
