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

## Quickstart

This guide sets up a development environment with its own Google Cloud project. Choose your system and follow the steps from top to bottom:

- **[Windows / WSL2 — Installation and Run](#windows--wsl2--installation-and-run)**
- **[Native Linux — Installation and Run](#native-linux--installation-and-run)**

Recommended for Docker: 4 GB of memory, 2 CPUs and 10 GB of free disk space. This is a guideline, not a tested minimum.

## Windows / WSL2 — Installation and Run

The project runs in Ubuntu 24.04 inside WSL2. Each step says where to run it: in Windows, in PowerShell or in the Ubuntu terminal.

### 1. Install WSL2 and Ubuntu

*In PowerShell as administrator, in Windows:*

```powershell
wsl --install -d Ubuntu-24.04
```

Restart Windows if asked. When Ubuntu starts, create a Linux user. Later, open the terminal from the Start menu: **Ubuntu 24.04**.

Details: [WSL documentation](https://learn.microsoft.com/en-us/windows/wsl/install).

### 2. Install base packages

*In the Ubuntu terminal:*

```bash
sudo apt update
sudo apt install git python3 curl ca-certificates gnupg
```

### 3. Clone the repository

*In the Ubuntu terminal:*

Clone into the Linux file system, not under `/mnt/c`.

```bash
mkdir -p ~/projects && cd ~/projects
git clone https://github.com/YuriiKiktenko/fx-pipeline-csv.git
cd fx-pipeline-csv
```

### 4. Check the environment

*In the Ubuntu terminal:*

```bash
./scripts/check_prereqs.sh
```

The report shows what is missing and what to do next. It installs and changes nothing. On a new system, `MISSING` and `SKIPPED` are expected. Skip the installation steps for components that are already `OK`.

### 5. Install Docker Desktop

*In Windows:*

1. Install [Docker Desktop](https://docs.docker.com/desktop/setup/install/windows-install/) and start it. It includes Docker Compose.
2. Enable **Ubuntu-24.04** in **Settings → Resources → WSL Integration**.
3. Open a new Ubuntu terminal.

### 6. Install the Google Cloud CLI

*In the Ubuntu terminal, not in Windows:*

The package includes `bq`. The commands can be repeated safely.

```bash
curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg | sudo gpg --dearmor --yes -o /usr/share/keyrings/cloud.google.gpg
echo "deb [signed-by=/usr/share/keyrings/cloud.google.gpg] https://packages.cloud.google.com/apt cloud-sdk main" | sudo tee /etc/apt/sources.list.d/google-cloud-sdk.list > /dev/null
sudo apt update
sudo apt install google-cloud-cli
```

Other installation methods: [Google Cloud CLI documentation](https://cloud.google.com/sdk/docs/install).

Sign in with a Google account that may create projects and link an open billing account. If no browser opens, copy the printed URL into a browser in Windows. `gcloud init` and `gcloud auth application-default login` are not needed.

```bash
gcloud auth login
```

### 7. Verify the environment

*In the Ubuntu terminal:*

Run the check again and continue when the summary shows `READY`:

```bash
cd ~/projects/fx-pipeline-csv
./scripts/check_prereqs.sh
```

### 8. Bootstrap the environment

*In the Ubuntu terminal, in the project directory:*

```bash
./bootstrap_local.sh --create-project
```

The script creates a project with a random ID, asks which billing account to link, creates the cloud resources, the local env files and the service account key, and starts Airflow in Docker.

> The project uses your billing account, so charges are possible.

If a step fails, fix the reported problem and run the same command again. It continues with the same project and keeps existing files and resources.

To start or update the Docker stack later, run `./deploy.sh --local`.

> Always use `--local` on a development machine. Without it, `deploy.sh` runs `git reset --hard origin/main` and discards uncommitted changes to tracked files.

### 9. Run the DAG

*In a browser in Windows:*

1. Open http://127.0.0.1:8080 (login `airflow` / `airflow`) and enable the DAG `fx_csv`. New DAGs start paused.
2. Airflow starts one scheduled run for the previous day. After that, the DAG runs daily at 00:00 UTC while it is enabled.
3. Wait until all 11 tasks succeed. The rates are in the BigQuery table `fx_core.fx_core_daily`, the marts in `fx_dbt`.

The ECB publishes no rates for weekends and TARGET holidays, so a run for such a day loads nothing. A first run for such a day on an empty database has not been tested. In that case, trigger the DAG manually with the latest business day:

```json
{ "rate_date": "YYYY-MM-DD" }
```

### 10. Direct Python (optional)

Runs and debugs single pipeline steps without Airflow.

*In the Ubuntu terminal:*

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) without `sudo`, then open a new terminal so that `uv` is found:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

Create the virtual environment once:

```bash
cd ~/projects/fx-pipeline-csv
uv venv --python 3.12 .venv
uv pip install --python .venv/bin/python -r requirements.txt
```

Then, in every new Bash terminal, in the project directory:

```bash
source activate.sh && python airflow/dags/fx_csv_lib/ingest_zip.py
```

`activate.sh` checks the configuration first, for example that the key belongs to `GC_PROJECT_ID`. If a check fails, the environment is not activated. If an error occurs later, during the activation itself, the terminal may be partly configured: open a new one.

This is not a dry run: the steps write to the development project. `ingest_zip.py` works in a new project as it is. The other modules contain sample hashes and dates in their `__main__` blocks: replace them with values from your project (`ingest_zip.py` prints the hash), and do not commit that change.

### 11. VS Code (optional)

Uses the `.venv` from the previous step.

1. In Windows, install [VS Code](https://code.visualstudio.com/docs/setup/windows) and start it. Open Extensions (`Ctrl+Shift+X`), search for **WSL** and install the extension from Microsoft.
2. In a new Ubuntu terminal, open the project. The new VS Code window is connected to WSL:

   ```bash
   cd ~/projects/fx-pipeline-csv && code .
   ```

3. VS Code asks whether you trust the authors of the files. Until you do, it stays in **Restricted Mode**, where running and debugging are disabled. If you trust this project, choose **Yes, I trust the authors**, or click **Restricted Mode** in the status bar later.
4. In this window, open Extensions (`Ctrl+Shift+X`), search for **Python** and install the extension from Microsoft in WSL. It includes the debugger.
5. Check the interpreter: press `Ctrl+Shift+P` and run **Python: Select Interpreter**. The repository is preconfigured to use `.venv/bin/python`. Select it manually only if another interpreter is active.
6. Press `Ctrl+P`, open `airflow/dags/fx_csv_lib/ingest_zip.py` and press `F5`. To pause the program, first click to the left of a line number to set a breakpoint. Like a terminal run, this writes to the development project.

`F5` does not need `source activate.sh`: VS Code sets the environment itself from `.vscode/launch.json` and `.env.local`.

`activate.sh` is still useful as a separate check. If you change `GC_PROJECT_ID` or replace the key manually, run `source activate.sh` in a terminal to verify that they match. `F5` does not check this.

## Native Linux — Installation and Run

The installation commands are for Ubuntu 24.04 and Linux Mint 22.x. For other distributions, use the linked official instructions.

### 1. Install base packages

```bash
sudo apt update
sudo apt install git python3 curl ca-certificates gnupg
```

### 2. Clone the repository

```bash
mkdir -p ~/projects && cd ~/projects
git clone https://github.com/YuriiKiktenko/fx-pipeline-csv.git
cd fx-pipeline-csv
```

### 3. Check the environment

```bash
./scripts/check_prereqs.sh
```

The report shows what is missing and what to do next. It installs and changes nothing. On a new system, `MISSING` and `SKIPPED` are expected. Skip the installation steps for components that are already `OK`.

### 4. Install Docker Engine

These commands use the Docker repository for Ubuntu. Docker does not officially support Linux Mint; there, the repository of its Ubuntu base is used.

First check for conflicting packages:

```bash
dpkg -l docker.io docker-doc docker-compose docker-compose-v2 podman-docker containerd runc 2>/dev/null | grep '^ii'
```

If the command prints nothing, continue. Otherwise, read the [Docker instructions](https://docs.docker.com/engine/install/ubuntu/#uninstall-old-versions) and decide which packages to remove: existing containers may depend on them.

```bash
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
sudo tee /etc/apt/sources.list.d/docker.sources > /dev/null <<EOF
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: $(. /etc/os-release && echo "${UBUNTU_CODENAME:-$VERSION_CODENAME}")
Components: stable
Architectures: $(dpkg --print-architecture)
Signed-By: /etc/apt/keyrings/docker.asc
EOF
sudo apt update
sudo apt install docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
```

Other distributions: [Docker Engine documentation](https://docs.docker.com/engine/install/).

To run Docker without `sudo`, add your user to the `docker` group, then log out and log in again:

```bash
sudo usermod -aG docker "$USER"
```

> Members of the `docker` group effectively have root privileges on the machine. See the [Docker documentation](https://docs.docker.com/engine/install/linux-postinstall/).

### 5. Install the Google Cloud CLI

The package includes `bq`. The commands can be repeated safely.

```bash
curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg | sudo gpg --dearmor --yes -o /usr/share/keyrings/cloud.google.gpg
echo "deb [signed-by=/usr/share/keyrings/cloud.google.gpg] https://packages.cloud.google.com/apt cloud-sdk main" | sudo tee /etc/apt/sources.list.d/google-cloud-sdk.list > /dev/null
sudo apt update
sudo apt install google-cloud-cli
```

Other installation methods: [Google Cloud CLI documentation](https://cloud.google.com/sdk/docs/install).

Sign in with a Google account that may create projects and link an open billing account. `gcloud init` and `gcloud auth application-default login` are not needed.

```bash
gcloud auth login
```

### 6. Verify the environment

Run the check again and continue when the summary shows `READY`:

```bash
cd ~/projects/fx-pipeline-csv
./scripts/check_prereqs.sh
```

### 7. Bootstrap the environment

```bash
./bootstrap_local.sh --create-project
```

The script creates a project with a random ID, asks which billing account to link, creates the cloud resources, the local env files and the service account key, and starts Airflow in Docker.

> The project uses your billing account, so charges are possible.

If a step fails, fix the reported problem and run the same command again. It continues with the same project and keeps existing files and resources.

To start or update the Docker stack later, run `./deploy.sh --local`.

> Always use `--local` on a development machine. Without it, `deploy.sh` runs `git reset --hard origin/main` and discards uncommitted changes to tracked files.

### 8. Run the DAG

1. Open http://127.0.0.1:8080 (login `airflow` / `airflow`) and enable the DAG `fx_csv`. New DAGs start paused.
2. Airflow starts one scheduled run for the previous day. After that, the DAG runs daily at 00:00 UTC while it is enabled.
3. Wait until all 11 tasks succeed. The rates are in the BigQuery table `fx_core.fx_core_daily`, the marts in `fx_dbt`.

The ECB publishes no rates for weekends and TARGET holidays, so a run for such a day loads nothing. A first run for such a day on an empty database has not been tested. In that case, trigger the DAG manually with the latest business day:

```json
{ "rate_date": "YYYY-MM-DD" }
```

### 9. Direct Python (optional)

Runs and debugs single pipeline steps without Airflow.

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) without `sudo`, then open a new terminal so that `uv` is found:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

Create the virtual environment once:

```bash
cd ~/projects/fx-pipeline-csv
uv venv --python 3.12 .venv
uv pip install --python .venv/bin/python -r requirements.txt
```

Then, in every new Bash terminal, in the project directory:

```bash
source activate.sh && python airflow/dags/fx_csv_lib/ingest_zip.py
```

`activate.sh` checks the configuration first, for example that the key belongs to `GC_PROJECT_ID`. If a check fails, the environment is not activated. If an error occurs later, during the activation itself, the terminal may be partly configured: open a new one.

This is not a dry run: the steps write to the development project. `ingest_zip.py` works in a new project as it is. The other modules contain sample hashes and dates in their `__main__` blocks: replace them with values from your project (`ingest_zip.py` prints the hash), and do not commit that change.

### 10. VS Code (optional)

Uses the `.venv` from the previous step.

1. Download the `.deb` package for your architecture from [VS Code](https://code.visualstudio.com/docs/setup/linux) and install it, for example:

   ```bash
   sudo apt install ~/Downloads/code_*.deb
   ```

2. Open the project:

   ```bash
   cd ~/projects/fx-pipeline-csv && code .
   ```

3. VS Code asks whether you trust the authors of the files. Until you do, it stays in **Restricted Mode**, where running and debugging are disabled. If you trust this project, choose **Yes, I trust the authors**, or click **Restricted Mode** in the status bar later.
4. Open Extensions (`Ctrl+Shift+X`), search for **Python** and install the extension from Microsoft. It includes the debugger.
5. Check the interpreter: press `Ctrl+Shift+P` and run **Python: Select Interpreter**. The repository is preconfigured to use `.venv/bin/python`. Select it manually only if another interpreter is active.
6. Press `Ctrl+P`, open `airflow/dags/fx_csv_lib/ingest_zip.py` and press `F5`. To pause the program, first click to the left of a line number to set a breakpoint. Like a terminal run, this writes to the development project.

`F5` does not need `source activate.sh`: VS Code sets the environment itself from `.vscode/launch.json` and `.env.local`.

`activate.sh` is still useful as a separate check. If you change `GC_PROJECT_ID` or replace the key manually, run `source activate.sh` in a terminal to verify that they match. `F5` does not check this.

## Reference

### Use an existing development project

Set its ID in both files, then run the script without `--create-project`. The `cp` commands create only missing files:

```bash
[ -e .env.local ] || cp .env.local.example .env.local
[ -e .env.docker ] || cp .env.docker.example .env.docker
# set GC_PROJECT_ID=my-project-id in both files: no quotes, spaces or comments
./bootstrap_local.sh
```

The scripts refuse a project without the label `environment=dev`. Never add this label to a production project.

### Manage the local Docker environment

Run these commands in the project directory:

| Command | Purpose |
|---|---|
| `./deploy.sh --local` | start the stack, or redeploy it: rebuild the image, install the dbt packages and update the containers |
| `docker compose ps` | show the state; all seven services should be `healthy` |
| `docker compose logs --tail=100 airflow-scheduler` | show the latest log lines of one service |
| `docker compose stop` | stop the containers but keep them |
| `docker compose start` | start the stopped containers again |
| `docker compose down` | stop and remove the containers and their network |

Use `stop` and `start` for a pause: nothing is rebuilt or updated. After `down`, run `./deploy.sh --local` to create the containers again. Both ways keep the Airflow history, which is stored in a Docker volume. While the stack is stopped, no DAG runs start.

Redeploy after `git pull` and after changes to `Dockerfile`, `requirements-docker.txt`, `docker-compose.yaml`, `.env`, `.env.docker` or the dbt `packages.yml`. The directories `airflow/dags` and `dbt` are mounted into the containers, so other changes there need no redeployment.

> **Never run `./deploy.sh` without `--local` on a development machine.** It runs `git reset --hard origin/main`: uncommitted changes to tracked files are lost, and the current branch is moved to `origin/main`.

### Check the setup

| Command | Purpose |
|---|---|
| `./scripts/check_prereqs.sh` | check the system and tools, change nothing |
| `./bootstrap_local.sh --check` | check the cloud resources and local files without changing them; does not check the running Docker stack |
| `./bootstrap_local.sh --help` | all options |

The setup steps can also be run one by one, see [Provisioning](docs/architecture.md#provisioning).

### Troubleshooting

| Problem | Solution |
|---|---|
| `Docker daemon` is `ERROR` on Linux, but `sudo docker info` works | Add your user to the `docker` group, then log out and log in again |
| `Docker CLI` is `MISSING` in WSL2, but Docker Desktop is installed | Enable WSL Integration for the distribution in Docker Desktop, then open a new Ubuntu terminal |
| `Windows line endings` | Convert the file to LF: `sed -i 's/\r$//' .env.local` |
| The key file is missing, but the account already has keys | Restore the file, or run `./bootstrap_local.sh --new-key` |
| The key belongs to another project | Move `secrets/service-account.json` away and rerun the bootstrap |

## Production deployment

You do not need this section to run the project locally.

The original project has a separately configured production environment. A push to its `main` branch starts a GitHub Actions workflow, which connects to a VPS over SSH and runs `deploy.sh` there. This requires a prepared server and repository secrets, so it does not work in a clone or fork by itself. The setup scripts in this repository do not create it.

For production, setting your own Postgres credentials and Fernet key in `.env` is recommended, see `.env.example`.

Details: [CI/CD and production](docs/architecture.md#cicd-and-production).

## Tests

Offline tests of the setup scripts: `python3 tests/provisioning/run.py`, see [their README](tests/provisioning/README.md).
