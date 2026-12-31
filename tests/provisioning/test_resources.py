"""setup_gcs_raw_bucket.sh, setup_bq_schema.sh and check_prereqs.sh."""

import re
from pathlib import Path

from harness import (
    BUCKET, CHECK_PREREQS, SETUP_BQ, SETUP_BUCKET, Workspace, check, finish,
)

STORAGE_API = "storage.googleapis.com"
BQ_API = "bigquery.googleapis.com"


def project(**state):
    return Workspace().write_env().add_project().update(**state)


# Bucket
ws = project().run(SETUP_BUCKET)
check("bucket: create", ws, 0, ws.calls("buckets create") == 1)
before = ws.snapshot()
ws.run(SETUP_BUCKET)
check("bucket: rerun", ws, 0, ws.read_only, ws.snapshot() == before)
ws.run(SETUP_BUCKET, "--check")
check("bucket: --check ready", ws, 0, ws.read_only)

for settings, message in (
    (["US", True], "expected 'europe-west1'"),
    (["EUROPE-WEST1", False], "uniform bucket-level"),
):
    ws = project(buckets={BUCKET: settings}, apis=[STORAGE_API])
    before = ws.snapshot()
    for args in ((), ("--check",)):
        ws.run(SETUP_BUCKET, *args)
        check(
            f"bucket: wrong settings {settings} {args}", ws, 1,
            ws.read_only, ws.snapshot() == before, says=message,
        )

ws = project(apis=[STORAGE_API])
before = ws.snapshot()
ws.run(SETUP_BUCKET, "--check")
check(
    "bucket: --check missing", ws, 1,
    ws.read_only, ws.snapshot() == before, says="Bucket is missing",
)

# BigQuery
ws = project()
before = ws.snapshot()
ws.run(SETUP_BQ, "--check")
check("bq: --check API disabled", ws, 1, ws.read_only, ws.snapshot() == before)

ws.update(apis=[BQ_API]).run(SETUP_BQ, "--check")
check("bq: --check missing", ws, 1, ws.read_only, ws.out.count("MISSING") == 10)
ws.run(SETUP_BQ)
check("bq: create", ws, 0, ws.out.count("OK  ") == 10, ws.calls("APPLY") == 1)
before = ws.snapshot()
ws.run(SETUP_BQ)
check("bq: rerun", ws, 0, ws.read_only, ws.snapshot() == before)
ws.run(SETUP_BQ, "--check")
check("bq: --check ready", ws, 0, ws.read_only)

# One table differs and one dataset is missing: nothing may be applied.
objects = ws.state["bq"]
table = "TABLE fx_meta.fx_late_data_diff"
objects[table] = objects[table].replace("core_hash_id STRING", "core_hash_id STRING NOT NULL")
del objects["SCHEMA fx_dbt"]
ws.update(bq=objects)
before = ws.snapshot()
ws.run(SETUP_BQ)
check("bq: different schema", ws, 1, ws.read_only, ws.snapshot() == before, says="DIFFERS")

for mode in ("before", "empty"):
    ws = project(apis=[BQ_API], fail={"bq schemata": [mode, 1]}).run(SETUP_BQ)
    check(f"bq: failed dataset list ({mode})", ws, 1, ws.calls("APPLY") == 0)

# Four datasets exist, among them fx_core without its table, but not fx_meta.
ws = project(fail={"bq apply": ["after", 1]}).run(SETUP_BQ)
first_rc = ws.rc
for mode in ("before", "empty"):
    ws.update(fail={"bq tables": [mode, 1]}).run(SETUP_BQ)
    check(f"bq: failed table list ({mode})", ws, 1, ws.calls("APPLY") == 0)
ws.run(SETUP_BQ, "--check")
check(
    "bq: --check partial", ws, 1, ws.read_only,
    ws.out.count("OK  ") == 4, ws.out.count("MISSING") == 6,
    ws.calls(r"(?m)^bq READ TABLES fx_core$") == 1,
)
ws.run(SETUP_BQ)
check("bq: partial creation, rerun", ws, 0, first_rc == 1)

# Prerequisites
WSL2, LINUX = "5.15.167.4-microsoft-standard-WSL2", "6.8.0-51-generic"


def prereqs(kernel=LINUX, remove=(), broken=(), **state):
    """Run the check with a simulated kernel and without the removed tools."""
    ws = Workspace().update(**state)
    for name in ("uname", *remove, *broken):
        (ws.dir / "bin" / name).unlink()  # never write through a link to a real tool
    for name, text in [("uname", f"echo {kernel}"), *((name, "exit 1") for name in broken)]:
        ws.write(f"bin/{name}", f"#!/bin/bash\n{text}\n")
        (ws.dir / "bin" / name).chmod(0o755)
    return ws.run(CHECK_PREREQS)


def statuses(ws):
    """Component name to status, from the report."""
    pattern = r"(?m)^  (\S.{17}) (OK|MISSING|ERROR|SKIPPED)\b"
    return {name.strip(): status for name, status in re.findall(pattern, ws.out)}


def steps(ws):
    return re.findall(r"(?m)^  \d+\. (.*)$", ws.out)


README = (Path(__file__).resolve().parents[2] / "README.md").read_text()


def readme_sections(ws):
    """README sections named in the report. A section that does not exist fails."""
    found = re.findall(r'README\.md: "(.+?)", "(.+?)"', ws.out)
    for guide, section in found:
        text = README.partition(f"\n## {guide} ")[2].partition("\n## ")[0]
        if not re.search(rf"(?m)^### \d+\. {re.escape(section)}$", text):
            return None
    return found


REQUIRED = [
    "Git", "Python 3", "Docker CLI", "Docker daemon", "Docker Compose v2",
    "gcloud", "bq", "gcloud login",
]
READY = dict.fromkeys(REQUIRED, "OK") | {"uv": "MISSING", "VS Code": "MISSING"}

ws = prereqs()
check(
    "prereqs: ready without optional tools", ws, 0, statuses(ws) == READY,
    "Native Linux" in ws.out, "./bootstrap_local.sh --create-project" in ws.out,
    "FAKE-TOKEN" not in ws.out, "\x1b" not in ws.out, says="READY: all required",
)

for kernel, guide, docker in (
    (LINUX, "Native Linux", "Install Docker Engine"),
    (WSL2, "Windows / WSL2", "Install Docker Desktop"),
):
    ws = prereqs(kernel, remove=("git", "docker", "gcloud", "bq"))
    check(
        f"prereqs: unprepared system, {guide}", ws, 1,
        statuses(ws) == READY | {
            "Git": "MISSING", "Docker CLI": "MISSING", "Docker daemon": "SKIPPED",
            "Docker Compose v2": "SKIPPED", "gcloud": "MISSING", "bq": "MISSING",
            "gcloud login": "SKIPPED"},
        len(steps(ws)) == 4,
        readme_sections(ws) == [(guide, docker), (guide, "Install the Google Cloud CLI")],
        says="NOT READY: problems: 4, skipped checks: 3",
    )

ws = prereqs(login=False, fail={"docker info": ["before", 1]})
check(
    "prereqs: all problems are listed", ws, 1,
    statuses(ws) == READY | {"Docker daemon": "ERROR", "gcloud login": "ERROR"},
    "gcloud auth login" in ws.out, says="systemctl start docker",
)

DENIED = "permission denied while trying to connect to the Docker daemon socket"
for name, options, status, says in (
    ("no access to Docker", {"docker_error": DENIED, "fail": {"docker info": ["before", 1]}},
     {"Docker daemon": "ERROR"}, "'docker' group"),
    ("no Compose plugin", {"fail": {"docker compose version": ["before", 1]}},
     {"Docker Compose v2": "MISSING"}, "Compose plugin"),
    ("no bq", {"remove": ["bq"]}, {"bq": "MISSING"}, "Install bq"),
    ("WSL2, Docker stopped", {"kernel": WSL2, "fail": {"docker info": ["before", 1]}},
     {"Docker daemon": "ERROR"}, "Start Docker Desktop"),
    ("WSL2, docker command does not work", {"kernel": WSL2, "broken": ["docker"]},
     {"Docker CLI": "MISSING", "Docker daemon": "SKIPPED", "Docker Compose v2": "SKIPPED"},
     "enable WSL Integration"),
):
    ws = prereqs(**options)
    check(
        f"prereqs: {name}", ws, 1, statuses(ws) == READY | status, len(steps(ws)) == 2,
        (" WSL2\n" in ws.out) == ("kernel" in options), bool(readme_sections(ws)), says=says,
    )

finish()
