"""setup_gcs_raw_bucket.sh, setup_bq_schema.sh and check_prereqs.sh."""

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
ws = Workspace().run(CHECK_PREREQS)
check("prereqs: ready", ws, 0, "FAKE-TOKEN" not in ws.out)

ws = Workspace().update(login=False, fail={"docker info": ["before", 1]}).run(CHECK_PREREQS)
check(
    "prereqs: all problems are listed", ws, 1,
    "Docker is running" in ws.out, "gcloud auth login" in ws.out,
)

ws = Workspace(stubs=()).run(CHECK_PREREQS)
check("prereqs: no tools", ws, 1, ws.out.count("Problem") == 5)

finish()
