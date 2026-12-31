"""bootstrap_local.sh: modes, reruns, --check and existing files."""

import json
import os

from harness import (
    BILLING, BOOTSTRAP, KEY_FILE, PROJECT_ID, Workspace, check, finish,
)

SECRET = "SECRET-MARKER"  # must never appear in the output
CLOUD_CHANGE = r"(?m)^gcloud .*(create|enable |link|add-iam)|^bq APPLY"

# New project and reruns
ws = Workspace().run(BOOTSTRAP, "--create-project", *BILLING)
check(
    "new project", ws, 0,
    list(ws.state["projects"]) == [ws.env_id()],
    ws.calls("compose up") == 1,
    f"AIRFLOW_UID={os.getuid()}\n" in ws.read(".env"),
    "POSTGRES" in ws.read(".env"),
)
before = ws.snapshot()
for args in ((), ("--create-project",), ("--check",)):
    ws.run(BOOTSTRAP, *args)
    check(
        f"rerun {args}", ws, 0,
        ws.calls(CLOUD_CHANGE) == 0,
        ws.snapshot() == before,
        ws.calls("compose up") == (args != ("--check",)),
    )
ws.run(BOOTSTRAP, cwd="/")
check("run from another directory", ws, 0)

# The default mode never creates a project
ws = Workspace().run(BOOTSTRAP)
check(
    "default mode without an ID", ws, 1,
    not ws.state["projects"], not ws.exists(".env.local"), says="GC_PROJECT_ID is not set",
)
ws = Workspace().write_env().run(BOOTSTRAP, *BILLING)
check("default mode, project missing", ws, 1, ws.read_only, says="does not exist")

ws = Workspace().write_env().add_project(billing=False).run(BOOTSTRAP, *BILLING)
check("billing is repaired", ws, 0, ws.state["projects"][PROJECT_ID]["billing"])

ws = Workspace().write_env().add_project(label="").run(BOOTSTRAP)
check("unlabeled project", ws, 1, ws.read_only)

# --check
ws = Workspace()
before = ws.snapshot()
ws.run(BOOTSTRAP, "--check")
check("--check: clean clone", ws, 1, ws.read_only, ws.snapshot() == before)

ws = Workspace().write_env().add_project()
before = ws.snapshot()
ws.run(BOOTSTRAP, "--check")
check(
    "--check: all problems are listed", ws, 1, ws.read_only, ws.snapshot() == before,
    says="Not ready: .env; bucket; service account; BigQuery; ",
)

# Existing local files stop the script before any change
foreign_key = json.dumps(
    {"type": "service_account", "project_id": "other-project", "private_key": SECRET}
)
ws = Workspace().write_env().add_project().write(KEY_FILE, foreign_key)
before = ws.snapshot()
ws.run(BOOTSTRAP)
check(
    "key of another project", ws, 1,
    ws.read_only, ws.snapshot() == before, SECRET not in ws.out, says="other-project",
)
ws = Workspace().write(KEY_FILE, foreign_key)
before = ws.snapshot()
ws.run(BOOTSTRAP, "--create-project", *BILLING)
check("new project with an old key", ws, 1, ws.read_only, ws.snapshot() == before)

ws = Workspace().write_env().add_project()
ws.write(".env", f"AIRFLOW_UID=\nPOSTGRES_PASSWORD={SECRET}\n")
before = ws.snapshot()
ws.run(BOOTSTRAP)
check(
    "invalid .env is kept", ws, 1,
    ws.read_only, ws.snapshot() == before, SECRET not in ws.out,
)

compose_env = f"AIRFLOW_UID=50000\nPOSTGRES_PASSWORD={SECRET}\n"
ws = Workspace().write_env().add_project().write(".env", compose_env).run(BOOTSTRAP)
check(
    "existing .env is kept", ws, 0,
    ws.read(".env") == compose_env, SECRET not in ws.out,
    says="AIRFLOW_UID in .env is 50000",
)

# Arguments
for args in (("--check", "--create-project"), ("--check", "--new-key"), ("--billing-account",)):
    ws = Workspace().run(BOOTSTRAP, *args)
    check(f"invalid arguments {args}", ws, 1, ws.log == "")
ws = Workspace().run(BOOTSTRAP, "--wat")
check("unknown argument", ws, 2, ws.log == "")

finish()
