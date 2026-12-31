"""bootstrap_local.sh: a failure at each step, then a rerun."""

from harness import BILLING, BOOTSTRAP, Workspace, check, finish

CREATE = ("--create-project", *BILLING)
OPERATIONS = [
    "projects create",
    "billing link",
    "services enable",
    "buckets create",
    "sa create",
    "add-iam",
    "bq apply",
    "docker compose build airflow-init",
    "docker compose up -d",
]

for operation in OPERATIONS:
    for mode in ("before", "after"):
        # Role grants are retried, so they have to fail every time.
        times = 99 if operation == "add-iam" else 1
        ws = Workspace().update(fail={operation: [mode, times]}).run(BOOTSTRAP, *CREATE)
        saved_id = ws.env_id()
        check(
            f"{operation} fails {mode} the change", ws, 1,
            "environment is ready" not in ws.out,
        )
        ws.update(fail={}).run(BOOTSTRAP, *CREATE)
        check(
            "  rerun recovers with one project and one key", ws, 0,
            list(ws.state["projects"]) == [saved_id],
            ws.env_id(".env.docker") == saved_id,
            [len(a["keys"]) for a in ws.state["accounts"].values()] == [1],
        )

ws = Workspace().update(fail={"keys create": ["after", 1]}).run(BOOTSTRAP, *CREATE)
ws.run(BOOTSTRAP)
check("orphan key: rerun stops", ws, 1, ws.calls("keys create") == 0, says="--new-key")
ws.run(BOOTSTRAP, "--new-key")
check("  --new-key recovers", ws, 0)

finish()
