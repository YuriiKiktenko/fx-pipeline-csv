"""create_gcp_project.sh and the env file format in lib/common.sh."""

import os
import pty
import re

from harness import (
    BILLING, BILLING_ID, CREATE_PROJECT, PROJECT_ID, Workspace, check, finish,
)

# Accepted format of GC_PROJECT_ID
BAD_FORMATS = {
    "export": f"export GC_PROJECT_ID={PROJECT_ID}\n",
    "quotes": f'GC_PROJECT_ID="{PROJECT_ID}"\n',
    "trailing comment": f"GC_PROJECT_ID={PROJECT_ID} # x\n",
    "Windows line ending": f"GC_PROJECT_ID={PROJECT_ID}\r\n",
    "indentation": f"  GC_PROJECT_ID={PROJECT_ID}\n",
    "spaces": f"GC_PROJECT_ID = {PROJECT_ID}\n",
    "duplicate": f"GC_PROJECT_ID={PROJECT_ID}\n" * 2,
}
for name, text in BAD_FORMATS.items():
    ws = Workspace().add_project().write_env().write(".env.local", text)
    ws.run(CREATE_PROJECT, "--check")
    check(f"env format rejected: {name}", ws, 1, ws.log == "", says="GC_PROJECT_ID")

ws = Workspace().add_project().write_env()
ws.write(".env.local", f"# GC_PROJECT_ID=old\nMY_GC_PROJECT_ID=z\nGC_PROJECT_ID={PROJECT_ID}")
ws.run(CREATE_PROJECT, "--check")
check("env comment, similar name, no final newline", ws, 0)

ws = Workspace().write_env("Bad_ID").run(CREATE_PROJECT)
check("invalid project ID", ws, 1, ws.log == "")

ws = Workspace().write_env().write(".env.docker", "GC_PROJECT_ID=other-project\n")
ws.run(CREATE_PROJECT, *BILLING)
check("env files disagree", ws, 1, ws.log == "", says="differs")

ws = Workspace().add_project().run(CREATE_PROJECT, "--check", env={"GC_PROJECT_ID": PROJECT_ID})
check("shell variable is ignored", ws, 1, says="not set")

# Creation and reruns
ws = Workspace().run(CREATE_PROJECT, *BILLING)
new_id = ws.env_id()
check(
    "new project", ws, 0,
    re.fullmatch("fxp[0-9a-f]{14}", new_id or ""),
    ws.env_id(".env.docker") == new_id,
    list(ws.state["projects"]) == [new_id],
    ws.state["projects"].get(new_id, {}).get("billing"),
    "eurofxref" in ws.read(".env.local"),
    not [f for f in os.listdir(ws.dir) if re.search(r"env\.\w+\.\w{6}$", f)],
)
before = ws.snapshot()
ws.run(CREATE_PROJECT)
check("rerun changes nothing", ws, 0, ws.read_only, ws.snapshot() == before)
ws.run(CREATE_PROJECT, "--check")
check("--check: ready", ws, 0, ws.read_only, ws.snapshot() == before)

for mode in ("before", "after"):
    for operation in ("projects create", "billing link"):
        ws = Workspace().update(fail={operation: [mode, 1]}).run(CREATE_PROJECT, *BILLING)
        saved_id = ws.env_id()
        check(
            f"{operation} fails {mode} the change", ws, 1,
            ws.env_id(".env.docker") == saved_id, ws.calls("projects create") == 1,
        )
        ws.run(CREATE_PROJECT, *BILLING)
        check(
            "  rerun continues with the same ID", ws, 0,
            ws.env_id() == saved_id,
            list(ws.state["projects"]) == [saved_id],
            ws.state["projects"].get(saved_id, {}).get("billing"),
        )

# Billing
ws = Workspace().update(fail={"billing link": ["before", 1]}).run(CREATE_PROJECT, *BILLING)
ws.run(CREATE_PROJECT, "--check")
check("--check: no billing", ws, 1, ws.read_only, says="Billing is not enabled")

# Only an explicit "false" means that billing is disabled and may be linked.
for name, state in {
    "empty answer": {"billing_answer": ""},
    "unexpected answer": {"billing_answer": "maybe"},
    "failed command": {"fail": {"billing describe": ["before", 1]}},
}.items():
    ws = Workspace().write_env().add_project(billing=False).update(**state)
    ws.run(CREATE_PROJECT, *BILLING)
    check(
        f"billing state unknown: {name}", ws, 1,
        ws.read_only, says="Cannot read the billing state",
    )

ws = Workspace().write_env().add_project(billing=False).run(CREATE_PROJECT, *BILLING)
check(
    "billing disabled: linked", ws, 0,
    ws.calls("billing projects link") == 1, ws.state["projects"][PROJECT_ID]["billing"],
)

ws = Workspace().update(fail={"billing accounts list": ["before", 1]})
ws.run(CREATE_PROJECT, *BILLING)
check("billing list fails first", ws, 1, not ws.exists(".env.local"), not ws.state["projects"])

ws = Workspace().update(billing_accounts=[]).run(CREATE_PROJECT)
check("no billing accounts", ws, 1, not ws.exists(".env.local"))

ws = Workspace().run(CREATE_PROJECT, "--billing-account", "AAAAAA-AAAAAA-AAAAAA")
check("unknown billing account", ws, 1, not ws.exists(".env.local"), not ws.state["projects"])

ws = Workspace().run(CREATE_PROJECT, "--billing-account", "nope")
check("malformed billing account", ws, 1, ws.log == "")
ws = Workspace().run(CREATE_PROJECT, "--billing-account")
check("billing account value missing", ws, 1, ws.log == "")

ws = Workspace().run(CREATE_PROJECT)
check(
    "no terminal to choose an account", ws, 1,
    not ws.exists(".env.local"), not ws.state["projects"], says="No terminal",
)

for answer, rc in (("1", 0), ("0", 1), ("9", 1), ("", 1), ("08", 1)):
    ws = Workspace().update(billing_accounts=[[BILLING_ID, "One"]])
    terminal, stdin = pty.openpty()
    os.write(terminal, (answer + "\n").encode())
    ws.run(CREATE_PROJECT, stdin=stdin)
    os.close(terminal)
    os.close(stdin)
    created = rc == 0
    check(
        f"billing menu answer {answer!r}", ws, rc,
        len(ws.state["projects"]) == created, ws.exists(".env.local") == created,
    )

# Existing or inaccessible projects
ws = Workspace()
before = ws.snapshot()
ws.run(CREATE_PROJECT, "--check")
check("--check: clean clone", ws, 1, ws.read_only, ws.snapshot() == before)

ws = Workspace().write_env()
before = ws.snapshot()
ws.run(CREATE_PROJECT, "--check")
check("--check: project missing", ws, 1, ws.read_only, ws.snapshot() == before)

ws = Workspace().write_env().run(CREATE_PROJECT, *BILLING)
check("configured ID is used", ws, 0, list(ws.state["projects"]) == [PROJECT_ID])

ws = Workspace().write_env().update(foreign=[PROJECT_ID]).run(CREATE_PROJECT, *BILLING)
check("ID owned by someone else", ws, 1, not ws.state["projects"], ws.env_id() == PROJECT_ID)

ws = Workspace().write_env().add_project(label="")
before = ws.snapshot()
ws.run(CREATE_PROJECT, *BILLING)
check(
    "unlabeled project is refused", ws, 1,
    ws.read_only, ws.snapshot() == before, says="not labeled",
)

ws = Workspace().write_env().add_project(state="DELETE_REQUESTED").run(CREATE_PROJECT, *BILLING)
check("deleted project", ws, 1, ws.read_only, says="not active")

ws = Workspace().write_env().update(login=False).run(CREATE_PROJECT, *BILLING)
check("no login", ws, 1, ws.calls("projects create") == 0, says="login")

# Env files are created but never edited
ws = Workspace().add_project().write(".env.local", f"GC_PROJECT_ID={PROJECT_ID}\nX=keep\n")
ws.run(CREATE_PROJECT)
check(
    "missing env file is created", ws, 0,
    ws.env_id(".env.docker") == PROJECT_ID, "X=keep" in ws.read(".env.local"),
)

empty_id = "GC_PROJECT_ID=\nX=keep\n"
ws = Workspace().write(".env.local", empty_id).run(CREATE_PROJECT, *BILLING)
check(
    "env file without ID is kept", ws, 1,
    ws.log == "", ws.read(".env.local") == empty_id, not ws.exists(".env.docker"),
)

ws = Workspace().run(CREATE_PROJECT, "--wat")
check("unknown argument", ws, 2, ws.log == "")

finish()
