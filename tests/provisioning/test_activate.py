"""activate.sh: the resulting environment, and errors that keep the shell usable."""

import json
import shutil

from harness import KEY_FILE, PROJECT_ID, REPO, Workspace, check, finish

ID_LINE = f"GC_PROJECT_ID={PROJECT_ID}"
URL = "https://example.invalid/fx.zip"
URL_LINE = f"FX_ZIP_URL={URL}"
OTHER_ID = "other-project-2"
SECRET = "FAKE-SECRET"  # must never be printed

# Behaves like the activate script of a real virtual environment.
VENV_ACTIVATE = """\
deactivate() {
  PATH="$_OLD_PATH"
  unset VIRTUAL_ENV _OLD_PATH
  [ "${1:-}" = nondestructive ] || unset -f deactivate
}
[ -z "${VIRTUAL_ENV:-}" ] || deactivate nondestructive
_OLD_PATH="$PATH"
export VIRTUAL_ENV="@ROOT@/.venv"
export PATH="$VIRTUAL_ENV/bin:$PATH"
"""

# Commands for an interactive shell. The results are printed only if the shell
# survives. PROJECT_ROOT is the only variable that may remain after a refusal.
PROBE = """\
PS1= PS2=
shell_state() {
  set +o; declare -f; pwd
  declare -p | grep -vE '^declare -[^ ]+ (_|BASH[A-Z_]*|PIPESTATUS|FUNCNAME|LINENO|RANDOM|SRANDOM|SECONDS|EPOCH[A-Z]*|HISTCMD|PROJECT_ROOT|before|rc)(=|$)'
}
@BEFORE@
rc=; before=; before="$(shell_state)"
@SOURCE@
[[ "$(shell_state)" == "$before" ]] && unchanged=yes || unchanged=no
echo "=== results"
echo "unchanged=$unchanged"
[[ $- == *a* ]] && echo "allexport=on" || echo "allexport=off"
echo "cwd=$PWD"
echo "helper=${_fx_restore-}"
bash -c 'for name in PATH VIRTUAL_ENV GC_PROJECT_ID FX_ZIP_URL PYTHONPATH DBT_PROFILES_DIR GOOGLE_APPLICATION_CREDENTIALS; do echo "$name=${!name-}"; done'
exit "$rc"
"""


class Checkout:
    """A checkout with a virtual environment stub, in a path with a space."""

    def __init__(self, env=f"{ID_LINE}\n{URL_LINE}\n", key=PROJECT_ID, venv=VENV_ACTIVATE):
        self.ws = Workspace(stubs=())
        self.root = self.ws.dir / "my repo"
        for name in (".venv/bin", "secrets"):
            (self.root / name).mkdir(parents=True)
        shutil.copy(REPO / "activate.sh", self.root)
        if env is not None:
            self.write(".env.local", env)
        if key is not None:
            self.write(KEY_FILE, json.dumps({"project_id": key, "private_key": SECRET}))
        if venv is not None:
            self.write(".venv/bin/activate", venv.replace("@ROOT@", str(self.root)))
            (self.root / ".venv/bin/python").symlink_to(self.ws.dir / "bin/python3")

    def write(self, name, text):
        self.ws.write(f"my repo/{name}", text)
        return self

    def activate(self, before="", times=1, **env):
        """Source activate.sh in an interactive shell and return its state."""
        source = 'source "$ROOT/activate.sh"; rc=$?\n' * times
        probe = PROBE.replace("@BEFORE@", before).replace("@SOURCE@", source)
        self.ws.write("home/probe.sh", probe)
        self.ws.write(
            "home/shell.sh",
            'exec bash --norc --noprofile --noediting -i < "$HOME/probe.sh"\n',
        )
        env = {"ROOT": str(self.root), "FLAG": str(self.ws.dir / "home/flag")} | env
        self.ws.run("home/shell.sh", env=env, cwd="/")
        results = self.ws.out.partition("=== results\n")[2]
        return dict(line.split("=", 1) for line in results.splitlines() if "=" in line)

    @property
    def silent(self):
        return SECRET not in self.ws.out


def check_active(name, checkout, state, pythonpath=(), allexport="off"):
    root = checkout.root
    expected = {
        "GC_PROJECT_ID": PROJECT_ID,
        "FX_ZIP_URL": URL,
        "VIRTUAL_ENV": f"{root}/.venv",
        "PYTHONPATH": ":".join([f"{root}/airflow/dags", *pythonpath]),
        "DBT_PROFILES_DIR": f"{root}/dbt",
        "GOOGLE_APPLICATION_CREDENTIALS": f"{root}/{KEY_FILE}",
        "cwd": str(root), "allexport": allexport, "helper": "",
    }
    wrong = [key for key, value in expected.items() if state.get(key) != value]
    check(
        name + (f" (wrong: {', '.join(wrong)})" if wrong else ""), checkout.ws, 0,
        not wrong, state.get("PATH", "").count(f"{root}/.venv/bin") == 1, checkout.silent,
        says="Environment activated",
    )


def check_refused(name, checkout, says, **env):
    """A failed check must leave an open and unchanged shell."""
    state = checkout.activate(FX_ZIP_URL="stale", **env)
    check(
        f"refused: {name}", checkout.ws, 1,
        state.get("unchanged") == "yes", checkout.silent,
        "Environment activated" not in checkout.ws.out, says=says,
    )


# -----------------------------
# Successful activation
# -----------------------------
for name, options in {
    "activated from another directory": {},
    "sourced three times": {"times": 3},
    "stale variables, set -u": {
        "before": "set -u", "GC_PROJECT_ID": "stale-project", "FX_ZIP_URL": "stale"},
}.items():
    checkout = Checkout()
    check_active(name, checkout, checkout.activate(**options))

checkout = Checkout()
state = checkout.activate(times=2, PYTHONPATH="/x:/y")
check_active("existing PYTHONPATH is kept", checkout, state, pythonpath=["/x", "/y"])

checkout = Checkout()
own = f"{checkout.root}/airflow/dags"
state = checkout.activate(PYTHONPATH=f"/other/airflow/dags:{own}")
check_active(
    "switch from another checkout", checkout, state, pythonpath=["/other/airflow/dags", own])

checkout = Checkout(env=f"# GC_PROJECT_ID=old\n{ID_LINE}\n{URL_LINE}")
check_active("comment, no final newline", checkout, checkout.activate())

checkout = Checkout()
state = checkout.activate(before="set -a", times=2)
check_active("allexport stays on", checkout, state, allexport="on")

# -----------------------------
# Refused before any change
# -----------------------------
check_refused("no .venv", Checkout(venv=None), ".venv not found")
check_refused("broken .venv", Checkout(venv="return 1\n"), "Cannot activate .venv")
check_refused("no .env.local", Checkout(env=None), ".env.local not found")
check_refused("no key", Checkout(key=None), "Credentials file not found")
check_refused("key of another project", Checkout(key=OTHER_ID), f"belongs to project '{OTHER_ID}'")

for name, text in {
    "not JSON": f"{SECRET} is not JSON",
    "no project_id": json.dumps({"private_key": SECRET}),
}.items():
    check_refused(f"key: {name}", Checkout().write(KEY_FILE, text), "Cannot read project_id")

for name, lines, says in (
    ("no FX_ZIP_URL", [ID_LINE], "FX_ZIP_URL missing"),
    ("open quote", [ID_LINE, URL_LINE, f"X='{SECRET}"], "Cannot load"),
    # Bash quotes this line in its error message.
    ("syntax error", [ID_LINE, URL_LINE, f"X={SECRET})"], "Cannot load"),
    ("ID changed by another line", [ID_LINE, URL_LINE, f"printf -v GC_PROJECT_ID {OTHER_ID}"],
     "Another line"),
    ("ID unset by another line", [ID_LINE, URL_LINE, "unset GC_PROJECT_ID"], "Another line"),
):
    check_refused(f".env.local: {name}", Checkout(env="\n".join(lines) + "\n"), says)

# The format rule is duplicated in scripts/lib/common.sh: both must agree.
COMMON_PROBE = 'source "$HOME/../scripts/lib/common.sh"; require_project_id\n'


def check_common(name, env, rc):
    ws = Workspace(stubs=()).write(".env.local", env).write("home/common.sh", COMMON_PROBE)
    check(f"common.sh agrees: {name}", ws.run("home/common.sh"), rc)


FORMAT = "exactly one line"
check_common("valid ID", f"{ID_LINE}\n{URL_LINE}\n", 0)
for name, env, says in (
    ("CRLF", f"{ID_LINE}\r\n{URL_LINE}\r\n", "Windows line endings"),
    ("missing", f"{URL_LINE}\n", FORMAT),
    ("empty", f"GC_PROJECT_ID=\n{URL_LINE}\n", FORMAT),
    ("export", f"export {ID_LINE}\n{URL_LINE}\n", FORMAT),
    ("quotes", f'GC_PROJECT_ID="{PROJECT_ID}"\n{URL_LINE}\n', FORMAT),
    ("spaces", f"GC_PROJECT_ID = {PROJECT_ID}\n{URL_LINE}\n", FORMAT),
    ("trailing comment", f"{ID_LINE} # dev\n{URL_LINE}\n", FORMAT),
    ("duplicate", f"{ID_LINE}\n{ID_LINE}\n{URL_LINE}\n", FORMAT),
    ("second assignment", f"{ID_LINE}\nX=1;GC_PROJECT_ID={OTHER_ID}\n{URL_LINE}\n", FORMAT),
    ("too short", f"GC_PROJECT_ID=ab\n{URL_LINE}\n", FORMAT),
    ("upper case", f"GC_PROJECT_ID=Demo-Project\n{URL_LINE}\n", FORMAT),
):
    check_refused(f"ID format: {name}", Checkout(env=env), says)
    check_common(name, env, 1)

# -----------------------------
# Failures after the checks
# -----------------------------
# The file works when it is checked and fails when it is loaded again.
SECOND_TIME = '[ ! -e "$FLAG" ] || {action}\n: > "$FLAG"\n'


def check_late_failure(name, checkout, says, allexport="off", before=""):
    state = checkout.activate(before=before)
    check(
        f"late failure: {name}, allexport {allexport}", checkout.ws, 1,
        state.get("VIRTUAL_ENV") == "", state.get("allexport") == allexport,
        state.get("helper") == "", checkout.silent,
        "Environment activated" not in checkout.ws.out, says=says,
    )


for name, action in {
    ".env.local fails": "return 1",
    ".env.local changes the ID": f"printf -v GC_PROJECT_ID {OTHER_ID}",
}.items():
    env = f"{ID_LINE}\n{URL_LINE}\n" + SECOND_TIME.replace("{action}", action)
    for allexport, before in (("off", ""), ("on", "set -a")):
        check_late_failure(name, Checkout(env=env), "Cannot load .env.local", allexport, before)

venv = SECOND_TIME.replace("{action}", "return 1") + VENV_ACTIVATE
check_late_failure(".venv fails", Checkout(venv=venv), "Cannot activate .venv, open a new")

# -----------------------------
# Executed instead of sourced
# -----------------------------
checkout = Checkout()
checkout.ws.run("my repo/activate.sh")
check(
    "executed instead of sourced", checkout.ws, 1,
    "Environment activated" not in checkout.ws.out, says="must be sourced",
)

finish()
