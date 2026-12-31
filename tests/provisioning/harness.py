"""
Isolated workspaces for testing the provisioning scripts.

Each Workspace is a temporary copy of the scripts with its own HOME, env files
and PATH. The PATH holds only basic tools and the stubs, so the real gcloud,
bq, docker, git and ssh cannot be reached. Real env files and keys are never
copied.
"""

import atexit
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
# run.py overrides the repository to test deliberately broken copies.
REPO = Path(os.environ.get("PROVISIONING_TEST_REPO", HERE.parents[1]))

SCRIPT_FILES = [
    "bootstrap_local.sh",
    "deploy.sh",
    ".env.example",
    ".env.local.example",
    ".env.docker.example",
]
TOOLS = (
    "bash env dirname basename cat grep sed mktemp mv rm mkdir find python3 "
    "sleep chmod id uname nproc df"
).split()

# Fictitious values.
PROJECT_ID = "demo-project-1"
BILLING_ID = "012345-6789AB-CDEF01"
BUCKET = f"fx-raw-{PROJECT_ID}"
SA_EMAIL = f"fx-pipeline-dev@{PROJECT_ID}.iam.gserviceaccount.com"
KEY_FILE = "secrets/service-account.json"

CREATE_PROJECT = "scripts/create_gcp_project.sh"
SETUP_BUCKET = "scripts/setup_gcs_raw_bucket.sh"
SETUP_ACCOUNT = "scripts/setup_local_service_account.sh"
SETUP_BQ = "scripts/setup_bq_schema.sh"
CHECK_PREREQS = "scripts/check_prereqs.sh"
BOOTSTRAP = "bootstrap_local.sh"
BILLING = ("--billing-account", BILLING_ID)

# Stub log lines that change cloud resources or containers.
MUTATION = (
    r"(?m)^gcloud .*(create|enable |link|add-iam|update|delete)"
    r"|^bq APPLY|^docker compose (up|build|run)"
)

_root = tempfile.TemporaryDirectory(prefix="fx-provisioning-", ignore_cleanup_errors=True)
atexit.register(_root.cleanup)

_total = 0
_failed = 0


class Workspace:
    def __init__(self, stubs=("git", "gcloud", "bq", "docker")):
        self.dir = Path(tempfile.mkdtemp(dir=_root.name))
        shutil.copytree(
            REPO / "scripts", self.dir / "scripts",
            ignore=shutil.ignore_patterns("__pycache__"),
        )
        for name in SCRIPT_FILES:
            shutil.copy(REPO / name, self.dir)
        for name in ("bin", "stub", "home"):
            (self.dir / name).mkdir()
        for tool in TOOLS:
            path = shutil.which(tool, path="/usr/bin:/bin")
            if not path:
                sys.exit(f"Required tool not found: {tool}")
            (self.dir / "bin" / tool).symlink_to(path)
        for stub in stubs:
            shutil.copy(HERE / "stubs" / stub, self.dir / "bin")

        self.out = self.log = ""
        self.rc = None
        self._save({
            "projects": {}, "foreign": [], "billing_accounts": [[BILLING_ID, "Test, Inc"]],
            "apis": [], "buckets": {}, "policy": {}, "accounts": {}, "bq": {},
            "login": True, "iam_ignored": False, "fail": {},
        })

    # Simulated cloud state
    @property
    def state(self):
        return json.loads((self.dir / "stub/state.json").read_text())

    def _save(self, state):
        (self.dir / "stub/state.json").write_text(json.dumps(state))

    def update(self, **values):
        self._save(self.state | values)
        return self

    def add_project(self, **values):
        state = self.state
        project = {"state": "ACTIVE", "label": "dev", "billing": True}
        state["projects"][PROJECT_ID] = project | values
        state["policy"].setdefault(PROJECT_ID, [])
        self._save(state)
        return self

    def add_bucket(self):
        state = self.state
        state["buckets"][BUCKET] = ["EUROPE-WEST1", True]
        state["policy"][BUCKET] = []
        self._save(state)
        return self

    # Local files
    def write(self, name, text):
        path = self.dir / name
        path.parent.mkdir(exist_ok=True)
        with open(path, "w", newline="") as f:
            f.write(text)
        return self

    def write_env(self, project_id=PROJECT_ID):
        for name in (".env.local", ".env.docker"):
            self.write(name, f"GC_PROJECT_ID={project_id}\nFX_ZIP_URL=u\n")
        return self

    def read(self, name):
        return (self.dir / name).read_text()

    def exists(self, name):
        return os.path.lexists(self.dir / name)

    def env_id(self, name=".env.local"):
        """GC_PROJECT_ID from an env file, or None."""
        match = self.exists(name) and re.search(
            r"^GC_PROJECT_ID=(.*)$", self.read(name), re.MULTILINE
        )
        return match[1] if match else None

    def snapshot(self):
        """All local files with modes, and the simulated cloud state."""
        files = {}
        for path in self.dir.rglob("*"):
            if path.is_file() and path.relative_to(self.dir).parts[0] not in ("bin", "stub"):
                files[str(path)] = (path.read_bytes(), path.stat().st_mode)
        state = self.state
        del state["fail"]
        return files, state

    # Execution
    def run(self, script, *args, env=None, cwd=None, stdin=subprocess.DEVNULL):
        log = self.dir / "stub/log"
        log.write_text("")
        result = subprocess.run(
            [self.dir / "bin/bash", self.dir / script, *args],
            stdin=stdin, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, timeout=120, cwd=cwd or self.dir,
            env={
                "PATH": str(self.dir / "bin"),
                "HOME": str(self.dir / "home"),
                "TMPDIR": str(self.dir / "home"),
                "STUB_DIR": str(self.dir / "stub"),
                "RETRY_DELAY": "0",
            } | (env or {}),
        )
        self.log, self.out, self.rc = log.read_text(), result.stdout, result.returncode
        return self

    def calls(self, pattern):
        """Number of matching stub calls in the last run."""
        return len(re.findall(pattern, self.log))

    @property
    def read_only(self):
        """True if the last run made no changing call."""
        return self.calls(MUTATION) == 0


def check(name, ws, rc, *conditions, says=None):
    """Check the last run: exit code, extra conditions and expected text."""
    global _total, _failed
    _total += 1
    problems = []
    if ws.rc != rc:
        problems.append(f"exit code {ws.rc}, expected {rc}")
    if "UNKNOWN" in ws.log:
        problems.append("unknown stub call")
    if "Traceback" in ws.out or "unbound variable" in ws.out:
        problems.append("script crashed")
    if says and says not in ws.out:
        problems.append(f"missing text {says!r}")
    problems += [f"condition {i} is false" for i, ok in enumerate(conditions, 1) if not ok]

    if problems:
        _failed += 1
        print(f"FAIL {name}: {'; '.join(problems)}")
        for title, text in (("output", ws.out), ("stub log", ws.log)):
            print(f"  {title}:\n    " + text[-900:].replace("\n", "\n    "))
    else:
        print(f"PASS {name}")


def finish():
    """Print the summary that run.py relies on, and exit."""
    print(f"--- {_total - _failed}/{_total} passed")
    sys.exit(1 if _failed else 0)
