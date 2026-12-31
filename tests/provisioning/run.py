#!/usr/bin/env python3
"""
Run all provisioning tests: static checks, test suites and mutation tests.

    python3 tests/provisioning/run.py

A mutation test breaks one safety rule in a temporary copy of the scripts and
expects the named suite to fail. A crashed suite is always an error, never a
caught mutation.
"""

import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
sys.dont_write_bytecode = True

COMMON = "scripts/lib/common.sh"
BQ = "scripts/setup_bq_schema.sh"
PROJECT = "scripts/create_gcp_project.sh"
ACCOUNT = "scripts/setup_local_service_account.sh"
BUCKET = "scripts/setup_gcs_raw_bucket.sh"
BOOTSTRAP = "bootstrap_local.sh"
ACTIVATE = "activate.sh"

SAVE_ID = (
    '    ensure_env_file "$ENV_LOCAL_FILE"\n'
    '    ensure_env_file "$ENV_DOCKER_FILE"\n'
)
CREATE = "    create_project\n"

# name: (file, original text, broken text, suite that must notice it)
MUTATIONS = {
    "second key is created silently": (
        ACCOUNT, "ALLOW_NEW_KEY=0", "ALLOW_NEW_KEY=1", "test_service_account.py"),
    "granted roles are not confirmed": (
        ACCOUNT, 'retry roles_present "$scope" "$@"', "true", "test_service_account.py"),
    "project label is ignored": (
        COMMON, 'if [[ "$label" != "$DEV_LABEL_VALUE" ]]', "if false", "test_service_account.py"),
    "--check creates the bucket": (
        BUCKET,
        '  [[ "$CHECK_ONLY" -eq 0 ]] || die "Bucket is missing: gs://${BUCKET}"\n', "",
        "test_resources.py"),
    "bucket region is ignored": (
        BUCKET, '[[ "${location,,}" == "$GCP_LOCATION" ]]', "true", "test_resources.py"),
    "empty bq response is accepted": (
        BQ, 'rows="$(run_query "$1")" || return 1',
        'rows="$(run_query "$1")" || return 1; rows="${rows:-[]}"',
        "test_resources.py"),
    "project ID is saved after creation": (
        PROJECT, SAVE_ID + CREATE, CREATE + SAVE_ID, "test_project.py"),
    "bootstrap creates a project by default": (
        BOOTSTRAP,
        '  [[ "$CREATE_PROJECT" -eq 1 ]] || PROJECT_ARGS+=(--existing)\n', "",
        "test_bootstrap.py"),
    "activate.sh accepts a key of another project": (
        ACTIVATE, '[ "$key_project" = "$project_id" ]', "true", "test_activate.py"),
}


class SuiteCrashed(Exception):
    pass


def run_suite(suite, repo, tmp):
    """Return (failed, total, output). Raise if the suite did not finish."""
    result = subprocess.run(
        [sys.executable, "-B", HERE / suite], text=True, capture_output=True,
        env=os.environ | {"PROVISIONING_TEST_REPO": str(repo), "TMPDIR": tmp},
    )
    summary = re.search(r"^--- (\d+)/(\d+) passed$", result.stdout, re.MULTILINE)
    if not summary or result.stderr.strip():
        raise SuiteCrashed(f"exit code {result.returncode}\n{result.stderr[-1500:]}")
    passed, total = int(summary[1]), int(summary[2])
    if total == 0 or result.returncode != (1 if passed < total else 0):
        raise SuiteCrashed(f"exit code {result.returncode} does not match {summary[0]!r}")
    return total - passed, total, result.stdout


def job_static(tmp):
    scripts = [REPO / BOOTSTRAP, *sorted((REPO / "scripts").rglob("*.sh"))]
    commands = [["bash", "-n", script] for script in [*scripts, REPO / ACTIVATE]]
    shellcheck = shutil.which("shellcheck")
    if shellcheck:
        commands.append([shellcheck, "-x", *scripts])
        # activate.sh sources files that exist only on a configured machine.
        commands.append([shellcheck, "--exclude=SC1090,SC1091", REPO / ACTIVATE])
    for command in commands:
        result = subprocess.run(command, cwd=REPO, text=True, capture_output=True)
        if result.returncode:
            return False, "FAIL static checks", result.stdout + result.stderr
    note = "" if shellcheck else " (ShellCheck is not installed, skipped)"
    return True, f"PASS static checks: {len(scripts) + 1} scripts{note}", ""


def job_suite(suite, tmp):
    failed, total, output = run_suite(suite, REPO, tmp)
    details = output[output.find("FAIL "):] if failed else ""
    return not failed, f"{'FAIL' if failed else 'PASS'} {suite}: {total - failed}/{total}", details


def job_mutation(name, tmp):
    file, original, broken, suite = MUTATIONS[name]
    copy = Path(tempfile.mkdtemp(prefix="mutation-", dir=tmp))
    shutil.copytree(
        REPO / "scripts", copy / "scripts", ignore=shutil.ignore_patterns("__pycache__"))
    for extra in (BOOTSTRAP, ACTIVATE, "deploy.sh", ".env.example", ".env.local.example",
                  ".env.docker.example"):
        shutil.copy(REPO / extra, copy)

    text = (copy / file).read_text()
    if text.count(original) != 1:
        return False, f"FAIL mutation is outdated: {name}", f"Update MUTATIONS for {file}."
    (copy / file).write_text(text.replace(original, broken))

    failed, _, _ = run_suite(suite, copy, tmp)
    if failed:
        return True, f"PASS mutation caught: {name}", ""
    return False, f"FAIL mutation not caught: {name}", f"{suite} passed with a broken {file}."


def run_job(job):
    function, *args = job
    try:
        return function(*args)
    except SuiteCrashed as error:
        return False, f"FAIL {args[0]}: suite crashed", str(error)


def main():
    # Turn SIGTERM into an exception so that the temporary directory is removed.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    started = time.monotonic()
    suites = sorted(path.name for path in HERE.glob("test_*.py"))
    workers = max(2, min(6, (os.cpu_count() or 2) // 2))
    ok = True

    with tempfile.TemporaryDirectory(
        prefix="fx-provisioning-run-", ignore_cleanup_errors=True
    ) as tmp:
        jobs = [(job_static, tmp)]
        jobs += [(job_suite, suite, tmp) for suite in suites]
        jobs += [(job_mutation, name, tmp) for name in MUTATIONS]
        pool = ThreadPoolExecutor(workers)
        try:
            for passed, title, details in pool.map(run_job, jobs):
                ok = ok and passed
                print(title, flush=True)
                if details:
                    print("  " + details.strip().replace("\n", "\n  "))
        finally:
            pool.shutdown(cancel_futures=True)

    print(f"--- {'OK' if ok else 'FAILED'} in {time.monotonic() - started:.0f}s")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
