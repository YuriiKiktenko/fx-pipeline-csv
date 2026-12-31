"""setup_local_service_account.sh: account, roles and key."""

import json

from harness import (
    KEY_FILE, PROJECT_ID, SA_EMAIL, SETUP_ACCOUNT, SETUP_BUCKET, Workspace, check, finish,
)

IAM_API = "iam.googleapis.com"
SECRET = "SECRET-MARKER"  # must never appear in the output
KEY = {
    "type": "service_account",
    "project_id": PROJECT_ID,
    "private_key_id": "key1",
    "private_key": f"-----BEGIN PRIVATE KEY-----\n{SECRET}\n-----END PRIVATE KEY-----\n",
    "client_email": SA_EMAIL,
    "token_uri": "https://example.test/token",
}


def ready(**state):
    """A development project with the raw bucket."""
    return Workspace().write_env().add_project().add_bucket().update(**state)


def account(*keys, disabled=False):
    return {SA_EMAIL: {"disabled": disabled, "keys": list(keys)}}


# Creation and reruns
ws = ready().run(SETUP_ACCOUNT)
check(
    "new account", ws, 0,
    ws.calls("keys create") == 1,
    ws.calls("add-iam") == 3,
    (ws.dir / KEY_FILE).stat().st_mode & 0o777 == 0o600,
    "BEGIN" not in ws.out,
)
before = ws.snapshot()
ws.run(SETUP_ACCOUNT)
check("rerun changes nothing", ws, 0, ws.read_only, ws.snapshot() == before)
ws.run(SETUP_ACCOUNT, "--check")
check("--check: ready", ws, 0, ws.read_only, ws.snapshot() == before)

# --check never changes anything
for name, state in {
    "API disabled": {},
    "account missing": {"apis": [IAM_API]},
}.items():
    ws = ready(**state)
    before = ws.snapshot()
    ws.run(SETUP_ACCOUNT, "--check")
    check(f"--check: {name}", ws, 1, ws.read_only, ws.snapshot() == before)

ws = ready(apis=[IAM_API], accounts=account())
before = ws.snapshot()
ws.run(SETUP_ACCOUNT, "--check")
check(
    "--check: roles and key missing", ws, 1,
    ws.read_only, ws.snapshot() == before,
    ws.out.count("Missing role") == 3, "Key file is missing" in ws.out,
)

# A key is never created twice silently
ws = ready(fail={"keys create": ["before", 1]}).run(SETUP_ACCOUNT)
check("key creation fails", ws, 1, ws.calls("keys create") == 1, says="no new key was found")
ws.run(SETUP_ACCOUNT)
check("  rerun creates one key", ws, 0, ws.state["accounts"][SA_EMAIL]["keys"] == ["key1"])

ws = ready(fail={"keys create": ["after", 1]}).run(SETUP_ACCOUNT)
check(
    "key creation fails and leaves a key", ws, 1,
    ws.calls("keys create") == 1, says="new key exists in Google Cloud: key1",
)

ws = Workspace().write_env().add_project().run(SETUP_BUCKET).run(SETUP_ACCOUNT)
(ws.dir / KEY_FILE).unlink()
before = ws.snapshot()
ws.run(SETUP_ACCOUNT)
check(
    "lost key file", ws, 1,
    ws.calls("keys create") == 0, ws.snapshot() == before, says="--new-key",
)
ws.run(SETUP_ACCOUNT, "--check")
check("  --check", ws, 1, ws.read_only)
ws.run(SETUP_ACCOUNT, "--new-key")
check("  --new-key", ws, 0, ws.state["accounts"][SA_EMAIL]["keys"] == ["key1", "key2"])
ws.run(SETUP_ACCOUNT, "--new-key")
check("  --new-key with a valid file", ws, 0, ws.calls("keys create") == 0)

# Roles and account state
ws = ready(fail={"add-iam": ["before", 2]}).run(SETUP_ACCOUNT)
check("role grant is retried", ws, 0)

ws = ready(iam_ignored=True).run(SETUP_ACCOUNT)
check(
    "role not confirmed in the policy", ws, 1,
    ws.calls("keys create") == 0, says="does not contain the granted roles",
)

ws = ready(fail={"sa create": ["after", 1]}).run(SETUP_ACCOUNT)
first_rc = ws.rc
ws.run(SETUP_ACCOUNT)
check("partial account creation, rerun", ws, 0, first_rc == 1, len(ws.state["accounts"]) == 1)

ws = Workspace().write_env().add_project().run(SETUP_ACCOUNT)
check("bucket missing", ws, 1, not ws.state["accounts"], says="setup_gcs_raw_bucket")

ws = ready(accounts=account(disabled=True)).run(SETUP_ACCOUNT)
check("disabled account", ws, 1, ws.calls("keys create") == 0)

ws = ready().add_project(label="prod")
before = ws.snapshot()
ws.run(SETUP_ACCOUNT)
check("unlabeled project", ws, 1, ws.read_only, ws.snapshot() == before)

# Existing key files are validated before any cloud call
for name, change in {
    "other project": {"project_id": "other-project"},
    "other account": {"client_email": "a@example.test"},
    "no private key": {"private_key": None},
    "malformed private key": {"private_key": SECRET},
    "wrong type": {"type": "user"},
}.items():
    ws = ready(accounts=account("key1")).write(KEY_FILE, json.dumps(KEY | change))
    before = ws.snapshot()
    ws.run(SETUP_ACCOUNT)
    check(
        f"key file rejected: {name}", ws, 1,
        ws.log == "", ws.snapshot() == before, SECRET not in ws.out,
    )

ws = ready().write(KEY_FILE, "{broken " + SECRET).run(SETUP_ACCOUNT)
check("key file rejected: invalid JSON", ws, 1, ws.log == "", SECRET not in ws.out)

ws = ready(accounts=account("key9")).write(KEY_FILE, json.dumps(KEY)).run(SETUP_ACCOUNT)
check("key is not registered", ws, 1, ws.calls("keys create") == 0, says="not registered")

ws = ready().write(KEY_FILE, json.dumps(KEY)).run(SETUP_ACCOUNT)
check("key without an account", ws, 1, not ws.state["accounts"])

finish()
