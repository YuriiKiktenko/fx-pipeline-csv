# Provisioning tests

Offline tests for `bootstrap_local.sh`, `scripts/` and `activate.sh`.

- **Provisioning scripts:** can be rerun after a failure, do not create a second
  project or key, keep existing files, refuse projects without the
  `environment=dev` label, and change nothing with `--check`.
- **`activate.sh`:** sets the expected environment, can be sourced repeatedly,
  refuses a key of another project and an invalid `.env.local`, and leaves the
  current shell open and unchanged when a check fails. Its `GC_PROJECT_ID`
  format must agree with `scripts/lib/common.sh`.

## Run

From the repository root:

```bash
python3 tests/provisioning/run.py
```

Requires Linux, Bash and Python 3.12. No packages, credentials or network
access are needed. ShellCheck is used if it is installed.

To run one suite: `python3 tests/provisioning/test_bootstrap.py`.

## What runs

| Part | Purpose |
|---|---|
| Static checks | `bash -n` and ShellCheck |
| `test_*.py` | behavior of the scripts, including a failure at each bootstrap step |
| Mutation tests in `run.py` | break one safety rule in a copy of the scripts and expect a suite to fail |

## Isolation

Every test runs in a temporary copy of the scripts with its own `HOME`, env
files and `PATH`. The `PATH` contains only basic tools and the stubs from
`stubs/`, so the real `git`, `gcloud`, `bq` and `docker` cannot be called. Real env
files and keys are not read. Temporary directories are removed at the end.

`activate.sh` is sourced in an interactive Bash with a fictitious key and a stub
of the virtual environment, so uv and installed packages are not needed.

The stubs are strict: an unknown command, flag or output format fails the test.

## Limits

The stubs imitate the expected behavior of `gcloud`, `bq` and `docker`. The
tests do not prove that the real tools behave the same way. The same applies to
the virtual environment stub. VS Code (F5) is not tested.

If a script changes, a mutation may be reported as outdated. Update its text in
`MUTATIONS` in `run.py`.
