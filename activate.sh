#!/usr/bin/env bash
# Usage: source activate.sh

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  echo "❌ This script must be sourced: source activate.sh"
  exit 1
fi

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Check everything first. The subshell keeps the current shell open and
# unchanged if a check fails.
(
  fail() { echo "❌ $*"; exit 1; }
  env_file="$PROJECT_ROOT/.env.local"
  key_file="$PROJECT_ROOT/secrets/service-account.json"

  [ -f "$PROJECT_ROOT/.venv/bin/activate" ] || fail ".venv not found at $PROJECT_ROOT/.venv"
  [ -f "$env_file" ] || fail ".env.local not found (create it from .env.local.example)"
  [ -f "$key_file" ] || fail "Credentials file not found: $key_file"

  # Same GC_PROJECT_ID format as in scripts/lib/common.sh
  ! grep -q $'\r' "$env_file" || fail ".env.local has Windows line endings, convert it to LF"
  line="$(grep -vE '^[[:space:]]*#' "$env_file" \
    | grep -E '(^|[^A-Za-z0-9_])GC_PROJECT_ID[[:space:]]*[+:]?=')"
  [[ "$line" =~ ^GC_PROJECT_ID=[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]] \
    || fail ".env.local must contain exactly one line GC_PROJECT_ID=my-project-id (no export, quotes, spaces or comments)"
  project_id="${line#GC_PROJECT_ID=}"

  # Errors are hidden because they can quote the file
  source "$PROJECT_ROOT/.venv/bin/activate" >/dev/null 2>&1 || fail "Cannot activate .venv, recreate it"
  unset GC_PROJECT_ID FX_ZIP_URL
  source "$env_file" >/dev/null 2>&1 || fail "Cannot load .env.local (check its syntax)"
  [ "${GC_PROJECT_ID:-}" = "$project_id" ] || fail "Another line of .env.local changes GC_PROJECT_ID"
  [ -n "${FX_ZIP_URL:-}" ] || fail "FX_ZIP_URL missing (check .env.local)"

  key_project="$("$PROJECT_ROOT/.venv/bin/python" -I -c \
    'import json, sys; print(json.load(open(sys.argv[1]))["project_id"])' "$key_file" 2>/dev/null)" \
    || fail "Cannot read project_id from $key_file (invalid key or broken .venv)"
  [ "$key_project" = "$project_id" ] \
    || fail "The key belongs to project '$key_project', but GC_PROJECT_ID is '$project_id'"
) || return 1

cd "$PROJECT_ROOT" || { echo "❌ cannot cd to $PROJECT_ROOT"; return 1; }

echo "Project root: $PROJECT_ROOT"

# Activate venv
source "$PROJECT_ROOT/.venv/bin/activate" || { echo "❌ Cannot activate .venv, open a new terminal"; return 1; }

# Load env vars and restore the allexport option. The project must still be the
# one checked above.
case $- in *a*) _fx_restore="set -a" ;; *) _fx_restore="set +a" ;; esac
set -a
if ! source "$PROJECT_ROOT/.env.local" >/dev/null 2>&1 \
  || ! grep -qxF "GC_PROJECT_ID=${GC_PROJECT_ID:-}" "$PROJECT_ROOT/.env.local"; then
  $_fx_restore
  unset _fx_restore
  deactivate
  echo "❌ Cannot load .env.local, open a new terminal"
  return 1
fi
$_fx_restore
unset _fx_restore

# Ensure PYTHONPATH starts with airflow/dags of this checkout
case "${PYTHONPATH:-}:" in
  "$PROJECT_ROOT/airflow/dags:"*) ;;
  *) PYTHONPATH="$PROJECT_ROOT/airflow/dags${PYTHONPATH:+:$PYTHONPATH}" ;;
esac
export PYTHONPATH

# dbt
export DBT_PROFILES_DIR="$PROJECT_ROOT/dbt"

# creds path
export GOOGLE_APPLICATION_CREDENTIALS="$PROJECT_ROOT/secrets/service-account.json"

echo "✅ Environment activated"
echo "   GOOGLE_APPLICATION_CREDENTIALS=$GOOGLE_APPLICATION_CREDENTIALS"
echo "   PYTHONPATH=$PYTHONPATH"
echo "   DBT_PROFILES_DIR=$DBT_PROFILES_DIR"
