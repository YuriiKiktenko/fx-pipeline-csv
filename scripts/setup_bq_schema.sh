#!/usr/bin/env bash
# Creates or checks the BigQuery datasets and base tables of the development
# project. The expected schema is defined in scripts/sql/bq_schema.sql.
#
# Usage:
#   ./scripts/setup_bq_schema.sh           create missing datasets and tables
#   ./scripts/setup_bq_schema.sh --check   check only, change nothing
#
# The target project comes from .env.local and .env.docker. It must be labeled
# environment=dev. Uses the gcloud user login, not the service account key.
# Existing objects are never changed: a different definition is an error.
set -euo pipefail

# shellcheck source=scripts/lib/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

SQL_FILE="${PROJECT_ROOT}/scripts/sql/bq_schema.sql"
COMPARE_SCRIPT="${PROJECT_ROOT}/scripts/lib/compare_bq_schema.py"

# Exit codes of compare_bq_schema.py
SCHEMA_OK=0
SCHEMA_MISSING=3
SCHEMA_DIFFERENT=4

usage() {
  echo "Usage: $(basename "$0") [--check]"
  echo "  --check   Compare datasets and tables without changing anything"
}

# Run a query. bq prints errors to stdout, so show the output on failure.
run_query() {
  local output=""
  if ! output="$(bq_target --quiet --headless --format=json query \
    --use_legacy_sql=false --max_rows=10000 "$@")"; then
    echo "$output" >&2
    return 1
  fi
  printf '%s\n' "$output"
}

# Run a query and print its rows as a JSON list. No rows are printed as [], so an
# empty or invalid response is an error, not an empty result.
read_rows() {
  local rows=""
  rows="$(run_query "$1")" || return 1
  python3 -I -c '
import json, sys
try:
    valid = isinstance(json.loads(sys.argv[1]), list)
except ValueError:
    valid = False
sys.exit(0 if valid else "ERROR: bq did not return a JSON list.")
' "$rows" || return 1
  printf '%s\n' "$rows"
}

# Print a query for the tables of the existing datasets that must contain tables
# according to the SQL file. Prints nothing if there are no such datasets.
# Argument: JSON rows of SCHEMATA.
build_tables_query() {
  # The backticks belong to the SQL text.
  # shellcheck disable=SC2016
  python3 -I -c '
import json, re, sys
with open(sys.argv[1], encoding="utf-8") as f:
    expected = re.findall(r"^CREATE TABLE IF NOT EXISTS (\w+)\.", f.read(), re.M)
existing = {row["schema_name"] for row in json.loads(sys.argv[2])}
print(" UNION ALL ".join(
    f"SELECT ddl FROM `{name}`.INFORMATION_SCHEMA.TABLES WHERE table_type = \"BASE TABLE\""
    for name in sorted(set(expected) & existing)
))
' "$SQL_FILE" "$1"
}

# Compare the project with the SQL file. Sets SCHEMA_STATUS.
#
# Tables are read per dataset: the regional TABLES view needs permissions for
# the whole project, which even a project owner may not have. Tables of a missing
# dataset are reported as missing. A failed query is always an error.
compare_schema() {
  local schemata="" query="" tables="[]" actual=""
  schemata="$(read_rows \
    "SELECT schema_name, ddl FROM \`region-${GCP_LOCATION}\`.INFORMATION_SCHEMA.SCHEMATA")" \
    || die "Cannot list BigQuery datasets."
  query="$(build_tables_query "$schemata")" \
    || die "Cannot prepare the query for BigQuery tables."
  if [[ -n "$query" ]]; then
    tables="$(read_rows "$query")" || die "Cannot list BigQuery tables."
  fi
  actual="$(python3 -I -c \
    'import json, sys; print(json.dumps(json.loads(sys.argv[1]) + json.loads(sys.argv[2])))' \
    "$schemata" "$tables")" || die "Cannot combine the BigQuery metadata."

  SCHEMA_STATUS=0
  python3 -I "$COMPARE_SCRIPT" "$SQL_FILE" <<< "$actual" || SCHEMA_STATUS=$?

  case "$SCHEMA_STATUS" in
    "$SCHEMA_OK"|"$SCHEMA_MISSING") ;;
    "$SCHEMA_DIFFERENT")
      die "Existing objects differ from ${SQL_FILE}. Nothing was changed by this check; fix them manually."
      ;;
    *)
      die "Schema comparison failed."
      ;;
  esac
}

main() {
  parse_setup_args "$@"
  require_cmd gcloud
  require_cmd bq
  require_cmd python3
  [[ -f "$SQL_FILE" ]] || die "Missing file: ${SQL_FILE}"

  require_project_id
  require_dev_project
  ensure_api bigquery.googleapis.com

  info "Comparing BigQuery with the expected schema"
  compare_schema
  if [[ "$SCHEMA_STATUS" -eq "$SCHEMA_OK" ]]; then
    info "BigQuery schema is ready."
    return 0
  fi

  [[ "$CHECK_ONLY" -eq 0 ]] || die "Some datasets or tables are missing."

  info "Creating missing datasets and tables"
  run_query < "$SQL_FILE" > /dev/null || die "Cannot apply ${SQL_FILE}."

  info "Verifying the result"
  compare_schema
  [[ "$SCHEMA_STATUS" -eq "$SCHEMA_OK" ]] \
    || die "Some datasets or tables are still missing."
  info "BigQuery schema is ready."
}

main "$@"
