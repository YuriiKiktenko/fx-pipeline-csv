#!/usr/bin/env bash
# Sets up the local development environment: Google Cloud resources, local
# configuration files and the Docker stack.
#
# Usage:
#   ./bootstrap_local.sh --create-project   create a new project and set it up
#   ./bootstrap_local.sh                    set up or repair an existing project
#   ./bootstrap_local.sh --check            check everything, change nothing
#
# This script only runs the scripts in scripts/ in order; each of them can also
# be run separately. Safe to rerun: existing resources and files are kept, and
# --create-project continues with the saved GC_PROJECT_ID instead of creating a
# second project.
#
# For later restarts use ./deploy.sh --local.
set -euo pipefail

# shellcheck source=scripts/lib/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/scripts/lib/common.sh"

ENV_FILE="${PROJECT_ROOT}/.env"  # Docker Compose

CREATE_PROJECT=0
PROJECT_ARGS=()
ACCOUNT_ARGS=()

usage() {
  echo "Usage: $(basename "$0") [--create-project] [--billing-account ID] [--new-key] | --check"
  echo "  --create-project       Create a new development project if none is configured"
  echo "  --billing-account ID   Link this billing account without asking"
  echo "  --new-key              Create another service account key if the file is missing"
  echo "  --check                Check everything without changing anything"
}

parse_args() {
  while [[ "$#" -gt 0 ]]; do
    case "$1" in
      --create-project)
        CREATE_PROJECT=1
        shift
        ;;
      --billing-account)
        [[ "$#" -ge 2 ]] || die "--billing-account needs an ID."
        PROJECT_ARGS+=("$1" "$2")
        shift 2
        ;;
      --new-key)
        ACCOUNT_ARGS+=("$1")
        shift
        ;;
      *)
        parse_setup_args "$1"
        shift
        ;;
    esac
  done

  if [[ "$CHECK_ONLY" -eq 1 ]] \
    && [[ "$CREATE_PROJECT" -eq 1 || "${#PROJECT_ARGS[@]}" -gt 0 || "${#ACCOUNT_ARGS[@]}" -gt 0 ]]; then
    die "--check cannot be combined with other options."
  fi
  [[ "$CREATE_PROJECT" -eq 1 ]] || PROJECT_ARGS+=(--existing)
}

run_script() {
  local script="$1"
  shift
  echo ""
  info "${script} $*"
  bash "${PROJECT_ROOT}/${script}" "$@"
}

# Stop before any change if the key file cannot belong to the target project.
check_key_project() {
  local key_project=""
  [[ -e "$KEY_FILE" ]] || return 0
  load_project_id \
    || die "${KEY_FILE} exists, but GC_PROJECT_ID is not set. Set it, or move the key away."
  key_project="$(read_key_project_id "$KEY_FILE")" \
    || die "${KEY_FILE} is not a readable service account key."
  [[ "$key_project" == "$GC_PROJECT_ID" ]] \
    || die "${KEY_FILE} belongs to project '${key_project}', expected '${GC_PROJECT_ID}'. Move it away and rerun."
}

# Create .env with AIRFLOW_UID, or check the existing file without editing it.
ensure_compose_env() {
  local uid="" tmp="" value=""
  uid="$(id -u)"

  if [[ ! -e "$ENV_FILE" ]]; then
    [[ "$CHECK_ONLY" -eq 0 ]] || die "Missing file: ${ENV_FILE}"
    tmp="$(mktemp "${ENV_FILE}.XXXXXX")" || die "Cannot create a file in ${PROJECT_ROOT}."
    if ! sed "s/^AIRFLOW_UID=.*/AIRFLOW_UID=${uid}/" "${ENV_FILE}.example" > "$tmp" \
      || ! mv -n "$tmp" "$ENV_FILE"; then
      rm -f "$tmp"
      die "Cannot create ${ENV_FILE}."
    fi
    rm -f "$tmp"
    info "Created ${ENV_FILE}"
  fi

  # Print only this value: the file may contain passwords.
  value="$(sed -n 's/^AIRFLOW_UID=\([0-9][0-9]*\)[[:space:]]*$/\1/p' "$ENV_FILE")"
  [[ "$value" =~ ^[0-9]+$ ]] \
    || die "${ENV_FILE} must contain one line AIRFLOW_UID=<number>, for example AIRFLOW_UID=${uid}."
  if [[ "$value" != "$uid" ]]; then
    warn "AIRFLOW_UID in .env is ${value}, but your user ID is ${uid}. Files created by Airflow will have another owner."
  fi
}

check_all() {
  local failed=()
  run_script scripts/check_prereqs.sh || die "Prerequisites are not met."
  run_script scripts/create_gcp_project.sh --check || die "The project is not ready."

  (ensure_compose_env) || failed+=(".env")
  run_script scripts/setup_gcs_raw_bucket.sh --check || failed+=("bucket")
  run_script scripts/setup_local_service_account.sh --check || failed+=("service account")
  run_script scripts/setup_bq_schema.sh --check || failed+=("BigQuery")

  echo ""
  [[ "${#failed[@]}" -eq 0 ]] || die "Not ready: $(printf '%s; ' "${failed[@]}")see the messages above."
  info "Google Cloud resources and local files are ready. The Docker stack was not checked."
}

main() {
  parse_args "$@"

  if [[ "$CHECK_ONLY" -eq 1 ]]; then
    check_all
    return 0
  fi

  run_script scripts/check_prereqs.sh
  check_key_project
  ensure_compose_env

  run_script scripts/create_gcp_project.sh "${PROJECT_ARGS[@]}"
  run_script scripts/setup_gcs_raw_bucket.sh
  run_script scripts/setup_local_service_account.sh "${ACCOUNT_ARGS[@]}"
  run_script scripts/setup_bq_schema.sh
  run_script deploy.sh --local

  echo ""
  info "Local environment is ready."
  echo "Airflow UI: http://127.0.0.1:8080 (default login: airflow / airflow)"
  echo "New DAGs start paused: enable fx_csv in the UI before running it."
  echo "For later restarts use: ./deploy.sh --local"
}

main "$@"
