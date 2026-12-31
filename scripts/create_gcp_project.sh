#!/usr/bin/env bash
# Creates or checks the development project: the project itself, its label
# environment=dev, billing, and GC_PROJECT_ID in .env.local and .env.docker.
#
# Usage:
#   ./scripts/create_gcp_project.sh [--billing-account ID]
#   ./scripts/create_gcp_project.sh --existing [--billing-account ID]
#   ./scripts/create_gcp_project.sh --check
#
# Safe to rerun. The project ID is saved to the env files before the project is
# created, so a rerun after a failure continues with the same ID and never
# creates a second project. To choose the ID yourself, set GC_PROJECT_ID in the
# env files first.
#
# With --existing, a missing project is an error and is never created.
#
# An existing project without the label is refused, not changed. Existing env
# files are never edited. The gcloud configuration is not changed.
set -euo pipefail

# shellcheck source=scripts/lib/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

PROJECT_NAME="FX pipeline dev"
BILLING_ACCOUNT=""
EXISTING_ONLY=0

usage() {
  echo "Usage: $(basename "$0") [--existing] [--billing-account ID] | --check"
  echo "  --existing             Set up an existing project, never create one"
  echo "  --billing-account ID   Link this billing account without asking"
  echo "  --check                Check the project without changing anything"
}

parse_args() {
  local pattern='^[0-9A-F]{6}-[0-9A-F]{6}-[0-9A-F]{6}$'
  while [[ "$#" -gt 0 ]]; do
    if [[ "$1" == "--billing-account" ]]; then
      [[ "$#" -ge 2 && "$2" =~ $pattern ]] \
        || die "--billing-account needs an ID like 012345-6789AB-CDEF01."
      BILLING_ACCOUNT="$2"
      shift 2
    elif [[ "$1" == "--existing" ]]; then
      EXISTING_ONLY=1
      shift
    else
      parse_setup_args "$1"
      shift
    fi
  done
}

# -----------------------------
# Project
# -----------------------------

# Return 0 if the project is an active development project and 1 if it is not
# visible. Stop if it exists but must not be used.
check_project() {
  local row="" state="" label=""
  if ! row="$(gcloud projects describe "$GC_PROJECT_ID" \
    --format="csv[no-heading](lifecycleState,labels.${DEV_LABEL_KEY})" 2>/dev/null)"; then
    # A missing project and a missing permission look the same. Rule out login
    # and network problems.
    gcloud projects list --limit=1 --format="value(projectId)" > /dev/null \
      || die "Cannot access Google Cloud. Check the login: gcloud auth login"
    return 1
  fi

  IFS=, read -r state label <<< "$row"
  [[ "$state" == "ACTIVE" ]] || die "Project '${GC_PROJECT_ID}' is not active (state: ${state:-unknown})."
  if [[ "$label" != "$DEV_LABEL_VALUE" ]]; then
    die "Project '${GC_PROJECT_ID}' exists but is not labeled ${DEV_LABEL_KEY}=${DEV_LABEL_VALUE}. If it really is a development project, run: gcloud projects update ${GC_PROJECT_ID} --update-labels=${DEV_LABEL_KEY}=${DEV_LABEL_VALUE}"
  fi
}

create_project() {
  info "Creating project: ${GC_PROJECT_ID}"
  # Not retried: a rerun checks first whether the project was created.
  gcloud projects create "$GC_PROJECT_ID" --name="$PROJECT_NAME" \
    --labels="${DEV_LABEL_KEY}=${DEV_LABEL_VALUE}" --quiet \
    || die "Project creation failed. The ID ${GC_PROJECT_ID} is saved; rerun to continue with it. If the ID is taken, choose another one in the env files."
  retry check_project || die "Project '${GC_PROJECT_ID}' is not visible after creation. Rerun to continue."
}

# -----------------------------
# Billing
# -----------------------------
# These commands take the project as an argument. They are called without
# --project, because the Billing API may not be enabled in the target project.

# Return 0 if billing is enabled and 1 if it is disabled. Return 2 if the state
# is unknown: a failed command, an empty or an unexpected answer.
billing_enabled() {
  local enabled=""
  enabled="$(gcloud billing projects describe "$GC_PROJECT_ID" \
    --format="value(billingEnabled)")" || return 2
  case "${enabled,,}" in
    true) return 0 ;;
    false) return 1 ;;
    *) return 2 ;;
  esac
}

# Set BILLING_ACCOUNT to an open account: the given one or the user's choice.
select_billing_account() {
  local rows="" id="" name="" choice="" i
  local -a ids=() names=()

  rows="$(gcloud billing accounts list --filter="open=true" \
    --format="csv[no-heading](name.basename(),displayName)")" \
    || die "Cannot list billing accounts."
  while IFS=, read -r id name; do
    if [[ -n "$id" ]]; then
      ids+=("$id")
      names+=("$name")
    fi
  done <<< "$rows"
  [[ "${#ids[@]}" -gt 0 ]] || die "No open billing account is available to this user."

  if [[ -n "$BILLING_ACCOUNT" ]]; then
    [[ " ${ids[*]} " == *" ${BILLING_ACCOUNT} "* ]] \
      || die "Billing account ${BILLING_ACCOUNT} is not open or not accessible."
    return 0
  fi

  [[ -t 0 ]] || die "No terminal to choose a billing account. Use --billing-account ID."

  echo "Open billing accounts:"
  for i in "${!ids[@]}"; do
    echo "  [$((i + 1))] ${ids[i]} ${names[i]}"
  done
  read -r -p "Account to link (1-${#ids[@]}), anything else cancels: " choice || choice=""
  if ! [[ "$choice" =~ ^[1-9][0-9]{0,2}$ ]] || [[ "$choice" -gt "${#ids[@]}" ]]; then
    die "Cancelled: no billing account selected."
  fi
  BILLING_ACCOUNT="${ids[choice - 1]}"
}

link_billing() {
  info "Linking billing account ${BILLING_ACCOUNT}"
  gcloud billing projects link "$GC_PROJECT_ID" \
    --billing-account="$BILLING_ACCOUNT" --quiet > /dev/null \
    || die "Cannot link billing. The project exists; rerun to continue."
  retry billing_enabled || die "Billing is still not enabled. Rerun to continue."
}

ensure_billing() {
  local status=0
  billing_enabled || status=$?
  case "$status" in
    0)
      info "Billing is enabled."
      if [[ -n "$BILLING_ACCOUNT" ]]; then
        warn "Billing was already linked; --billing-account is ignored."
      fi
      ;;
    1)
      [[ "$CHECK_ONLY" -eq 0 ]] || die "Billing is not enabled."
      select_billing_account
      link_billing
      ;;
    *)
      die "Cannot read the billing state of '${GC_PROJECT_ID}'."
      ;;
  esac
}

# -----------------------------
# Main flow
# -----------------------------
main() {
  parse_args "$@"
  require_cmd gcloud
  require_cmd python3

  if ! load_project_id; then
    [[ "$CHECK_ONLY" -eq 0 ]] || die "GC_PROJECT_ID is not set in .env.local or .env.docker."
    [[ "$EXISTING_ONLY" -eq 0 ]] || die "GC_PROJECT_ID is not set. Set it in .env.local, or create a new project instead."
    GC_PROJECT_ID="$(python3 -I -c 'import secrets; print("fxp" + secrets.token_hex(7))')" \
      || die "Cannot generate a project ID."
    validate_project_id "$GC_PROJECT_ID"
  fi
  check_env_file "$ENV_LOCAL_FILE"
  check_env_file "$ENV_DOCKER_FILE"
  info "Target project: ${GC_PROJECT_ID}"

  if check_project; then
    info "Project exists and is labeled ${DEV_LABEL_KEY}=${DEV_LABEL_VALUE}."
    ensure_env_file "$ENV_LOCAL_FILE"
    ensure_env_file "$ENV_DOCKER_FILE"
    ensure_billing
  else
    [[ "$CHECK_ONLY" -eq 0 && "$EXISTING_ONLY" -eq 0 ]] \
      || die "Project '${GC_PROJECT_ID}' does not exist or is not accessible."
    # Settle everything that can fail before creating the project.
    select_billing_account
    ensure_env_file "$ENV_LOCAL_FILE"
    ensure_env_file "$ENV_DOCKER_FILE"
    create_project
    link_billing
  fi

  info "Project is ready: ${GC_PROJECT_ID}"
}

main "$@"
