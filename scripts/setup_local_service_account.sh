#!/usr/bin/env bash
# Creates or checks the development service account, its roles and the local key
# file secrets/service-account.json.
#
# Usage:
#   ./scripts/setup_local_service_account.sh           create what is missing
#   ./scripts/setup_local_service_account.sh --check   check only, change nothing
#   ./scripts/setup_local_service_account.sh --new-key
#       allow another key if the account already has one but the file is missing
#
# The target project comes from .env.local and .env.docker. It must be labeled
# environment=dev. Uses the gcloud user login.
# The raw bucket must exist: run ./scripts/setup_gcs_raw_bucket.sh first.
#
# An existing key file is never overwritten. If it belongs to another account
# or project, the script stops before any change in Google Cloud.
set -euo pipefail

# shellcheck source=scripts/lib/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

SA_NAME="fx-pipeline-dev"
PROJECT_ROLES=(roles/bigquery.dataEditor roles/bigquery.jobUser)
BUCKET_ROLES=(roles/storage.objectAdmin)

PROBLEMS=0
ALLOW_NEW_KEY=0

usage() {
  echo "Usage: $(basename "$0") [--check | --new-key]"
  echo "  --check     Check the account, roles and key without changing anything"
  echo "  --new-key   Create another key if the account already has one"
}

parse_args() {
  local arg
  for arg in "$@"; do
    if [[ "$arg" == "--new-key" ]]; then
      ALLOW_NEW_KEY=1
    else
      parse_setup_args "$arg"
    fi
  done
}

# -----------------------------
# Local key file
# -----------------------------

# Check that the key file has the fields the Google client libraries need.
# Prints only the name of a wrong field, never a value. This does not prove
# that the private key works.
check_key_structure() {
  local problem=""
  problem="$(python3 -I -c '
import json, sys
try:
    with open(sys.argv[1], encoding="utf-8") as f:
        key = json.load(f)
except (OSError, ValueError):
    sys.exit("not readable JSON")
if not isinstance(key, dict):
    sys.exit("not a JSON object")
for name in ("type", "project_id", "private_key_id", "private_key",
             "client_email", "token_uri"):
    if not isinstance(key.get(name), str) or not key[name].strip():
        sys.exit("missing or empty field: " + name)
if key["type"] != "service_account":
    sys.exit("unexpected value of field: type")
pem = key["private_key"].strip()
if not (pem.startswith("-----BEGIN PRIVATE KEY-----")
        and pem.endswith("-----END PRIVATE KEY-----")):
    sys.exit("unexpected format of field: private_key")
' "$KEY_FILE" 2>&1)" \
    || die "${KEY_FILE} is not a usable service account key (${problem}). Move it away and rerun."
}

# Print one non-secret field of the key file.
read_key_field() {
  case "$1" in
    client_email|private_key_id) ;;
    *) return 1 ;;
  esac
  python3 -I -c '
import json, sys
try:
    with open(sys.argv[1], encoding="utf-8") as f:
        value = json.load(f)[sys.argv[2]]
except (OSError, ValueError, KeyError, TypeError):
    sys.exit(1)
if not isinstance(value, str) or not value:
    sys.exit(1)
print(value)
' "$KEY_FILE" "$1"
}

# Stop if an existing key file is malformed or belongs to another project or
# account.
check_local_key() {
  local key_project="" key_email=""
  [[ -e "$KEY_FILE" ]] || return 0
  check_key_structure

  key_project="$(read_key_project_id "$KEY_FILE")" \
    || die "${KEY_FILE} is not a readable service account key."
  [[ "$key_project" == "$GC_PROJECT_ID" ]] \
    || die "${KEY_FILE} belongs to project '${key_project}', expected '${GC_PROJECT_ID}'. Move it away and rerun."

  key_email="$(read_key_field client_email)" \
    || die "${KEY_FILE} has no client_email."
  [[ "$key_email" == "$SA_EMAIL" ]] \
    || die "${KEY_FILE} belongs to '${key_email}', expected '${SA_EMAIL}'. Move it away and rerun."
}

# -----------------------------
# Service account
# -----------------------------
ensure_account() {
  local row="" email="" disabled=""
  row="$(gcloud_target iam service-accounts list \
    --filter="email=${SA_EMAIL}" --format="csv[no-heading](email,disabled)")" \
    || die "Cannot list service accounts."

  if [[ -n "$row" ]]; then
    IFS=, read -r email disabled <<< "$row"
    [[ "$email" == "$SA_EMAIL" ]] || die "Unexpected account in the response: '${email}'."
    [[ "${disabled,,}" != "true" ]] || die "Service account is disabled: ${SA_EMAIL}"
    info "Service account exists: ${SA_EMAIL}"
    return 0
  fi

  # A key of a deleted account stays invalid even if the account is recreated.
  [[ ! -e "$KEY_FILE" ]] \
    || die "${KEY_FILE} exists, but its account ${SA_EMAIL} does not. Move the key away and rerun."
  [[ "$CHECK_ONLY" -eq 0 ]] || die "Service account is missing: ${SA_EMAIL}"

  info "Creating service account: ${SA_EMAIL}"
  gcloud_target iam service-accounts create "$SA_NAME" \
    --display-name="FX Pipeline (development)" --quiet \
    || die "Cannot create the service account."
}

# -----------------------------
# Roles
# -----------------------------

# Print the roles granted to the account directly and without conditions.
# Scope: project or bucket.
current_roles() {
  local scope="$1" policy=""
  case "$scope" in
    project)
      policy="$(gcloud_target projects get-iam-policy "$GC_PROJECT_ID" --format=json)" || return 1
      ;;
    bucket)
      policy="$(gcloud_target storage buckets get-iam-policy "gs://${BUCKET}" --format=json)" || return 1
      ;;
    *)
      return 1
      ;;
  esac
  python3 -I -c '
import json, sys
try:
    for binding in json.load(sys.stdin).get("bindings", []):
        if sys.argv[1] in binding.get("members", []) and not binding.get("condition"):
            print(binding["role"])
except (ValueError, KeyError, TypeError, AttributeError):
    sys.exit(1)
' "serviceAccount:${SA_EMAIL}" <<< "$policy"
}

# The commands print the whole policy, so hide their normal output.
grant_role() {
  local scope="$1" role="$2"
  case "$scope" in
    project)
      gcloud_target projects add-iam-policy-binding "$GC_PROJECT_ID" \
        --member="serviceAccount:${SA_EMAIL}" --role="$role" \
        --condition=None --quiet > /dev/null
      ;;
    bucket)
      gcloud_target storage buckets add-iam-policy-binding "gs://${BUCKET}" \
        --member="serviceAccount:${SA_EMAIL}" --role="$role" \
        --quiet > /dev/null
      ;;
    *)
      return 1
      ;;
  esac
}

# Read the policy again and check that it contains all given roles.
roles_present() {
  local scope="$1" current="" role=""
  shift
  current="$(current_roles "$scope")" || return 1
  for role in "$@"; do
    grep -qxF -- "$role" <<< "$current" || return 1
  done
}

# Usage: ensure_roles project|bucket ROLE...
ensure_roles() {
  local scope="$1" current="" role="" granted=0
  shift
  current="$(current_roles "$scope")" || die "Cannot read the ${scope} IAM policy."

  for role in "$@"; do
    if grep -qxF -- "$role" <<< "$current"; then
      info "Role on ${scope}: ${role}"
    elif [[ "$CHECK_ONLY" -eq 1 ]]; then
      warn "Missing role on ${scope}: ${role}"
      PROBLEMS=1
    else
      info "Granting role on ${scope}: ${role}"
      retry grant_role "$scope" "$role" || die "Cannot grant ${role} on ${scope}."
      granted=1
    fi
  done

  if [[ "$granted" -eq 1 ]]; then
    retry roles_present "$scope" "$@" \
      || die "The ${scope} IAM policy does not contain the granted roles."
    info "Roles on ${scope} are confirmed in the IAM policy."
  fi

  while IFS= read -r role; do
    if [[ -n "$role" && " $* " != *" ${role} "* ]]; then
      warn "Unexpected extra role on ${scope}, left unchanged: ${role}"
    fi
  done <<< "$current"
}

# -----------------------------
# Key
# -----------------------------
list_key_ids() {
  gcloud_target iam service-accounts keys list --iam-account="$SA_EMAIL" \
    --managed-by=user --format="value(name.basename())"
}

key_is_registered() {
  local key_ids=""
  key_ids="$(list_key_ids)" || return 1
  grep -qxF -- "$1" <<< "$key_ids"
}

# Create a key once. Every call creates a new key in Google Cloud, so a failure
# is never retried: report what was left behind instead.
# Argument: key IDs that existed before.
create_key() {
  local before="$1" after="" leftover=""
  if (umask 077 && gcloud_target iam service-accounts keys create "$KEY_FILE" \
    --iam-account="$SA_EMAIL" --quiet); then
    return 0
  fi

  after="$(list_key_ids)" \
    || die "Key creation failed and the keys cannot be listed. Check the keys of ${SA_EMAIL} before rerunning."
  leftover="$(grep -vxF -f <(printf '%s\n' "$before") <<< "$after" || true)"
  if [[ -n "$leftover" ]]; then
    die "Key creation failed, but a new key exists in Google Cloud: ${leftover//$'\n'/ }. Delete it there, move away ${KEY_FILE} if it exists, and rerun."
  fi
  die "Cannot create a key, and no new key was found. An organization policy may forbid keys."
}

ensure_key() {
  local key_ids="" key_id=""
  # Listing also confirms that a new account is visible before a key is created.
  key_ids="$(retry list_key_ids)" || die "Cannot list service account keys."

  if [[ -e "$KEY_FILE" ]]; then
    key_id="$(read_key_field private_key_id)" || die "${KEY_FILE} has no private_key_id."
    grep -qxF -- "$key_id" <<< "$key_ids" \
      || die "The key in ${KEY_FILE} is not registered for ${SA_EMAIL}. Move it away and rerun."
    if [[ -n "$(find "$KEY_FILE" -perm /077)" ]]; then
      warn "Other users may read the key. Run: chmod 600 ${KEY_FILE}"
    fi
    info "Key file matches a registered key (metadata only, sign-in not tested): ${KEY_FILE}"
    return 0
  fi

  if [[ "$CHECK_ONLY" -eq 1 ]]; then
    warn "Key file is missing: ${KEY_FILE}"
    PROBLEMS=1
    return 0
  fi

  # The existing key may come from another clone or from an interrupted run, so
  # do not add one silently.
  if [[ -n "$key_ids" && "$ALLOW_NEW_KEY" -eq 0 ]]; then
    die "${KEY_FILE} is missing, but the account already has keys: ${key_ids//$'\n'/ }. Restore the key file, delete unused keys in Google Cloud, or rerun with --new-key."
  fi

  info "Creating key: ${KEY_FILE}"
  mkdir -p "$(dirname "$KEY_FILE")"
  create_key "$key_ids"
  [[ -e "$KEY_FILE" ]] || die "gcloud reported success, but ${KEY_FILE} is missing."
  check_local_key
  key_id="$(read_key_field private_key_id)" || die "${KEY_FILE} has no private_key_id."
  retry key_is_registered "$key_id" \
    || die "The new key ${key_id} is not listed for ${SA_EMAIL}."
}

main() {
  parse_args "$@"
  require_cmd gcloud
  require_cmd python3
  require_project_id

  SA_EMAIL="${SA_NAME}@${GC_PROJECT_ID}.iam.gserviceaccount.com"
  BUCKET="fx-raw-${GC_PROJECT_ID}"

  check_local_key
  require_dev_project
  ensure_api iam.googleapis.com

  # Check the dependency before creating anything.
  current_roles bucket > /dev/null \
    || die "Cannot read gs://${BUCKET}. Run ./scripts/setup_gcs_raw_bucket.sh first."

  ensure_account
  ensure_roles project "${PROJECT_ROLES[@]}"
  ensure_roles bucket "${BUCKET_ROLES[@]}"
  ensure_key

  [[ "$PROBLEMS" -eq 0 ]] || die "The service account setup is incomplete."
  info "Service account is ready: ${SA_EMAIL}"
}

main "$@"
