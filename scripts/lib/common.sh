# shellcheck shell=bash
# Shared functions for bootstrap_local.sh and scripts/*.sh.
#
# Usage, from a script in scripts/:
#   source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"
#
# Sourcing only defines variables and functions. Do not source this file in an
# interactive shell or in activate.sh: die() would close the terminal.

# Some variables are used only by the scripts that source this file.
# shellcheck disable=SC2034

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
ENV_LOCAL_FILE="${PROJECT_ROOT}/.env.local"    # Direct Python
ENV_DOCKER_FILE="${PROJECT_ROOT}/.env.docker"  # Docker containers
KEY_FILE="${PROJECT_ROOT}/secrets/service-account.json"

GCP_LOCATION="europe-west1"

# Setup scripts change only projects that carry this label.
DEV_LABEL_KEY="environment"
DEV_LABEL_VALUE="dev"

GC_PROJECT_ID=""
ENV_PROJECT_ID=""
CHECK_ONLY=0

# -----------------------------
# Output and arguments
# -----------------------------
info() { echo "==> $*"; }
warn() { echo "WARNING: $*" >&2; }

die() {
  echo "ERROR: $*" >&2
  exit 1
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "'$1' is not installed or not in PATH."
}

# Run a command until it succeeds. New Google Cloud resources are not visible
# everywhere at once. Use only for commands that are safe to repeat.
retry() {
  local attempt attempts=6 delay="${RETRY_DELAY:-5}"
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    if "$@"; then
      return 0
    fi
    if [[ "$attempt" -lt "$attempts" ]]; then
      warn "Attempt ${attempt} of ${attempts} failed, retrying in ${delay}s."
      sleep "$delay"
    fi
  done
  return 1
}

# Parse the options shared by the setup scripts. Sets CHECK_ONLY.
# The calling script must define usage().
parse_setup_args() {
  local arg
  for arg in "$@"; do
    case "$arg" in
      --check)
        CHECK_ONLY=1
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        echo "ERROR: unknown argument: ${arg}" >&2
        usage >&2
        exit 2
        ;;
    esac
  done
}

# -----------------------------
# Configuration files
# -----------------------------

# Read GC_PROJECT_ID from an env file into ENV_PROJECT_ID without executing it.
#
# Bash, Docker Compose and VS Code parse env files differently, so only one
# format is accepted, which all of them read the same way:
#   GC_PROJECT_ID=my-project-id
# No export, quotes, spaces, trailing comments or Windows line endings, and at
# most one assignment. Anything else is an error. A missing file, a missing
# line or an empty value means "not set".
read_env_project_id() {
  local file="$1"
  local assignment='(^|[^A-Za-z0-9_])GC_PROJECT_ID[[:space:]]*[+:]?='
  local comment='^[[:space:]]*#'
  local accepted='^GC_PROJECT_ID=([a-z0-9-]*)$'
  local line="" count=0

  ENV_PROJECT_ID=""
  [[ -e "$file" ]] || return 0
  [[ -f "$file" && -r "$file" ]] || die "Cannot read ${file}."

  while IFS= read -r line || [[ -n "$line" ]]; do
    if [[ "$line" =~ $comment ]] || ! [[ "$line" =~ $assignment ]]; then
      continue
    fi
    count=$((count + 1))
    [[ "$count" -eq 1 ]] || die "${file}: GC_PROJECT_ID is set more than once."
    [[ "$line" =~ $accepted ]] \
      || die "${file}: unsupported GC_PROJECT_ID format. Use exactly: GC_PROJECT_ID=my-project-id (no export, quotes, spaces, comments or Windows line endings)."
    ENV_PROJECT_ID="${BASH_REMATCH[1]}"
  done < "$file"
}

# Print project_id from a service account key file. Never prints other fields.
# Returns non-zero if the file is missing, invalid or has no project_id.
read_key_project_id() {
  python3 -I -c '
import json, sys
try:
    with open(sys.argv[1], encoding="utf-8") as f:
        project_id = json.load(f)["project_id"]
except (OSError, ValueError, KeyError, TypeError):
    sys.exit(1)
if not isinstance(project_id, str) or not project_id:
    sys.exit(1)
print(project_id)
' "$1"
}

validate_project_id() {
  local pattern='^[a-z][a-z0-9-]{4,28}[a-z0-9]$'
  [[ "$1" =~ $pattern ]] || die "Invalid GC_PROJECT_ID: '$1'."
}

# Set GC_PROJECT_ID from .env.local and .env.docker.
# Returns 1 if neither file defines it. Stops if the files disagree.
# The shell environment and the gcloud configuration are ignored on purpose.
load_project_id() {
  local local_id="" docker_id=""
  read_env_project_id "$ENV_LOCAL_FILE"
  local_id="$ENV_PROJECT_ID"
  read_env_project_id "$ENV_DOCKER_FILE"
  docker_id="$ENV_PROJECT_ID"

  if [[ -n "$local_id" && -n "$docker_id" && "$local_id" != "$docker_id" ]]; then
    die "GC_PROJECT_ID differs: .env.local has '${local_id}', .env.docker has '${docker_id}'. Set the same development project in both files."
  fi

  GC_PROJECT_ID="${local_id:-$docker_id}"
  [[ -n "$GC_PROJECT_ID" ]] || return 1
  validate_project_id "$GC_PROJECT_ID"

  [[ -n "$local_id" ]] || warn "GC_PROJECT_ID is not set in .env.local; using .env.docker."
  [[ -n "$docker_id" ]] || warn "GC_PROJECT_ID is not set in .env.docker; using .env.local."
}

# Same as load_project_id, but a missing project is an error.
require_project_id() {
  load_project_id || die "GC_PROJECT_ID is not set in .env.local or .env.docker."
  info "Target project: ${GC_PROJECT_ID}"
}

# Stop if an env file exists but has no GC_PROJECT_ID. Existing files are never
# edited, so the user has to resolve this.
check_env_file() {
  local file="$1"
  [[ -e "$file" ]] || return 0
  read_env_project_id "$file"
  [[ -n "$ENV_PROJECT_ID" ]] \
    || die "${file} exists but GC_PROJECT_ID is not set. Set it, or move the file away to have it created."
}

# Create an env file from its .example file with the current GC_PROJECT_ID.
# An existing file is only checked.
ensure_env_file() {
  local file="$1" example="$1.example" tmp=""
  : "${GC_PROJECT_ID:?}"

  if [[ ! -e "$file" ]]; then
    [[ "$CHECK_ONLY" -eq 0 ]] || die "Missing file: ${file}"
    [[ -f "$example" ]] || die "Missing file: ${example}"

    tmp="$(mktemp "${file}.XXXXXX")" || die "Cannot create a file in ${PROJECT_ROOT}."
    if ! sed "s/^GC_PROJECT_ID=.*/GC_PROJECT_ID=${GC_PROJECT_ID}/" "$example" > "$tmp" \
      || ! mv -n "$tmp" "$file"; then
      rm -f "$tmp"
      die "Cannot create ${file}."
    fi
    rm -f "$tmp"
    info "Created ${file}"
  fi

  read_env_project_id "$file"
  [[ "$ENV_PROJECT_ID" == "$GC_PROJECT_ID" ]] \
    || die "${file} does not contain GC_PROJECT_ID=${GC_PROJECT_ID}."
}

# -----------------------------
# Google Cloud
# -----------------------------

# Run gcloud and bq against the target project only, regardless of the global
# gcloud configuration. Call require_project_id first.
gcloud_target() {
  gcloud --project="${GC_PROJECT_ID:?}" "$@"
}

bq_target() {
  bq --project_id="${GC_PROJECT_ID:?}" --location="$GCP_LOCATION" "$@"
}

# Stop unless the target project is labeled as a development project.
# Call this before any change.
require_dev_project() {
  local label=""
  label="$(gcloud projects describe "${GC_PROJECT_ID:?}" \
    --format="value(labels.${DEV_LABEL_KEY})")" \
    || die "Project '${GC_PROJECT_ID}' does not exist or is not accessible."

  if [[ "$label" != "$DEV_LABEL_VALUE" ]]; then
    die "Project '${GC_PROJECT_ID}' is not labeled ${DEV_LABEL_KEY}=${DEV_LABEL_VALUE}. Refusing to continue."
  fi
}

# Enable an API if needed. With --check, only report that it is disabled.
ensure_api() {
  local api="$1" enabled=""
  enabled="$(gcloud_target services list --enabled \
    --filter="config.name=${api}" --format="value(config.name)")" \
    || die "Cannot list enabled APIs."

  if [[ -n "$enabled" ]]; then
    info "API enabled: ${api}"
    return 0
  fi

  [[ "$CHECK_ONLY" -eq 0 ]] || die "API is not enabled: ${api}"
  info "Enabling API: ${api}"
  gcloud_target services enable "$api" --quiet || die "Cannot enable API: ${api}"
}
