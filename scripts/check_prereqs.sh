#!/usr/bin/env bash
# Checks the local tools and the gcloud login needed by bootstrap_local.sh.
# Changes nothing. Reports all problems, not only the first one.
#
# Usage: ./scripts/check_prereqs.sh
#
# Permissions to create projects or link billing are not checked here: the
# scripts that need them report a clear error.
set -euo pipefail

# shellcheck source=scripts/lib/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

PROBLEMS=0

usage() {
  echo "Usage: $(basename "$0")"
  echo "  Checks Docker, Docker Compose, gcloud, bq, python3 and the gcloud login."
}

# Usage: check "what" "how to fix" COMMAND...
check() {
  local what="$1" fix="$2"
  shift 2
  if "$@" > /dev/null 2>&1; then
    info "OK: ${what}"
  else
    warn "Problem: ${what}. ${fix}"
    PROBLEMS=1
  fi
}

main() {
  # --check is accepted for consistency; this script never changes anything.
  parse_setup_args "$@"

  check "Docker is running" \
    "Install or start Docker. If 'sudo docker info' works, your user has no access to Docker, see README.md." \
    docker info
  check "Docker Compose v2" "Install the Compose plugin." docker compose version
  check "python3 is installed" "Install Python 3." python3 -I -c "import json"
  check "bq is installed" "Install the Google Cloud SDK." command -v bq
  check "gcloud is installed" "Install the Google Cloud SDK." command -v gcloud
  check "gcloud login" "Run: gcloud auth login" gcloud auth print-access-token

  if ! command -v uv > /dev/null 2>&1; then
    info "Note: uv is not installed. It is needed only to run Python without Docker."
  fi

  [[ "$PROBLEMS" -eq 0 ]] || die "Fix the problems above and rerun."
  info "All prerequisites are met."
}

main "$@"
