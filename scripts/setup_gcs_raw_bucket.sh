#!/usr/bin/env bash
# Creates or checks the raw bucket fx-raw-<GC_PROJECT_ID> of the development
# project.
#
# Usage:
#   ./scripts/setup_gcs_raw_bucket.sh           create the bucket if missing
#   ./scripts/setup_gcs_raw_bucket.sh --check   check only, change nothing
#
# The target project comes from .env.local and .env.docker. It must be labeled
# environment=dev. Uses the gcloud user login, not the service account key.
# An existing bucket is never changed: different settings are an error.
set -euo pipefail

# shellcheck source=scripts/lib/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

usage() {
  echo "Usage: $(basename "$0") [--check]"
  echo "  --check   Check the bucket without changing anything"
}

# Return 0 if the bucket is correct and 1 if it is missing. Stop otherwise.
# Listing covers only the target project, so a bucket with the same name in
# another project is not accepted.
check_bucket() {
  local row="" name="" location="" uniform=""
  row="$(gcloud_target storage buckets list \
    --filter="name=${BUCKET}" \
    --format="csv[no-heading](name,location,uniform_bucket_level_access)")" \
    || die "Cannot list buckets."

  [[ -n "$row" ]] || return 1

  IFS=, read -r name location uniform <<< "$row"
  [[ "$name" == "$BUCKET" ]] || die "Unexpected bucket in the response: '${name}'."
  [[ "${location,,}" == "$GCP_LOCATION" ]] \
    || die "gs://${BUCKET} is in '${location}', expected '${GCP_LOCATION}'."
  [[ "${uniform,,}" == "true" ]] \
    || die "gs://${BUCKET} does not use uniform bucket-level access."
}

main() {
  parse_setup_args "$@"
  require_cmd gcloud
  require_project_id
  require_dev_project
  ensure_api storage.googleapis.com

  BUCKET="fx-raw-${GC_PROJECT_ID}"

  if check_bucket; then
    info "Bucket is ready: gs://${BUCKET}"
    return 0
  fi

  [[ "$CHECK_ONLY" -eq 0 ]] || die "Bucket is missing: gs://${BUCKET}"

  info "Creating bucket: gs://${BUCKET}"
  gcloud_target storage buckets create "gs://${BUCKET}" \
    --location="$GCP_LOCATION" --uniform-bucket-level-access --quiet

  check_bucket || die "Bucket is still missing after creation: gs://${BUCKET}"
  info "Bucket is ready: gs://${BUCKET}"
}

main "$@"
