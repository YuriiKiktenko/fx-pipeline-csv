#!/usr/bin/env bash
# Reports whether this machine is ready for bootstrap_local.sh: the system, the
# required tools, the gcloud login and optional development tools.
# Changes nothing. Reports all problems, not only the first one.
#
# Usage: ./scripts/check_prereqs.sh
#
# Exit code: 0 if everything required is ready, otherwise 1. The hardware values
# and optional tools do not affect it.
#
# Permissions to create projects or link billing are not checked here: the
# scripts that need them report a clear error.
set -euo pipefail

# shellcheck source=scripts/lib/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

PLATFORM=""        # linux or wsl
GUIDE=""           # README.md section for this platform
DOCKER_SECTION=""  # its subsection about Docker
PROBLEMS=0
SKIPPED=0
PACKAGES=()  # missing system packages
STEPS=()     # what the user should do, in order

BOLD="" RED="" GREEN="" YELLOW="" RESET=""
if [[ -t 1 && -z "${NO_COLOR:-}" && "${TERM:-dumb}" != "dumb" ]]; then
  BOLD=$'\e[1m' RED=$'\e[31m' GREEN=$'\e[32m' YELLOW=$'\e[33m' RESET=$'\e[0m'
fi

usage() {
  echo "Usage: $(basename "$0")"
  echo "  Checks Git, Python, Docker, the Google Cloud CLI and its login."
}

# -----------------------------
# Report
# -----------------------------
section() { printf '\n%s%s%s\n' "$BOLD" "$1" "$RESET"; }

field() { printf '  %-18s %s\n' "$1" "$2"; }

# Usage: row STATUS "component" ["details"]
row() {
  local color="$YELLOW"
  case "$1" in
    OK) color="$GREEN" ;;
    MISSING|ERROR) color="$RED" ;;
  esac
  printf '  %-18s %s%-8s%s %s\n' "$2" "$color" "$1" "$RESET" "${3:-}"
}

# The same for a required component: counts problems and skipped checks.
required() {
  case "$1" in
    MISSING|ERROR) PROBLEMS=$((PROBLEMS + 1)) ;;
    SKIPPED) SKIPPED=$((SKIPPED + 1)) ;;
  esac
  row "$@"
}

# Point to a README.md section by name.
see_readme() { echo "See README.md: \"${GUIDE}\", \"$1\"."; }

# -----------------------------
# System
# -----------------------------
os_name() (
  # shellcheck disable=SC1091
  source /etc/os-release 2>/dev/null || true
  name="${PRETTY_NAME:-unknown}"
  if [[ "${ID:-}" != "ubuntu" && -n "${UBUNTU_CODENAME:-}" ]]; then
    name+=" (Ubuntu base: ${UBUNTU_CODENAME})"
  fi
  echo "$name"
)

# Print a value from /proc/meminfo in GiB.
memory() {
  local key="" value=""
  while read -r key value _; do
    if [[ "$key" == "$1:" ]]; then
      gib "$value"
      return 0
    fi
  done < /proc/meminfo
  echo "unknown"
}

# Convert KiB to GiB with one decimal place.
gib() { echo "$(($1 / 1048576)).$(($1 % 1048576 * 10 / 1048576)) GiB"; }

free_disk() {
  local available=""
  { read -r _ && read -r _ _ _ available _; } < <(df -Pk "$PROJECT_ROOT" 2>/dev/null) || true
  if [[ "$available" =~ ^[0-9]+$ ]]; then gib "$available"; else echo "unknown"; fi
}

report_system() {
  local environment="" disk_note=""
  case "$(uname -r)" in
    *WSL2*|*microsoft-standard*) PLATFORM="wsl"; environment="WSL2" ;;
    *[Mm]icrosoft*) PLATFORM="wsl"; environment="WSL1 (not supported, use WSL2)" ;;
    *) PLATFORM="linux"; environment="Native Linux" ;;
  esac
  if [[ "$PLATFORM" == "wsl" ]]; then
    disk_note=" (virtual disk, check the free space in Windows too)"
    GUIDE="Windows / WSL2"
    DOCKER_SECTION="Install Docker Desktop"
  else
    GUIDE="Native Linux"
    DOCKER_SECTION="Install Docker Engine"
  fi

  section "SYSTEM"
  field "OS" "$(os_name)"
  field "Environment" "$environment"
  field "Memory" "$(memory MemTotal) total, $(memory MemAvailable) available"
  field "CPUs" "$(nproc 2>/dev/null || echo unknown)"
  field "Free disk space" "$(free_disk)${disk_note}"
  field "Recommended" "4 GB of memory, 2 CPUs, 10 GB of disk space (guideline)"
}

# -----------------------------
# Required components
# -----------------------------
check_packages() {
  local version=""
  if command -v git > /dev/null 2>&1; then
    required OK "Git"
  else
    required MISSING "Git"
    PACKAGES+=(git)
  fi

  if version="$(python3 -I -c 'import json, platform; print(platform.python_version())' 2>/dev/null)"; then
    required OK "Python 3" "$version"
  else
    required MISSING "Python 3"
    PACKAGES+=(python3)
  fi

  if [[ "${#PACKAGES[@]}" -gt 0 ]]; then
    STEPS+=("Install the missing packages, for example: sudo apt install ${PACKAGES[*]}")
  fi
}

check_docker() {
  local version="" error=""

  # In WSL a 'docker' command may exist but not work without WSL Integration, so
  # run it. This call does not need the daemon.
  if ! version="$(docker --version 2>/dev/null)"; then
    required MISSING "Docker CLI"
    required SKIPPED "Docker daemon" "needs the Docker CLI"
    required SKIPPED "Docker Compose v2" "needs the Docker CLI"
    if [[ "$PLATFORM" == "wsl" ]]; then
      STEPS+=("Install and start Docker Desktop in Windows, and enable WSL Integration for this distribution. $(see_readme "$DOCKER_SECTION")")
    else
      STEPS+=("Install Docker Engine with the Compose plugin and allow your user to run it. $(see_readme "$DOCKER_SECTION")")
    fi
    return 0
  fi
  version="${version#Docker version }"
  required OK "Docker CLI" "${version%%,*}"

  if error="$(docker info 2>&1 > /dev/null)"; then
    required OK "Docker daemon"
  elif [[ "${error,,}" == *"permission denied"* ]]; then
    required ERROR "Docker daemon" "no permission to access it"
    if [[ "$PLATFORM" == "wsl" ]]; then
      STEPS+=("Restart Docker Desktop and open a new Ubuntu terminal. $(see_readme "$DOCKER_SECTION")")
    else
      STEPS+=("Allow your user to run Docker: add it to the 'docker' group, then log out and log in again. $(see_readme "$DOCKER_SECTION")")
    fi
  else
    required ERROR "Docker daemon" "not running or not reachable"
    if [[ "$PLATFORM" == "wsl" ]]; then
      STEPS+=("Start Docker Desktop and check its WSL Integration. $(see_readme "$DOCKER_SECTION")")
    else
      STEPS+=("Start Docker: sudo systemctl start docker")
    fi
  fi

  if docker compose version > /dev/null 2>&1; then
    required OK "Docker Compose v2"
  else
    required MISSING "Docker Compose v2"
    if [[ "$PLATFORM" == "wsl" ]]; then
      STEPS+=("Update Docker Desktop: it includes Docker Compose v2.")
    else
      STEPS+=("Install the Docker Compose plugin. $(see_readme "$DOCKER_SECTION")")
    fi
  fi
}

check_google_cloud() {
  local bq=OK
  command -v bq > /dev/null 2>&1 || bq=MISSING

  if ! command -v gcloud > /dev/null 2>&1; then
    required MISSING "gcloud"
    required "$bq" "bq"
    required SKIPPED "gcloud login" "needs gcloud"
    STEPS+=("Install the Google Cloud CLI (gcloud and bq), then sign in: gcloud auth login. $(see_readme "Install the Google Cloud CLI")")
    return 0
  fi

  required OK "gcloud"
  required "$bq" "bq"
  if [[ "$bq" == "MISSING" ]]; then
    STEPS+=("Install bq, a component of the Google Cloud CLI. $(see_readme "Install the Google Cloud CLI")")
  fi

  if gcloud auth print-access-token > /dev/null 2>&1; then
    required OK "gcloud login"
  else
    required ERROR "gcloud login" "not signed in, or no network"
    STEPS+=("Sign in to Google Cloud: gcloud auth login")
  fi
}

# -----------------------------
# Optional tools
# -----------------------------
check_optional() {
  if command -v "$2" > /dev/null 2>&1; then
    row OK "$1"
  else
    printf '  %-18s %s%-8s%s %s\n' "$1" "$YELLOW" "MISSING" "$RESET" "$3"
  fi
}

report_result() {
  local i
  section "SUMMARY"
  if [[ "$PROBLEMS" -eq 0 ]]; then
    echo "  ${GREEN}READY${RESET}: all required components are available."
    section "NEXT STEPS"
    echo "  Continue with the bootstrap, if it is not running yet:"
    echo "    ./bootstrap_local.sh --create-project   # new development project"
    echo "    ./bootstrap_local.sh                    # existing development project"
    return 0
  fi

  echo "  ${RED}NOT READY${RESET}: problems: ${PROBLEMS}, skipped checks: ${SKIPPED}."
  section "NEXT STEPS"
  for i in "${!STEPS[@]}"; do
    echo "  $((i + 1)). ${STEPS[i]}"
  done
  echo "  $((${#STEPS[@]} + 1)). Run this check again: ./scripts/check_prereqs.sh"
  return 1
}

main() {
  # --check is accepted for consistency; this script never changes anything.
  parse_setup_args "$@"

  echo "${BOLD}FX Pipeline — Environment Check${RESET}"
  report_system

  section "REQUIRED"
  check_packages
  check_docker
  check_google_cloud

  section "OPTIONAL DEVELOPMENT TOOLS"
  check_optional "uv" uv "needed only for Direct Python"
  check_optional "VS Code" code "needed only for debugging with F5"

  report_result
}

main "$@"
