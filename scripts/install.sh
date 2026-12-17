#!/usr/bin/env bash
# Sheepcote installer supporting user-level and Linux system-level deployments (§2.1, §2.4, §8.3–§8.5).
#
# Usage:
#   ./scripts/install.sh --mode user|system --version <ver> --launcher <path> --runtime <path> [--config <template>]
set -euo pipefail

MODE="user"
VERSION=""
LAUNCHER_SRC=""
RUNTIME_SRC=""
CONFIG_SRC=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode) MODE="$2"; shift 2 ;;
    --version) VERSION="$2"; shift 2 ;;
    --launcher) LAUNCHER_SRC="$2"; shift 2 ;;
    --runtime) RUNTIME_SRC="$2"; shift 2 ;;
    --config) CONFIG_SRC="$2"; shift 2 ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

if [[ "$MODE" != "user" && "$MODE" != "system" ]]; then
  echo "Error: --mode must be 'user' or 'system'" >&2
  exit 2
fi
if [[ -z "$VERSION" || ! "$VERSION" =~ ^[A-Za-z0-9][A-Za-z0-9.+-]*$ || "$VERSION" == *".."* ]]; then
  echo "Error: --version must be a valid single-segment version string" >&2
  exit 2
fi
if [[ ! -f "$LAUNCHER_SRC" || ! -f "$RUNTIME_SRC" ]]; then
  echo "Error: --launcher and --runtime must point to existing binaries" >&2
  exit 2
fi

# §1.2: Refuse dual activation of system-level and user-level deployments
if [[ "$MODE" == "user" && -S "/run/sheepcote/supervisor.sock" ]]; then
  echo "Error: system-level Sheepcote Supervisor is active at /run/sheepcote/supervisor.sock; refusing dual deployment." >&2
  exit 1
fi
if [[ "$MODE" == "system" && -n "${XDG_RUNTIME_DIR:-}" && -S "${XDG_RUNTIME_DIR}/sheepcote/supervisor.sock" ]]; then
  echo "Error: user-level Sheepcote Supervisor is active at ${XDG_RUNTIME_DIR}/sheepcote/supervisor.sock; refusing dual deployment." >&2
  exit 1
fi

# §8.3: First-switch guard — refuse silently killing active legacy holders or legacy core processes
if pgrep -x "sheepcote-holder" >/dev/null 2>&1 || pgrep -f "sheepcote holder" >/dev/null 2>&1; then
  echo "Error: active legacy PTY holder detected. Finish active shells or drain them during a maintenance window before installing." >&2
  exit 1
fi

if [[ "$MODE" == "system" ]]; then
  if [[ "$(id -u)" -ne 0 ]]; then
    echo "Error: system-level installation requires root privileges." >&2
    exit 1
  fi
  LAUNCHER_DST="/usr/local/bin/sheepcote"
  CONFIG_DIR="/etc/sheepcote"
  CONFIG_DST="${CONFIG_DIR}/sheepcote.toml"
  RUNTIME_ROOT="/var/lib/sheepcote"
  LOGS_DIR="/var/log/sheepcote"
  CACHE_DIR="/var/cache/sheepcote"
  RUN_DIR="/run/sheepcote"

  if ! id -u sheepcote >/dev/null 2>&1; then
    useradd --system --no-create-home --shell /usr/sbin/nologin sheepcote
  fi

  install -d -m 0755 /usr/local/bin
  install -m 0755 -o root -g root "$LAUNCHER_SRC" "$LAUNCHER_DST"

  install -d -m 0750 -o root -g sheepcote "$CONFIG_DIR"
  if [[ ! -f "$CONFIG_DST" && -n "$CONFIG_SRC" && -f "$CONFIG_SRC" ]]; then
    install -m 0640 -o root -g sheepcote "$CONFIG_SRC" "$CONFIG_DST"
  fi

  install -d -m 0750 -o sheepcote -g sheepcote \
    "$RUNTIME_ROOT" \
    "$RUNTIME_ROOT/versions" \
    "$RUNTIME_ROOT/staging" \
    "$RUNTIME_ROOT/cloud" \
    "$RUNTIME_ROOT/worker" \
    "$RUNTIME_ROOT/supervisor" \
    "$LOGS_DIR" \
    "$CACHE_DIR"
  install -d -m 0700 -o sheepcote -g sheepcote "$RUN_DIR"

  VER_DIR="${RUNTIME_ROOT}/versions/${VERSION}"
  STAGE_DIR="${RUNTIME_ROOT}/staging/install-${VERSION}-$$"
  install -d -m 0755 -o sheepcote -g sheepcote "$STAGE_DIR"
  install -m 0755 -o sheepcote -g sheepcote "$RUNTIME_SRC" "${STAGE_DIR}/sheepcote-runtime"
  rm -rf "$VER_DIR"
  mv "$STAGE_DIR" "$VER_DIR"

  STATE_TMP="${RUNTIME_ROOT}/.state.json.tmp.$$"
  printf '{"current":"%s"}\n' "$VERSION" > "$STATE_TMP"
  chown sheepcote:sheepcote "$STATE_TMP"
  chmod 0640 "$STATE_TMP"
  mv "$STATE_TMP" "${RUNTIME_ROOT}/state.json"

  echo "Installed system-level Sheepcote ${VERSION} (Launcher=${LAUNCHER_DST}, Runtime=${VER_DIR}/sheepcote-runtime)."
else
  HOME_DIR="${HOME:?HOME must be set}"
  XDG_CFG="${XDG_CONFIG_HOME:-$HOME_DIR/.config}"
  XDG_DATA="${XDG_DATA_HOME:-$HOME_DIR/.local/share}"
  XDG_STATE="${XDG_STATE_HOME:-$HOME_DIR/.local/state}"
  XDG_CACHE="${XDG_CACHE_HOME:-$HOME_DIR/.cache}"

  LAUNCHER_DST="${HOME_DIR}/.local/bin/sheepcote"
  CONFIG_DIR="${XDG_CFG}/sheepcote"
  CONFIG_DST="${CONFIG_DIR}/sheepcote.toml"
  RUNTIME_ROOT="${XDG_DATA}/sheepcote"
  SUP_STATE_DIR="${XDG_STATE}/sheepcote/supervisor"
  LOGS_DIR="${XDG_STATE}/sheepcote/logs"
  CACHE_DIR="${XDG_CACHE}/sheepcote"

  mkdir -p "${HOME_DIR}/.local/bin" "$CONFIG_DIR" \
    "$RUNTIME_ROOT/versions" "$RUNTIME_ROOT/staging" \
    "$RUNTIME_ROOT/cloud" "$RUNTIME_ROOT/worker" \
    "$SUP_STATE_DIR" "$LOGS_DIR" "$CACHE_DIR"

  install -m 0755 "$LAUNCHER_SRC" "$LAUNCHER_DST"
  if [[ ! -f "$CONFIG_DST" && -n "$CONFIG_SRC" && -f "$CONFIG_SRC" ]]; then
    install -m 0600 "$CONFIG_SRC" "$CONFIG_DST"
  fi

  VER_DIR="${RUNTIME_ROOT}/versions/${VERSION}"
  STAGE_DIR="${RUNTIME_ROOT}/staging/install-${VERSION}-$$"
  mkdir -p "$STAGE_DIR"
  install -m 0755 "$RUNTIME_SRC" "${STAGE_DIR}/sheepcote-runtime"
  rm -rf "$VER_DIR"
  mv "$STAGE_DIR" "$VER_DIR"

  STATE_TMP="${RUNTIME_ROOT}/.state.json.tmp.$$"
  printf '{"current":"%s"}\n' "$VERSION" > "$STATE_TMP"
  chmod 0600 "$STATE_TMP"
  mv "$STATE_TMP" "${RUNTIME_ROOT}/state.json"

  echo "Installed user-level Sheepcote ${VERSION} (Launcher=${LAUNCHER_DST}, Runtime=${VER_DIR}/sheepcote-runtime)."
fi
