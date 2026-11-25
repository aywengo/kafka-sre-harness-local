#!/usr/bin/env bash
# Start the local dashboard and the Pi web UI, after checking Node.js and Pi.
#
# Node.js 22.19 or newer is what Pi requires (the harness itself accepts 20).
# When `node` or `pi` is missing, this installs it if the machine can: Homebrew
# for Node, and `npm install -g --ignore-scripts` for Pi, the same command the
# docs give. It does not use sudo. When neither Homebrew nor npm can do it,
# it stops and says what to install.
#
# Pi web listens on 127.0.0.1 only. LAN mode is never turned on. A patched
# launcher at ~/.local/share/kafka-sre/pi-web (see docs/pi.md) is used when it
# is there: that copy reads #prefill= and refuses another page. Without it,
# the published pi-rpc-web extension is installed and started instead.
# Ctrl-C stops whatever this script started. Something already listening is
# left running.

set -euo pipefail

cd "$(dirname "$0")/.."

# curl is how we tell a page that is already up from one we still have to start.
if ! command -v curl >/dev/null 2>&1; then
  printf '%s\n' "curl is required to see whether the pages are already up." >&2
  exit 1
fi

DASHBOARD_PORT="${DASHBOARD_PORT:-4173}"
PI_WEB_PORT="${PI_WEB_PORT:-7690}"
WAIT_SECONDS="${KAFKA_SRE_WAIT_SECONDS:-20}"
LAUNCHER="${PI_WEB_LAUNCHER:-${HOME}/.local/share/kafka-sre/pi-web}"

# Pids this script started, space-separated. Already-running servers stay out
# of the list, so leaving does not kill them.
pids=""
cleanup() {
  local pid
  for pid in $pids; do
    kill "$pid" 2>/dev/null || true
  done
}
trap cleanup EXIT INT TERM

note() { printf '%s\n' "$*"; }
die() { printf '%s\n' "$*" >&2; exit 1; }

# "ok 22.19.0" or "old 18.0.0". Pi needs 22.19; a newer major is fine.
node_report() {
  node -p 'const p=process.versions.node.split(".").map(Number); const ok=p[0]>22||(p[0]===22&&p[1]>=19); (ok?"ok":"old")+" "+process.versions.node'
}

ensure_node() {
  if command -v node >/dev/null 2>&1; then
    local report version state
    report=$(node_report)
    state=${report%% *}
    version=${report#* }
    if [ "$state" = "ok" ]; then
      note "node ${version}"
      return
    fi
    note "node ${version} is older than 22.19, which Pi needs."
  else
    note "node is not installed."
  fi

  if ! command -v brew >/dev/null 2>&1; then
    die "Install Node.js 22.19 or newer from https://nodejs.org or with Homebrew, then run this again."
  fi

  if command -v node >/dev/null 2>&1; then
    note "Upgrading Node.js with Homebrew."
    brew upgrade node || brew install node
  else
    note "Installing Node.js with Homebrew."
    brew install node
  fi
  hash -r
  local prefix
  prefix=$(brew --prefix)
  export PATH="${prefix}/bin:${PATH}"

  command -v node >/dev/null 2>&1 || die "Homebrew finished, and node is still not on PATH."
  local report version state
  report=$(node_report)
  state=${report%% *}
  version=${report#* }
  [ "$state" = "ok" ] || die "node ${version} is still older than 22.19."
  note "node ${version}"
}

ensure_pi() {
  if command -v pi >/dev/null 2>&1; then
    local version
    version=$(pi --version 2>/dev/null || true)
    note "pi ${version}"
    return
  fi
  command -v npm >/dev/null 2>&1 || die "npm is not installed, so Pi cannot be installed."
  note "pi is not installed. Installing it from npm."
  npm install -g --ignore-scripts @earendil-works/pi-coding-agent
  hash -r
  local prefix
  prefix=$(npm prefix -g)
  export PATH="${prefix}/bin:${PATH}"
  command -v pi >/dev/null 2>&1 || die "Pi was installed, and the pi command is still not on PATH. Add $(npm prefix -g)/bin to PATH."
  note "pi $(pi --version 2>/dev/null || true)"
}

# True when something already answers this URL.
up() {
  curl -fsS --max-time 1 -o /dev/null "$1"
}

wait_url() {
  local url=$1
  local pid=$2
  local i=0
  while [ "$i" -lt "$WAIT_SECONDS" ]; do
    if up "$url"; then
      return 0
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      up "$url" && return 0
      die "The process for ${url} exited before it answered. The log is in .state/."
    fi
    i=$((i + 1))
    sleep 1
  done
  die "Timed out waiting for ${url}."
}

start_bg() {
  local log=$1
  shift
  mkdir -p .state
  printf '%s starting\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$log"
  "$@" >> "$log" 2>&1 &
  pids="${pids} $!"
}

ensure_node
ensure_pi

dashboard_url="http://127.0.0.1:${DASHBOARD_PORT}/"
pi_url="http://127.0.0.1:${PI_WEB_PORT}/"

if up "$dashboard_url"; then
  note "dashboard already at ${dashboard_url}"
else
  note "starting dashboard at ${dashboard_url}"
  start_bg .state/dashboard.log node src/cli.mjs dashboard --port "$DASHBOARD_PORT"
  wait_url "$dashboard_url" "${pids##* }"
fi

if up "$pi_url"; then
  note "Pi web already at ${pi_url}"
else
  export PI_WEB_PORT
  if [ -n "${PI_WEB_LAUNCHER:-}" ] && [ ! -x "$LAUNCHER" ]; then
    die "PI_WEB_LAUNCHER is set to ${LAUNCHER}, and that file is not executable."
  fi
  if [ -x "$LAUNCHER" ]; then
    note "starting Pi web with ${LAUNCHER}"
    start_bg .state/pi-web.log "$LAUNCHER"
  else
    note "The patched Pi web launcher is not at ${LAUNCHER}."
    note "Starting the published Pi web UI on 127.0.0.1 only. It has no #prefill= and does not check that the request came from its own page. See docs/pi.md."
    if ! pi list 2>/dev/null | grep -q 'pi-rpc-web'; then
      note "Installing the pi-rpc-web extension."
      # --no-approve keeps this install from stopping on the project's trust prompt.
      pi install npm:pi-rpc-web --no-approve
    fi
    # --approve loads this repo's write gate and skills for this run.
    # --rpc-web-lan is deliberately absent: that flag binds every interface.
    note "starting Pi web at ${pi_url}"
    start_bg .state/pi-web.log pi --approve --mode rpc --no-session --rpc-web
  fi
  wait_url "$pi_url" "${pids##* }"
fi

note "dashboard: ${dashboard_url}"
note "Pi web:    ${pi_url}"

if [ -n "$pids" ]; then
  note "Ctrl-C stops what this script started."
  # Tests set this to return once the pages answer. A person running it leaves
  # the processes up until Ctrl-C.
  if [ "${KAFKA_SRE_NO_WAIT:-}" != "1" ]; then
    # shellcheck disable=SC2086
    wait $pids
  fi
fi
