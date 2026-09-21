#!/usr/bin/env bash
# Attach the bounded bm profiler to the already-running bm process.
#
# Run on the bm host, in a tmux pane beside the `make run` pane:
#   make profile                          # full recipe: baseline -> joint -> memory
#   make profile PROFILE_MODE=cpu         # one capture mode
#
# This wrapper never stops or restarts bm and adds no privileges: the Python
# collector remains the authority for process identity, revision, health and
# output bounds (1..30 s captures, per-capture and session size caps, sudo
# restricted to perf). It only fills --expected-revision from this checkout,
# sequences capture modes into one session directory, and prints next steps.
set -euo pipefail

usage() {
  cat <<'EOF'
usage: ops/profile-attach.sh [mode]     (or: make profile [PROFILE_MODE=...] [PROFILE_SECONDS=30] [PROFILE_DIR=])

modes:
  report         full capture -> export -> render, bound to the exact session
  full           baseline -> joint (cpu+scheduler+switch-fp) -> memory   [default]
  baseline       unprofiled bracket window (PROFILE_SECONDS)
  joint          cpu + scheduler + switch-fp captures from one attach
  cpu            CPU-clock sampling with DWARF stacks
  scheduler      system-wide scheduler trace (stays on-host)
  switch-stacks  process-local switch events with frame-pointer stacks
  memory         /proc + cgroup memory snapshot
  pilot          short cpu trial capture
EOF
}

die() { echo "ERROR: $*" >&2; exit 1; }

MODE=${1:-full}
PROFILE_SECONDS=${PROFILE_SECONDS:-30}
PROFILE_DIR=${PROFILE_DIR:-}
case "$MODE" in
  report|full|baseline|joint|cpu|scheduler|switch-stacks|memory|pilot) ;;
  -h|--help|help) usage; exit 0 ;;
  *) usage; die "unknown mode: $MODE" ;;
esac

[ -d /proc ] || die "run on the bm host (Linux /proc required)"
ROOT=$(cd "$(dirname "$0")/.." && pwd)
COLLECTOR="$ROOT/ops/profile-replay-capture.py"
[ -f "$COLLECTOR" ] || die "collector not found: $COLLECTOR"
command -v python3 >/dev/null 2>&1 || die "python3 required"

REV=$(git -C "$ROOT" rev-parse HEAD 2>/dev/null) || die "no git revision in $ROOT"
echo "==> target checkout: $ROOT @ ${REV:0:12}"

# One collector invocation. The first stdout line names the session directory;
# later steps pass --directory so the manifest binds them to the same process.
run_step() {
  local mode=$1 seconds=$2 out
  echo "==> capture ${mode} (seconds: ${seconds:-n/a})"
  if ! out=$(python3 "$COLLECTOR" "$mode" --expected-revision "$REV" \
       ${PROFILE_DIR:+--directory "$PROFILE_DIR"} ${seconds:+--seconds "$seconds"}); then
    printf '%s\n' "$out"
    die "capture step '${mode}' failed (session so far: ${PROFILE_DIR:-none})"
  fi
  printf '%s\n' "$out"
  PROFILE_DIR=$(printf '%s\n' "$out" | head -n 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["directory"])')
}

case "$MODE" in
  memory) run_step memory "" ;;
  full|report)
    run_step baseline "$PROFILE_SECONDS"
    run_step joint "$PROFILE_SECONDS"
    run_step memory ""
    ;;
  *) run_step "$MODE" "$PROFILE_SECONDS" ;;
esac

if [ "$MODE" = report ]; then
  python3 "$ROOT/ops/profile-replay-analyze.py" export "$PROFILE_DIR" >/dev/null
  mkdir -p "$PROFILE_DIR/report"
  cp "$PROFILE_DIR/export.json" "$PROFILE_DIR/report/profile.json"
  python3 "$ROOT/ops/profile-replay-analyze.py" render "$PROFILE_DIR/report" --quiet
  echo "complete report: ${PROFILE_DIR}/report/index.html"
  exit 0
fi

echo
echo "session directory: ${PROFILE_DIR}"
echo "next on-host:      make profile-export   # defaults to this session"
echo "                   make profile-render   # self-contained HTML report"
echo "report:            ${PROFILE_DIR}/report/index.html"
echo "local alternative: python3 ops/profile-replay-analyze.py fetch <report-dir> --remote-directory ${PROFILE_DIR}"
echo "                   python3 ops/profile-replay-analyze.py render <report-dir>   # full auxiliary exports"
