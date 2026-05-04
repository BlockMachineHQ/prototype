#!/usr/bin/env bash
#
# snap-bench.sh — Solana snapshot download benchmarking harness
#
# What it does:
#   1. Discovers RPC peers serving a recent snapshot (via Solana gossip RPC).
#   2. Filters to peers serving an identical (slot, hash) snapshot file.
#   3. Runs aria2c with configurable parallelism, optionally multi-source.
#   4. Times the download, reports MB/s, peak/avg, per-peer contribution.
#   5. Lets you sweep configurations to find what actually works on your link.
#
# Usage:
#   ./snap-bench.sh [--mode MODE] [--peers N] [--connections N] [--rpc URL]
#                   [--out DIR] [--keep] [--full|--incremental]
#                   [--probe-secs N] [--min-speed KBPS]
#
# Modes:
#   single        One peer, one connection (baseline / worst case).
#   single-multi  One peer, N parallel connections (range requests).
#   multi         N peers, multi-source aggregate download.
#   sweep         Run all of the above back-to-back and compare.
#
# Examples:
#   ./snap-bench.sh --mode sweep --peers 5 --connections 16
#   ./snap-bench.sh --mode multi --peers 8 --connections 8 --keep
#   ./snap-bench.sh --mode single-multi --rpc https://api.mainnet-beta.solana.com
#   ./snap-bench.sh --mode sweep --min-speed 0           # don't filter peers
#   ./snap-bench.sh --probe-secs 6 --min-speed 200       # gentler probe
#   ./snap-bench.sh --probe-concurrency 16               # faster ranking, more contention
#   ./snap-bench.sh --out /mnt/data/snap-bench --keep    # use a real disk path
#
# Note on parallel probing: --probe-concurrency runs N probes simultaneously,
# which compresses the ranking phase from minutes to seconds. The trade-off is
# contention on your local downlink — if N probes together exceed your link
# capacity, each peer's reported speed under-estimates its true throughput. The
# *ranking* still holds (faster peers stay faster relative to slower ones), and
# multi-peer download itself causes the same contention, so this often reflects
# real conditions. For absolute per-peer numbers, set --probe-concurrency 1.
#
# IMPORTANT: defaults to $TMPDIR which on many Linux setups is tmpfs (RAM-backed)
# and capped at a few GB. For real (full) snapshot downloads, override with --out
# pointing at a disk path with adequate free space.
#
set -euo pipefail

# ---------- defaults ----------
MODE="sweep"
NUM_PEERS=5
CONNECTIONS=16
SPLIT_SIZE="10M"
RPC_URL="https://api.mainnet-beta.solana.com"
OUT_DIR="${TMPDIR:-/tmp}/snap-bench-$$"
KEEP=0
SNAP_KIND="full"           # full | incremental
TIMEOUT_SECS=900           # per-run cap
PROBE_SECS=4               # how long to probe each peer for speed-ranking
PROBE_CONCURRENCY=8        # how many peer probes to run in parallel
MIN_PEER_SPEED_KBPS=200    # drop peers slower than this in probe phase (0 = keep all)

# ---------- styling ----------
if [[ -t 1 ]]; then
  C_RST=$'\033[0m'; C_BLD=$'\033[1m'; C_DIM=$'\033[2m'
  C_GRN=$'\033[32m'; C_YLW=$'\033[33m'; C_RED=$'\033[31m'; C_CYN=$'\033[36m'
else
  C_RST=""; C_BLD=""; C_DIM=""; C_GRN=""; C_YLW=""; C_RED=""; C_CYN=""
fi

log()  { printf "%s[%s]%s %s\n" "$C_DIM" "$(date +%H:%M:%S)" "$C_RST" "$*" >&2; }
ok()   { printf "%s✓%s %s\n" "$C_GRN" "$C_RST" "$*" >&2; }
warn() { printf "%s!%s %s\n" "$C_YLW" "$C_RST" "$*" >&2; }
err()  { printf "%s✗%s %s\n" "$C_RED" "$C_RST" "$*" >&2; }
hdr()  { printf "\n%s%s===== %s =====%s\n" "$C_BLD" "$C_CYN" "$*" "$C_RST" >&2; }

# ---------- arg parsing ----------
while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode)         MODE="$2"; shift 2 ;;
    --peers)        NUM_PEERS="$2"; shift 2 ;;
    --connections)  CONNECTIONS="$2"; shift 2 ;;
    --split-size)   SPLIT_SIZE="$2"; shift 2 ;;
    --rpc)          RPC_URL="$2"; shift 2 ;;
    --out)          OUT_DIR="$2"; shift 2 ;;
    --keep)         KEEP=1; shift ;;
    --full)         SNAP_KIND="full"; shift ;;
    --incremental)  SNAP_KIND="incremental"; shift ;;
    --timeout)      TIMEOUT_SECS="$2"; shift 2 ;;
    --probe-secs)   PROBE_SECS="$2"; shift 2 ;;
    --probe-concurrency) PROBE_CONCURRENCY="$2"; shift 2 ;;
    --min-speed)    MIN_PEER_SPEED_KBPS="$2"; shift 2 ;;
    -h|--help)
      sed -n '2,38p' "$0"; exit 0 ;;
    *) err "unknown arg: $1"; exit 2 ;;
  esac
done

# ---------- preflight ----------
need() { command -v "$1" >/dev/null 2>&1 || { err "missing dep: $1"; exit 1; }; }
need aria2c
need curl
need jq
need awk

mkdir -p "$OUT_DIR"
cleanup() { [[ "$KEEP" -eq 1 ]] || rm -rf "$OUT_DIR"; }
trap cleanup EXIT

log "out dir: $OUT_DIR (keep=$KEEP)"
log "rpc:     $RPC_URL"
log "mode:    $MODE  peers=$NUM_PEERS  conns=$CONNECTIONS  kind=$SNAP_KIND"

# ---------- discover peers ----------
# Solana RPC: getClusterNodes returns gossip peers with rpc endpoints.
# We probe each peer's /snapshot.tar.bz2 redirect to learn the (slot,hash) it serves.
discover_peers() {
  hdr "Discovering peers"
  local resp
  resp=$(curl -fsS "$RPC_URL" \
    -H 'content-type: application/json' \
    -d '{"jsonrpc":"2.0","id":1,"method":"getClusterNodes"}') \
    || { err "RPC call failed"; return 1; }

  # Keep nodes that expose an rpc endpoint
  echo "$resp" | jq -r '.result[] | select(.rpc != null) | .rpc' \
    | sort -u > "$OUT_DIR/peers.all"
  local n; n=$(wc -l < "$OUT_DIR/peers.all")
  ok "found $n RPC-enabled peers"
}

# Probe a peer: fetch HEAD on snapshot endpoint, follow redirects, capture the
# resolved snapshot URL (which encodes slot + hash in the filename).
probe_peer() {
  local peer="$1"
  local endpoint
  if [[ "$SNAP_KIND" == "full" ]]; then
    endpoint="http://${peer}/snapshot.tar.bz2"
  else
    endpoint="http://${peer}/incremental-snapshot.tar.bz2"
  fi

  # -L follow redirects, -o /dev/null discard body, -w extract effective URL,
  # --max-time short — we only want the redirect target, not the file.
  local result
  result=$(curl -sIL --max-time 8 -o /dev/null \
    -w '%{http_code} %{url_effective} %{size_download}\n' \
    "$endpoint" 2>/dev/null) || return 1

  local code url
  code=$(echo "$result" | awk '{print $1}')
  url=$(echo  "$result" | awk '{print $2}')

  [[ "$code" == "200" ]] || return 1
  # extract filename, e.g. snapshot-298765432-9abcd...tar.zst
  local fname; fname=$(basename "$url" | sed 's/\?.*//')
  [[ "$fname" =~ snapshot-[0-9]+ ]] || return 1
  printf "%s\t%s\t%s\n" "$peer" "$fname" "$url"
}

probe_all() {
  hdr "Probing peers for snapshot identity"
  local total; total=$(wc -l < "$OUT_DIR/peers.all")
  log "probing up to $total peers in parallel..."

  # cap concurrent probes to avoid drowning the local resolver
  export -f probe_peer
  export SNAP_KIND
  : > "$OUT_DIR/peers.probed"
  while read -r p; do
    probe_peer "$p" &
    # throttle: max 32 concurrent
    while (( $(jobs -rp | wc -l) >= 32 )); do sleep 0.05; done
  done < "$OUT_DIR/peers.all" >> "$OUT_DIR/peers.probed"
  wait

  local got; got=$(wc -l < "$OUT_DIR/peers.probed")
  ok "$got peers responded with a snapshot"
}

# Pick the snapshot filename most peers agree on (the "consensus" snapshot).
# This is the file we'll multi-source.
pick_consensus_snapshot() {
  hdr "Selecting consensus snapshot"
  if [[ ! -s "$OUT_DIR/peers.probed" ]]; then
    err "no probed peers; cannot pick snapshot"
    return 1
  fi

  # Group by filename, count, sort desc
  awk -F'\t' '{print $2}' "$OUT_DIR/peers.probed" \
    | sort | uniq -c | sort -rn > "$OUT_DIR/snap.tally"

  local top_count top_name
  read -r top_count top_name < "$OUT_DIR/snap.tally"
  ok "consensus: $top_name ($top_count peers serving it)"

  # Filter peers serving the consensus snapshot
  awk -F'\t' -v name="$top_name" '$2 == name {print $3}' "$OUT_DIR/peers.probed" \
    > "$OUT_DIR/peers.consensus"

  CONSENSUS_NAME="$top_name"
  CONSENSUS_COUNT=$(wc -l < "$OUT_DIR/peers.consensus")
}

# Probe a single peer's throughput. Runs as a background task during ranking.
# Writes one line to $RESULTS_FILE: kbps\tbytes\thttp_code\turl
# Single-line writes < PIPE_BUF (4KB on Linux) are atomic — concurrent
# appends from sibling probes won't interleave.
probe_one_peer_speed() {
  local url="$1"
  local probe_secs="$2"
  local results_file="$3"
  local raw speed bytes code kbps
  raw=$(curl -sS --max-time "$probe_secs" --connect-timeout 3 -o /dev/null \
          -w '%{speed_download} %{size_download} %{http_code}' \
          "$url" 2>/dev/null || true)
  read -r speed bytes code <<<"$raw"
  speed=${speed:-0}; bytes=${bytes:-0}; code=${code:-000}
  kbps=$(awk -v s="$speed" 'BEGIN{ printf "%d", (s+0)/1024 }')
  printf "%s\t%s\t%s\t%s\n" "$kbps" "$bytes" "$code" "$url" >> "$results_file"
  # Per-probe progress to stderr; ordering will be by completion time, not input.
  printf "  %7s KB/s  %12s B  http=%s  %s\n" "$kbps" "$bytes" "$code" "$url" >&2
}

# Speed-probe peers in parallel, keep the fastest N.
#
# Bug-fix note (kept for posterity): curl with --max-time exits non-zero (28)
# when it hits the deadline mid-transfer. Earlier versions piped curl into
# awk; with `set -o pipefail`, the timeout made the whole pipeline "fail" and
# the speed reading got discarded — every peer reported 0 KB/s. We now capture
# the -w output via command substitution with `|| true`, so a timed-out curl
# still yields its accumulated speed_download value.
speed_rank_peers() {
  hdr "Speed-ranking peers (${PROBE_SECS}s probe, up to ${PROBE_CONCURRENCY} in parallel)"
  : > "$OUT_DIR/peers.ranked"
  local total
  total=$(wc -l < "$OUT_DIR/peers.consensus")
  log "probing $total peers..."

  export -f probe_one_peer_speed
  local t0; t0=$(date +%s)
  while read -r url; do
    probe_one_peer_speed "$url" "$PROBE_SECS" "$OUT_DIR/peers.ranked" &
    # Throttle: cap concurrent probes
    while (( $(jobs -rp | wc -l) >= PROBE_CONCURRENCY )); do sleep 0.05; done
  done < "$OUT_DIR/peers.consensus"
  wait
  local t1; t1=$(date +%s)
  log "probed $total peers in $((t1 - t0))s wall time"

  # peers.ranked columns: kbps  bytes  http_code  url
  sort -rn "$OUT_DIR/peers.ranked" \
    | awk -F'\t' -v min="$MIN_PEER_SPEED_KBPS" '$1 >= min {print $4}' \
    | head -n "$NUM_PEERS" > "$OUT_DIR/peers.fast"

  local kept; kept=$(wc -l < "$OUT_DIR/peers.fast")
  ok "kept $kept fastest peers (>= ${MIN_PEER_SPEED_KBPS} KB/s)"
  [[ "$kept" -gt 0 ]] || { err "no peers passed speed filter"; return 1; }
}

# ---------- the actual benchmark runs ----------
human_rate() {
  # bytes/sec -> human
  awk -v b="$1" 'BEGIN{
    split("B/s KB/s MB/s GB/s",u," ");
    i=1; while (b>=1024 && i<4){ b/=1024; i++ }
    printf "%.2f %s", b, u[i]
  }'
}

run_aria() {
  local label="$1"; shift
  local target="$OUT_DIR/dl.$label"
  rm -f "$target" "$target.aria2"

  hdr "RUN: $label"
  log "args: $*"

  local t0 t1 bytes rate
  t0=$(date +%s.%N)

  # --summary-interval=1 prints per-second progress to stderr; we tee it.
  # --console-log-level=warn silences noise but keeps errors.
  # --file-allocation=none avoids fallocate surprises on some FS.
  if ! timeout "$TIMEOUT_SECS" aria2c \
        --summary-interval=2 \
        --console-log-level=warn \
        --file-allocation=none \
        --allow-overwrite=true \
        --auto-file-renaming=false \
        --check-certificate=false \
        --connect-timeout=10 \
        --timeout=30 \
        --max-tries=2 \
        --retry-wait=2 \
        -d "$OUT_DIR" \
        -o "dl.$label" \
        "$@" 2> >(tee "$OUT_DIR/log.$label" >&2); then
    err "aria2c failed or timed out for run: $label"
    return 1
  fi

  t1=$(date +%s.%N)
  if [[ ! -f "$target" ]]; then
    err "no output file produced"
    return 1
  fi

  bytes=$(stat -c%s "$target" 2>/dev/null || stat -f%z "$target")
  rate=$(awk -v b="$bytes" -v t0="$t0" -v t1="$t1" 'BEGIN{ d=t1-t0; if(d>0) printf "%.0f", b/d; else print 0 }')
  local secs; secs=$(awk -v t0="$t0" -v t1="$t1" 'BEGIN{ printf "%.1f", t1-t0 }')

  ok "$label: $(human_rate "$rate")  ($bytes bytes in ${secs}s)"
  printf "%s\t%s\t%s\t%s\n" "$label" "$bytes" "$secs" "$rate" >> "$OUT_DIR/results.tsv"

  # Don't keep the file across runs unless requested
  [[ "$KEEP" -eq 1 ]] || rm -f "$target" "$target.aria2"
}

# ---------- mode runners ----------
mode_single() {
  local url; url=$(head -n1 "$OUT_DIR/peers.fast")
  run_aria "single" \
    -x 1 -s 1 -j 1 \
    "$url"
}

mode_single_multi() {
  local url; url=$(head -n1 "$OUT_DIR/peers.fast")
  run_aria "single-multi" \
    -x "$CONNECTIONS" -s "$CONNECTIONS" -j 1 \
    --min-split-size="$SPLIT_SIZE" \
    "$url"
}

mode_multi() {
  # All consensus peers as multi-source URLs
  mapfile -t urls < "$OUT_DIR/peers.fast"
  if [[ "${#urls[@]}" -lt 2 ]]; then
    warn "only ${#urls[@]} peer(s) — multi-mode degenerates to single"
  fi
  run_aria "multi" \
    -x "$CONNECTIONS" -s "$CONNECTIONS" -j "$CONNECTIONS" \
    --min-split-size="$SPLIT_SIZE" \
    "${urls[@]}"
}

# ---------- main ----------
discover_peers
probe_all
pick_consensus_snapshot
speed_rank_peers

: > "$OUT_DIR/results.tsv"

case "$MODE" in
  single)        mode_single ;;
  single-multi)  mode_single_multi ;;
  multi)         mode_multi ;;
  sweep)
    mode_single        || true
    mode_single_multi  || true
    mode_multi         || true
    ;;
  *) err "unknown mode: $MODE"; exit 2 ;;
esac

# ---------- report ----------
hdr "Results"
if [[ -s "$OUT_DIR/results.tsv" ]]; then
  printf "%-15s %15s %10s %15s\n" "MODE" "BYTES" "SECS" "RATE"
  printf "%-15s %15s %10s %15s\n" "----" "-----" "----" "----"
  while IFS=$'\t' read -r label bytes secs rate; do
    printf "%-15s %15s %10s %15s\n" "$label" "$bytes" "$secs" "$(human_rate "$rate")"
  done < "$OUT_DIR/results.tsv"
else
  warn "no successful runs to report"
fi

