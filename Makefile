# ─────────────────────────────────────────────────────────────────────
# BlockMachine (bm) — local operator Makefile
#
# Common flows:
#   make gate        # local release gate
#   make run         # run bm locally (release, BM_FLAGS; logs to ~/.blockmachine/logs/)
#   make stop        # signal bm directly, wait, verify its clean checkpoint
#   make bench       # head-to-head Yellowstone slot-stream bench (BENCH_* vars)
# ─────────────────────────────────────────────────────────────────────

.DEFAULT_GOAL := help

# Recipes use bash features (PIPESTATUS in run); /bin/sh may be dash.
SHELL := /bin/bash

# ── Ingress host (bm-infra) ─────────────────────────────────────────
# F1: shred ingress — Jito fanout forwarded directly to JITO_BIND below.
F1_HOST ?= bm-eu-f1
F1_IP   ?= 159.195.49.63

# ── Ports / binds ───────────────────────────────────────────────────
# JITO_BIND 0.0.0.0 receives F1's direct Jito fanout on UDP :8001;
# use 127.0.0.1:8001 instead when a local shredstream-proxy runs.
GOSSIP_HOST  ?= 0.0.0.0:8002
REPAIR_PORT  ?= 9001
JITO_BIND    ?= 0.0.0.0:8001
METRICS_BIND ?= 0.0.0.0:9100
# API plugins: JSON-RPC on :8100, Yellowstone gRPC on :8101. Bound to all
# interfaces so the nftables 8100/8101 rules can reach them.
RPC_BIND     ?= 0.0.0.0:8100
STREAM_BIND  ?= 0.0.0.0:8101

# ── Resource envelope (halved 2026-08-16 observed-safe profile) ─────
SHRED_RAM_SLOTS  ?= 2048
SHRED_RAM_BYTES  ?= 2147483648
READ_CACHE_BYTES ?= 4294967296

# ── Fanout bench (bm-bench) ─────────────────────────────────────────
# Head-to-head Yellowstone slot-stream comparison (bin/bench). A: sahil's
# Agave + Yellowstone; B: bm on A1 :8101 (open per ops/hosts/nftables.conf).
# x-tokens are never defaulted here: export A_X_TOKEN/B_X_TOKEN to reach
# endpoints that require one (the binary reads them from the environment).
BENCH_A_ENDPOINT ?= grpc://159.195.206.123:8101
BENCH_B_ENDPOINT ?= grpc://152.53.162.73:8101
BENCH_A_LABEL    ?= agave
BENCH_B_LABEL    ?= bm
BENCH_DURATION   ?= 60
BENCH_FLAGS ?= head-to-head \
	--a-endpoint $(BENCH_A_ENDPOINT) \
	--b-endpoint $(BENCH_B_ENDPOINT) \
	--a-label $(BENCH_A_LABEL) \
	--b-label $(BENCH_B_LABEL) \
	--duration $(BENCH_DURATION)

# ── Capacity bench (bm-bench capacity) ──────────────────────────────
# Concurrent-user staircase against one bm host (runbook:
# docs/development/capacity-bench.md). Defaults point at the bench host's
# public 8100/8101/9100 surfaces; override CAP_* per run.
CAP_GRPC    ?= grpc://127.0.0.1:8101
CAP_RPC     ?= http://127.0.0.1:8100
CAP_METRICS ?= http://127.0.0.1:9100
CAP_PROFILE ?= slots
CAP_LEVELS  ?= 10,25,50,100,200,400,800
CAP_HOLD    ?= 120
CAP_OUT     ?= ~/.blockmachine/bench
CAPACITY_FLAGS ?= capacity \
	--grpc-endpoint $(CAP_GRPC) \
	--rpc-endpoint $(CAP_RPC) \
	--metrics-endpoint $(CAP_METRICS) \
	--profile $(CAP_PROFILE) \
	--levels $(CAP_LEVELS) \
	--hold-secs $(CAP_HOLD) \
	--out $(CAP_OUT)/$(CAP_PROFILE)-$$(date -u +%Y%m%dT%H%M%SZ)

# ── Local state dirs (CLI defaults, overridable) ────────────────────
LOGS_DIR     ?= ~/.blockmachine/logs
LEDGER_DIR   ?= ~/.blockmachine/ledger
SNAPSHOT_DIR ?= ~/.blockmachine/snapshots

# ── Launch flags ────────────────────────────────────────────────────
# --fresh-snapshot is the store-safety default: never implicitly reopen
# a leftover store. Removing it is only valid under an approval
# that permits reopening a clean published checkpoint.
BM_FLAGS ?= --fresh-snapshot \
	--ingress jito \
	--ledger-dir $(LEDGER_DIR) \
	--snapshot-archives-dir $(SNAPSHOT_DIR) \
	--gossip-host $(GOSSIP_HOST) \
	--jito-bind $(JITO_BIND) \
	--repair-port $(REPAIR_PORT) \
	--metrics-bind $(METRICS_BIND) \
	--rpc-bind $(RPC_BIND) \
	--stream-bind $(STREAM_BIND) \
	--shred-ram-slots $(SHRED_RAM_SLOTS) \
	--shred-ram-bytes $(SHRED_RAM_BYTES) \
	--read-cache-bytes $(READ_CACHE_BYTES)
# Ad-hoc passthrough for run, e.g. EXTRA_FLAGS="--identity <path>"
EXTRA_FLAGS ?=

# stop: seconds to wait after one direct SIGINT before failing. Never
# escalates — a checkpoint stop can legitimately take tens of seconds.
STOP_TIMEOUT ?= 900

.PHONY: help all build run stop bench bench-capacity test clean fmt-check check clippy gate

help: ## show this help
	@awk 'BEGIN { FS = ":.*## " } \
	/^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } \
	/^[a-zA-Z0-9_.-]+:.*## / { printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2 }' \
	$(firstword $(MAKEFILE_LIST))

##@ Local
all: build test ## build + test

gate: fmt-check check clippy test build ## full release gate (STATUS.md)

build: ## cargo build (release, locked)
	cargo build --workspace --release --locked

run: ## run bm (release, BM_FLAGS; tee to ~/.blockmachine/logs/bm-<stamp>.log)
	@mkdir -p $(LOGS_DIR)
	@LOG=$(LOGS_DIR)/bm-$$(date -u +%Y%m%dT%H%M%SZ).log; \
	echo "log: $$LOG"; \
	cargo run -p bm --release --locked -- $(BM_FLAGS) $(EXTRA_FLAGS) 2>&1 | tee "$$LOG"; \
	st=$${PIPESTATUS[0]}; \
	printf '[bm] exited status=%s\n' "$$st" | tee -a "$$LOG"; \
	exit $$st

# Checkpoint-safe stop, ported from the proven D1 `d1-stop` (69fca45): a
# terminal Ctrl+C SIGINTs the whole `make run` foreground group (make,
# cargo, tee), so bm is torn down with the pipeline or drains with its
# output lost and no checkpoint is published. This target signals ONLY
# the bm process whose /proc/<pid>/exe is exactly this checkout's binary,
# once, then waits without escalation and verifies the clean checkpoint.
# Stop bm before rebuilding: a replaced binary no longer matches exactly
# and this target refuses to signal it.
stop: ## signal bm directly (one SIGINT), wait, verify its clean checkpoint
	@set -u; \
	[ -d /proc ] || { echo "ERROR: make stop requires /proc (Linux host)"; exit 1; }; \
	BIN=$(CURDIR)/target/release/bm; \
	pid=; matches=0; \
	for proc in /proc/[0-9]*; do \
	  [ "$$(readlink -f "$$proc/exe" 2>/dev/null)" = "$$BIN" ] || continue; \
	  pid=$${proc##*/}; matches=$$((matches + 1)); \
	done; \
	if [ "$$matches" -eq 0 ]; then \
	  echo "no bm process for $$BIN — nothing to stop"; \
	  pgrep -x bm >/dev/null 2>&1 && { echo "WARNING: a different bm process exists:"; pgrep -ax bm; }; \
	  exit 0; \
	fi; \
	if [ "$$matches" -ne 1 ]; then echo "ERROR: found $$matches processes using $$BIN; refusing to signal"; exit 1; fi; \
	LOG=$$(ls -t $(LOGS_DIR)/*.log 2>/dev/null | head -n 1); \
	[ -n "$$LOG" ] || { echo "ERROR: no run log under $(LOGS_DIR); refusing to signal"; exit 1; }; \
	kill -INT "$$pid"; \
	echo "sent SIGINT directly to bm pid=$$pid; waiting up to $(STOP_TIMEOUT)s"; \
	elapsed=0; \
	while kill -0 "$$pid" 2>/dev/null; do \
	  if [ "$$elapsed" -ge "$(STOP_TIMEOUT)" ]; then \
	    echo "ERROR: bm is still running after $(STOP_TIMEOUT)s; no additional signal sent"; exit 124; \
	  fi; \
	  sleep 1; elapsed=$$((elapsed + 1)); \
	done; \
	exit_line=; log_wait=0; \
	while [ "$$log_wait" -lt 10 ]; do \
	  exit_line=$$(grep -a "\[bm\] exited status=" "$$LOG" | tail -n 1); \
	  [ -n "$$exit_line" ] && break; \
	  sleep 1; log_wait=$$((log_wait + 1)); \
	done; \
	case "$$exit_line" in *"[bm] exited status=0"*) ;; *) echo "ERROR: missing successful bm exit in $$LOG"; exit 1;; esac; \
	db=$(LEDGER_DIR)/extracted/db; \
	[ -s "$$db/state.bin" ] || { echo "ERROR: missing shutdown checkpoint $$db/state.bin"; exit 1; }; \
	[ -s "$$db/meta/resume_checkpoint" ] || { echo "ERROR: missing resume marker $$db/meta/resume_checkpoint"; exit 1; }; \
	[ ! -e "$$db/delta/dirty" ] || { echo "ERROR: dirty marker remains at $$db/delta/dirty"; exit 1; }; \
	[ ! -e "$$db/state.bin.tmp" ] || { echo "ERROR: temporary checkpoint remains at $$db/state.bin.tmp"; exit 1; }; \
	echo "$$exit_line"; \
	echo "clean checkpoint verified: $$db/state.bin"

bench: ## run bm-bench head-to-head slot-stream comparison (BENCH_* vars)
	cargo run -p bm-bench --release --locked -- $(BENCH_FLAGS)

bench-capacity: ## run bm-bench capacity staircase (CAP_* vars; runbook docs/development/capacity-bench.md)
	cargo run -p bm-bench --release --locked -- $(CAPACITY_FLAGS)

test: ## cargo test (release, locked)
	ulimit -n 65536 && cargo test --workspace --release --locked

fmt-check: ## cargo fmt --check
	cargo fmt --all -- --check

check: ## cargo check --all-targets
	cargo check --workspace --all-targets --locked

clippy: ## cargo clippy with -D warnings
	cargo clippy --workspace --all-targets --locked -- -D warnings

clean: ## cargo clean (local target/ only)
	cargo clean
