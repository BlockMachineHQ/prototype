# ─────────────────────────────────────────────────────────────────────
# BlockMachine (bm) — local operator Makefile
#
# Common flows:
#   make gate        # local release gate
#   make run         # run bm locally (release, BM_FLAGS; logs to ~/.blockmachine/logs/)
#   make stop        # signal bm directly, wait, verify its clean checkpoint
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

# ── Local state dirs (CLI defaults, overridable) ────────────────────
LOGS_DIR     ?= ~/.blockmachine/logs
LEDGER_DIR   ?= ~/.blockmachine/ledger
SNAPSHOT_DIR ?= ~/.blockmachine/snapshots

# ── Launch flags ────────────────────────────────────────────────────
# Request a fresh bootstrap explicitly with EXTRA_FLAGS="--fresh-snapshot".
BM_FLAGS ?= --ingress jito \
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

# stop: seconds to wait after one direct SIGTERM before failing. Never
# escalates — a checkpoint stop can legitimately take tens of seconds.
STOP_TIMEOUT ?= 900

.PHONY: help all build run stop test clean fmt-check check clippy gate \
	profile profile-report profile-export profile-render profile-selftest

help: ## show this help
	@awk 'BEGIN { FS = ":.*## " } \
	/^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } \
	/^[a-zA-Z0-9_.-]+:.*## / { printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2 }' \
	$(firstword $(MAKEFILE_LIST))

##@ Local
all: build test ## build + test

gate: fmt-check check clippy test build profile-selftest ## full release gate (STATUS.md)

build: ## cargo build (release, locked)
	cargo build --workspace --release --locked

run: ## run bm (release, BM_FLAGS; tee to ~/.blockmachine/logs/bm-<stamp>.log)
	cargo build -p bm --release --locked
	@mkdir -p $(LOGS_DIR)
	@trap ':' INT; \
	LOG=$(LOGS_DIR)/bm-$$(date -u +%Y%m%dT%H%M%SZ).log; \
	echo "log: $$LOG"; \
	echo "stop: make stop (separate shell), or Ctrl+C twice within 2 seconds"; \
	./target/release/bm $(BM_FLAGS) $(EXTRA_FLAGS) 2>&1 | tee -i "$$LOG"; \
	st=$${PIPESTATUS[0]}; \
	printf '[bm] exited status=%s\n' "$$st" | tee -i -a "$$LOG"; \
	exit $$st

# The run shell traps (rather than inherits SIG_IGN for) SIGINT, and tee -i
# keeps logging while bm handles foreground-group Ctrl+C itself. Launch bm
# directly after building so cargo cannot interfere with its signal policy.
# Scripted stop bypasses interactive confirmation with one SIGTERM to ONLY
# the bm process whose /proc/<pid>/exe is exactly this checkout's binary,
# then waits without escalation and verifies the clean checkpoint.
# Stop bm before rebuilding: a replaced binary no longer matches exactly
# and this target refuses to signal it.
stop: ## signal bm directly (one SIGTERM), wait, verify its clean checkpoint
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
	kill -TERM "$$pid" || exit 1; \
	echo "sent SIGTERM directly to bm pid=$$pid; waiting up to $(STOP_TIMEOUT)s"; \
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

##@ Profiling (on-host, beside `make run`; see docs/development/hosts.md)
# Attach the bounded collector to the running bm process. Never stops/restarts
# bm; the Python collector owns identity, revision, health and output bounds.
# Run in a second tmux pane/window on the host, e.g. `make profile`.
PROFILE_MODE    ?= full
PROFILE_SECONDS ?= 30
PROFILE_DIR     ?=

profile-report: ## capture, export and render one exact profiling session
	PROFILE_SECONDS="$(PROFILE_SECONDS)" PROFILE_DIR="$(PROFILE_DIR)" ops/profile-attach.sh report

profile: ## attach profiler to running bm (MODE=full|joint|cpu|scheduler|switch-stacks|memory|baseline|pilot, SECONDS=30)
	PROFILE_SECONDS=$(PROFILE_SECONDS) PROFILE_DIR=$(PROFILE_DIR) \
		ops/profile-attach.sh $(PROFILE_MODE)

# Opt-in on-host decode (bounded sudo perf script); produces export.json inside
# the session directory. Capture and export are separate so the sudo decode is
# only combined by the explicit profile-report target. An unset PROFILE_DIR selects the
# newest profile-* session (stamp-named directories sort chronologically).
profile-export: ## decode+filter session captures into export.json (PROFILE_DIR=<session dir>, default newest)
	@set -u; \
	dir='$(PROFILE_DIR)'; \
	if [ -z "$$dir" ]; then \
	  dir=$$(ls -1d /home/bm/.blockmachine/logs/profile-* 2>/dev/null | sort | tail -n 1); \
	  [ -n "$$dir" ] || { echo "ERROR: no profile-* session under /home/bm/.blockmachine/logs"; exit 1; }; \
	  echo "profile session: $$dir"; \
	fi; \
	python3 ops/profile-replay-analyze.py export "$$dir"

# On-host report: renders the self-contained HTML and numeric summary from the
# session's export.json into <session>/report/. Derived artifacts only; the raw
# evidence directory is not modified.
profile-render: ## render session report into <session>/report/ (PROFILE_DIR=<session dir>, default newest)
	@set -u; \
	dir='$(PROFILE_DIR)'; \
	if [ -z "$$dir" ]; then \
	  dir=$$(ls -1d /home/bm/.blockmachine/logs/profile-* 2>/dev/null | sort | tail -n 1); \
	  [ -n "$$dir" ] || { echo "ERROR: no profile-* session under /home/bm/.blockmachine/logs"; exit 1; }; \
	  echo "profile session: $$dir"; \
	fi; \
	[ -s "$$dir/export.json" ] || { echo "ERROR: no export.json in $$dir; run 'make profile-export' first"; exit 1; }; \
	mkdir -p "$$dir/report"; \
	cp "$$dir/export.json" "$$dir/report/profile.json"; \
	python3 ops/profile-replay-analyze.py render "$$dir/report" --final-only --quiet; \
	echo "report: $$dir/report/index.html"

profile-selftest: ## run profiler collector/analyzer self-tests (no host access)
	python3 ops/profile-replay-capture.py self-test
	python3 ops/profile-replay-analyze.py self-test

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
