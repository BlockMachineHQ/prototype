# ─────────────────────────────────────────────────────────────────────
# BlockMachine (bm) — local operator Makefile
#
# Common flows:
#   make gate        # local release gate
#   make run         # run bm locally (release, BM_FLAGS; logs to ~/.blockmachine/logs/)
# ─────────────────────────────────────────────────────────────────────

.DEFAULT_GOAL := help

# ── Ingress hosts (bm-infra) ────────────────────────────────────────
# A1: snapshot provider. F1: shred ingress — Jito fanout forwarded
# directly to JITO_BIND below.
A1_HOST ?= bm-eu-a1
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

.PHONY: help all build run test clean fmt-check check clippy gate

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
	exit $${PIPESTATUS[0]}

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
