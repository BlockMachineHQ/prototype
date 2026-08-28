# ─────────────────────────────────────────────────────────────────────
# BlockMachine (bm) — local operator Makefile
#
# Common flows:
#   make gate        # local release gate
#   make run         # run bm locally (release, CLI defaults)
# ─────────────────────────────────────────────────────────────────────

.DEFAULT_GOAL := help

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

run: ## run bm (release, CLI defaults; EXTRA_FLAGS passthrough)
	cargo run -p bm --release --locked -- $(EXTRA_FLAGS)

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
