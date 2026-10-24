# Local development

Builds and ordinary tests need no private hosts, validator identity, Jito feed,
or snapshot. Runtime setup is separate: see [Running bm](../running.md).
This is a pre-Alpenglow prototype, not a supported current-mainnet client.

## Prerequisites

- Git and access to crates.io and the public Git dependencies for the initial
  fetch. `Cargo.lock` and the immutable Agave revision in `Cargo.toml` define
  dependency identity; a separately cloned Agave tree is not required.
- Rust/Cargo with edition 2024 support, plus `rustfmt` and `clippy`. The repository
  does not pin a Rust toolchain or declare a tested minimum Rust version.
- A native C/C++ compiler and linker, Make, Clang/libclang (RocksDB bindgen),
  `pkg-config`, OpenSSL development headers/libraries, and protobuf tooling.
  Native dependencies include RocksDB, compression libraries, jemalloc and
  protobuf; allow substantial disk space and compilation time.
- `protoc` on `PATH`, or an absolute executable path in `PROTOC`.
  `fanout/stream/build.rs` requires it. Agave's `storage-proto/build.rs` has its
  own bundled-protobuf fallback; that does not supply protoc to bm-stream.
- Python 3 for the two profiler selftests; Bash for Makefile recipes.

On Debian/Ubuntu, a starting package set is `build-essential clang libclang-dev
pkg-config libssl-dev protobuf-compiler autoconf automake libtool python3 git`.
On macOS, install Xcode Command Line Tools and equivalent packages (for example
Homebrew `llvm pkg-config openssl@3 protobuf autoconf automake libtool`). If
discovery fails, point `LIBCLANG_PATH` at the installed LLVM library directory
and `PKG_CONFIG_PATH` at OpenSSL's pkgconfig directory. These are prerequisite
recipes, not a newly validated clean-machine installation matrix.

### Recorded toolchain evidence

The [October 14 report](../reports/2026-10-14-repair-window-lock-scope.md#correctness-and-gate)
records Rust **1.96.1** workspace release tests/build and profiler selftests
passing on the local Apple Silicon macOS setup. Its full gate stopped on
pre-existing replay Clippy `nonminimal_bool` diagnostics. Rust 1.99 was used for
the report's microbenchmarks and introduced another existing-code lint warning.
These are revision-specific observations, not a guarantee that every newer
compiler passes. No new clean-clone build was performed for this guide.

## Fresh checkout

From the repository root, after installing the prerequisites and selecting an
installed toolchain (Rust 1.96.1 is the recorded baseline):

```sh
rustc --version
cargo --version
protoc --version
cargo fetch --locked
make build
make test
```

`make build` builds the whole workspace in release mode with `--locked`.
`make test` runs workspace release tests with `--locked`, first raising the
open-file soft limit to 65536. If the shell's hard limit prevents that, adjust
the local limit before testing; the recipe stops rather than silently using a
lower limit. Tests include local socket/subprocess fixtures; this is not a live
cluster acceptance run. CLI parse tests also construct DNS-resolving defaults,
so the full test suite is not guaranteed network-independent.

The complete local gate is:

```sh
make gate
```

It runs formatting, workspace all-target checking, Clippy with warnings denied,
release tests, release build, and profiler selftests. `make profile-selftest`
needs no remote host or running bm. Record failures, including toolchain-dependent
lints, instead of describing a partial gate as passing.

## Offline builds after fetching

An empty Cargo cache cannot build this workspace offline. Once the selected
target's registry packages and Git sources are cached, use:

```sh
cargo build --workspace --release --locked --offline
CARGO_NET_OFFLINE=true make gate
```

Install system dependencies and Rust components before going offline as well.
`--locked` prevents dependency resolution changes; `--offline` prevents Cargo
network access. It does not make tests or the resulting application offline.
Missing cached dependencies require another fetch with network access; retaining
`Cargo.lock` matters. Changing target or toolchain may require additional inputs.

For a narrow change, start with the relevant crate's tests, then the applicable
workspace checks. See [Contributing](../../CONTRIBUTING.md) for evidence and
review expectations.
