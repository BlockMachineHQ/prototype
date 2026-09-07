#!/usr/bin/env bash
# Run only inside the operator-owned root, in a retained tmux pane.
set -euo pipefail
root=/home/aniket/observer/pre-latch-20260907
pin=3e516432e5d4029c16ee88c59a9bda02e997cb5a
test "$(hostname)" = sahil-server
test "$(id -un)" = aniket
test "$(realpath "$root")" = "$root"
test "$PWD" = "$root/src"
test "$(git rev-parse HEAD)" = "$pin"
! pgrep -x agave-validator
! pgrep -x cargo
! pgrep -x rustc
test ! -e "$root/capture/build.exit"
export PATH=/home/aniket/.cargo/bin:/usr/local/bin:/usr/bin:/bin
export CARGO_TARGET_DIR="$root/build"
export CARGO_BUILD_JOBS=3
{
    date -u --iso-8601=seconds
    git rev-parse HEAD
    git status --short
    sha256sum Cargo.lock "$root/capture/agave-resolver-journal-v1.patch"
    rustc +1.96.1 --version
    cargo +1.96.1 --version
    free -b
    df -B1 "$root"
} > "$root/capture/build-start.txt"
set +e
cargo +1.96.1 build --locked --release --package agave-validator --bin agave-validator --jobs 3 \
    > "$root/logs/build.log" 2>&1
result=$?
set -e
printf '%s\n' "$result" > "$root/capture/build.exit"
if test "$result" -eq 0; then
    sha256sum "$root/build/release/agave-validator" > "$root/capture/binary.sha256"
    "$root/build/release/agave-validator" --version > "$root/capture/binary-version.txt"
    "$root/build/release/agave-validator" --help > "$root/capture/binary-help.txt"
fi
date -u --iso-8601=seconds > "$root/capture/build-finished.txt"
exit "$result"
