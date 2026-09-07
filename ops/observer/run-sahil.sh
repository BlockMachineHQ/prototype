#!/usr/bin/env bash
# One fresh diagnostic leg only. No automatic retry or store reuse.
set -euo pipefail
root=/home/aniket/observer/pre-latch-20260907
binary="$root/build/release/agave-validator"
test "$(hostname)" = sahil-server
test "$(id -un)" = aniket
test "$(realpath "$root")" = "$root"
test "$PWD" = "$root"
test "$(git -C "$root/src" rev-parse HEAD)" = 3e516432e5d4029c16ee88c59a9bda02e997cb5a
! pgrep -x agave-validator
! pgrep -x cargo
! pgrep -x rustc
test "$(cat "$root/capture/build.exit")" = 0
sha256sum --check "$root/capture/binary.sha256"
test ! -e "$root/capture/run-start.txt"
for child in ledger accounts index snapshots tower; do
    test "$(realpath "$root/$child")" = "$root/$child"
    test -z "$(ls -A "$root/$child")"
done
test -z "$(ss -H -lntup '( sport = :8899 or sport = :8900 or ( sport >= :8001 and sport <= :8032 ) )')"
test -f /home/aniket/.config/solana/id.json
export RUST_LOG=info,solana_metrics=off
export BM_OBSERVER_JOURNAL="$root/capture/resolver-source.ndjson"
args=(
    --identity /home/aniket/.config/solana/id.json
    --vote-account G45Lc4adCDjsCnd8CQhsyEt4MhTDqgLHSV1oZBuSPx2P
    --no-voting --no-xdp --no-port-check
    --ledger "$root/ledger" --accounts "$root/accounts"
    --accounts-index-path "$root/index" --snapshots "$root/snapshots" --tower "$root/tower"
    --accounts-index-limit minimal
    --accounts-db-write-cache-limit 1Gi --accounts-db-read-cache-limit 1GB,1.1GB
    --disable-banking-trace --no-snapshots --limit-ledger-size 50000000
    --private-rpc --rpc-bind-address 127.0.0.1 --rpc-port 8899
    --rpc-threads 2 --rpc-blocking-threads 1
    --gossip-port 8002 --dynamic-port-range 8001-8032
    --entrypoint entrypoint.mainnet-beta.solana.com:8001
    --entrypoint entrypoint2.mainnet-beta.solana.com:8001
    --entrypoint entrypoint3.mainnet-beta.solana.com:8001
    --entrypoint entrypoint4.mainnet-beta.solana.com:8001
    --entrypoint entrypoint5.mainnet-beta.solana.com:8001
    --log "$root/logs/validator.log"
)
{
    date -u --iso-8601=seconds
    printf 'INSTRUMENTED pin + observer-resolver-journal-v1; STRICT CAPTURE INCOMPLETE\n'
    printf '%q ' "$binary" "${args[@]}"
    printf '\n'
    sha256sum "$binary" "$root/capture/agave-resolver-journal-v1.patch"
    free -b
    df -B1 "$root"
    cat /sys/fs/cgroup/user.slice/user-"$(id -u)".slice/memory.events
} > "$root/capture/run-start.txt"
"$binary" "${args[@]}" > "$root/logs/launcher.log" 2>&1 &
pid=$!
printf '%s\n' "$pid" > "$root/capture/validator.pid"
set +e
wait "$pid"
result=$?
set -e
printf '%s\n' "$result" > "$root/capture/validator.exit"
date -u --iso-8601=seconds > "$root/capture/run-finished.txt"
exit "$result"
