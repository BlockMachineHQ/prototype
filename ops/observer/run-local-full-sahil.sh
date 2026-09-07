#!/usr/bin/env bash
# One explicitly selected local-full leg. No stop, retry, or snapshot fetch.
set -euo pipefail
root=/home/aniket/observer/pre-latch-20260907
leg="$root/local-full-leg-2"
binary="$root/build/release/agave-validator"
test "$(hostname)" = sahil-server
test "$(id -un)" = aniket
test "$(realpath "$root")" = "$root"
test "$(git -C "$root/src" rev-parse HEAD)" = 3e516432e5d4029c16ee88c59a9bda02e997cb5a
test "$(sha256sum "$binary" | cut -d ' ' -f 1)" = 4b8db0b5526ec19262303273544a849f742843a47784fa69507171eacd7eb0eb
args=(
    --identity /home/aniket/.config/solana/id.json
    --vote-account G45Lc4adCDjsCnd8CQhsyEt4MhTDqgLHSV1oZBuSPx2P
    --no-voting --no-xdp --no-port-check
    --ledger "$leg/ledger" --accounts "$leg/accounts"
    --accounts-index-path "$leg/index" --snapshots "$leg/snapshots" --tower "$leg/tower"
    --no-snapshot-fetch --no-incremental-snapshots
    --use-snapshot-archives-at-startup always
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
    --log "$leg/logs/validator.log"
)
if test "$#" -eq 1 && test "$1" = --check-profile; then
    exec "$binary" "${args[@]}" --help
fi
test "$#" -eq 0
! pgrep -x agave-validator
! pgrep -x cargo
! pgrep -x rustc
test -f "$root/capture/validator.exit"
python3 -B "$root/capture/prepare-local-full.py" --verify
for child in ledger accounts index tower logs; do
    test -z "$(ls -A "$leg/$child")"
done
test ! -e "$leg/capture/resolver-source.ndjson"
test ! -L "$leg/capture/resolver-source.ndjson"
test -z "$(ss -H -lntup '( sport = :8899 or sport = :8900 or ( sport >= :8001 and sport <= :8032 ) )')"
export RUST_LOG=info,solana_metrics=off
export BM_OBSERVER_JOURNAL="$leg/capture/resolver-source.ndjson"
set -o noclobber
{
    date -u --iso-8601=seconds
    printf 'FRESH LOCAL FULL ONLY; pin + observer-resolver-journal-v1; STRICT CAPTURE INCOMPLETE\n'
    printf '%q ' "$binary" "${args[@]}"
    printf '\n'
    cat "$leg/capture/selected-input.json"
    sha256sum "$binary" "$root/capture/agave-resolver-journal-v1.patch" \
        "$root/capture/run-local-full-sahil.sh" "$root/capture/prepare-local-full.py"
    free -b
    df -B1 "$root"
    cat /sys/fs/cgroup/user.slice/user-"$(id -u)".slice/memory.events
} > "$leg/capture/run-start.txt"
"$binary" "${args[@]}" > "$leg/logs/launcher.log" 2>&1 &
pid=$!
printf '%s\n' "$pid" > "$leg/capture/validator.pid"
set +e
wait "$pid"
result=$?
set -e
printf '%s\n' "$result" > "$leg/capture/validator.exit"
date -u --iso-8601=seconds > "$leg/capture/run-finished.txt"
exit "$result"
