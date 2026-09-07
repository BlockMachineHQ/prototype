#!/usr/bin/env bash
# Evidence-only bounded archive watcher, not a validator watchdog or retry loop.
set -euo pipefail
root=/home/aniket/observer/pre-latch-20260907
test "$(hostname)" = sahil-server
test "$(id -un)" = aniket
for path in "$root" "$root/capture" "$root/logs" "$root/snapshots"; do
    test "$(realpath "$path")" = "$path"
done
pid=$(cat "$root/capture/validator.pid")
test "$(readlink "/proc/$pid/exe")" = "$root/build/release/agave-validator"
test "$(sha256sum "/proc/$pid/exe" | cut -d ' ' -f 1)" = 4b8db0b5526ec19262303273544a849f742843a47784fa69507171eacd7eb0eb
set -o noclobber
{
    date -u --iso-8601=seconds
    printf 'launcher_pid=%s validator_pid=%s horizon_seconds=43200\n' "$$" "$pid"
    sha256sum "$root/capture/preserve-inputs-v2.py" "$root/capture/watch-inputs-sahil.sh"
} > "$root/capture/input-watch-v2-start.txt"
set +e
python3 -B "$root/capture/preserve-inputs-v2.py" --watch-seconds 43200 \
    > "$root/logs/input-preservation-v2.log" 2>&1
result=$?
set -e
printf '%s\n' "$result" > "$root/capture/input-watch-v2.exit"
date -u --iso-8601=seconds > "$root/capture/input-watch-v2-finished.txt"
exit "$result"
