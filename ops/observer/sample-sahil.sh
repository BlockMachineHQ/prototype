#!/usr/bin/env bash
# Bounded allowlisted evidence only. No environment, keypair, or service config.
set -euo pipefail
root=/home/aniket/observer/pre-latch-20260907
test "$(hostname)" = sahil-server
test "$(id -un)" = aniket
test "$(realpath "$root")" = "$root"
test "$(realpath "$root/capture")" = "$root/capture"
sample="$root/capture/sample-$(date -u +%Y%m%dT%H%M%S.%N).txt"
set -o noclobber
{
    date -u --iso-8601=seconds
    tmux list-panes -a -F '#{session_name} #{pane_pid} #{pane_current_command} #{pane_dead} #{pane_dead_status}'
    ps -C cargo,rustc,agave-validator -o pid,ppid,comm,etime,rss,pcpu || true
    free -b
    df -B1 "$root"
    cat /proc/pressure/memory /proc/pressure/io
    rg '^(pgmajfault|pgscan_direct|pgsteal_direct|oom_kill) ' /proc/vmstat
    cat /sys/fs/cgroup/user.slice/user-"$(id -u)".slice/memory.events
    ss -lntup '( sport = :8899 or sport = :8900 or sport = :8101 )'
    if test -f "$root/capture/validator.pid"; then
        pid=$(cat "$root/capture/validator.pid")
        if test -e "/proc/$pid/exe"; then
            test "$(readlink "/proc/$pid/exe")" = "$root/build/release/agave-validator"
            readlink "/proc/$pid/exe"
            rg '^(Name|State|Pid|PPid|VmPeak|VmRSS|RssAnon|RssFile|Threads):' "/proc/$pid/status"
            cat "/proc/$pid/io"
        fi
    fi
    for name in build.exit validator.exit binary-version.txt; do
        if test -f "$root/capture/$name"; then
            printf '%s: ' "$name"
            cat "$root/capture/$name"
        fi
    done
    if test -f "$root/logs/validator.log"; then
        tail -n 30 "$root/logs/validator.log"
    else
        tail -n 20 "$root/logs/build.log"
    fi
} > "$sample" 2>&1
cat "$sample"
