#!/usr/bin/env python3
"""Resource sampler for `bm` runs. Pure stdlib, reads /proc.

Usage: bm-sampler.py [interval_s] [bm_log] [out_csv] [disk_dev]
Samples until killed (Ctrl-C / tmux kill). One CSV row per interval while the
`bm` process is alive; tags each row with the current pipeline phase parsed
from the bm log tail.

Columns:
  ts_iso, elapsed_s, phase,
  proc_rss_mb,        process RSS (MiB)
  proc_cpu_pct,       process CPU% (sum of cores; >100 = multi-core)
  sys_cpu_busy_pct,   system-wide 100 - idle%
  sys_iowait_pct,     system-wide iowait%
  disk_read_mbps,     device read throughput (MiB/s)
  disk_write_mbps,    device write throughput (MiB/s)
  load1,              1-min load average
  mem_used_gb         system memory used (MiB->GiB), excl. buff/cache
"""
import glob
import os
import sys
import time

INTERVAL = float(sys.argv[1]) if len(sys.argv) > 1 else 3.0
LOG = sys.argv[2] if len(sys.argv) > 2 else "/home/sol/bm-bench-run.log"
OUT = sys.argv[3] if len(sys.argv) > 3 else "/home/sol/bm-bench-metrics.csv"
DISK = sys.argv[4] if len(sys.argv) > 4 else "vda"
CLK = os.sysconf("SC_CLK_TCK")

PHASE_KEYS = [
    "TVU shred ingest running", "phase 5", "phase 4", "phase 3", "phase 2",
    "merge done", "phase C", "phase B", "opening store", "extract done",
    "phase A", "phase 1",
]


def find_pid():
    for p in glob.glob("/proc/[0-9]*/comm"):
        try:
            if open(p).read().strip() == "bm":
                return int(p.split("/")[2])
        except OSError:
            pass
    return None


def proc_stat():
    v = list(map(int, open("/proc/stat").readline().split()[1:]))
    return sum(v), v[3], v[4]  # total_ticks, idle_ticks, iowait_ticks


def disk_bytes(dev):
    for ln in open("/proc/diskstats"):
        f = ln.split()
        if f[2] == dev:
            return int(f[5]) * 512, int(f[9]) * 512  # read, write (sectors*512)
    return 0, 0


def pid_cpu(pid):
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    # after "comm)" : state is f[0]; utime=f[11], stime=f[12] (0-indexed here)
    return int(f[11]) + int(f[12])


def rss_mb(pid):
    for ln in open(f"/proc/{pid}/status"):
        if ln.startswith("VmRSS:"):
            return int(ln.split()[1]) / 1024.0
    return 0.0


def mem_used_gb():
    info = {}
    for ln in open("/proc/meminfo"):
        k, _, rest = ln.partition(":")
        info[k] = int(rest.split()[0])  # kB
    used = info["MemTotal"] - info.get("MemAvailable", info["MemFree"])
    return used / 1024.0 / 1024.0


def phase():
    try:
        with open(LOG, "rb") as fh:
            fh.seek(0, 2)
            sz = fh.tell()
            fh.seek(max(0, sz - 16384))
            chunk = fh.read().decode(errors="ignore")
        for ln in reversed(chunk.splitlines()):
            for k in PHASE_KEYS:
                if k in ln:
                    return k
    except OSError:
        pass
    return "?"


def main():
    with open(OUT, "w") as out:
        out.write("ts_iso,elapsed_s,phase,proc_rss_mb,proc_cpu_pct,"
                  "sys_cpu_busy_pct,sys_iowait_pct,disk_read_mbps,"
                  "disk_write_mbps,load1,mem_used_gb\n")
        out.flush()
        t0 = None
        prev = None  # (mono, total, idle, iowait, dread, dwrite, pid, pidcpu)
        while True:
            now = time.time()
            mono = time.monotonic()
            pid = find_pid()
            total, idle, iowait = proc_stat()
            dread, dwrite = disk_bytes(DISK)
            pcpu = pid_cpu(pid) if pid else 0
            if pid and t0 is None:
                t0 = now
            if prev and pid and prev[6] == pid:
                dt = mono - prev[0]
                dtot = max(1, total - prev[1])
                cpu_busy = 100.0 * (dtot - (idle - prev[2])) / dtot
                iow = 100.0 * (iowait - prev[3]) / dtot
                rd = (dread - prev[4]) / dt / 1048576.0
                wr = (dwrite - prev[5]) / dt / 1048576.0
                pcpu_pct = 100.0 * (pcpu - prev[7]) / CLK / dt
                load1 = open("/proc/loadavg").read().split()[0]
                row = (f"{time.strftime('%Y-%m-%dT%H:%M:%S', time.localtime(now))},"
                       f"{now - t0:.0f},{phase()},{rss_mb(pid):.0f},"
                       f"{pcpu_pct:.0f},{cpu_busy:.1f},{iow:.1f},"
                       f"{rd:.1f},{wr:.1f},{load1},{mem_used_gb():.1f}")
                out.write(row + "\n")
                out.flush()
                print(row, flush=True)
            prev = (mono, total, idle, iowait, dread, dwrite, pid, pcpu)
            time.sleep(INTERVAL)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
