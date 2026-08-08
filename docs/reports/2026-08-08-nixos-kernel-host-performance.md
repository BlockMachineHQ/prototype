# NixOS kernel and host-performance A/B

**Date:** 2026-08-08 UTC
**Primary host:** `bm-eu-s1`, Netcup RS 4000 G12, 12 vCPU AMD EPYC
9645, 31 GiB RAM, 1-TiB VirtIO disk, no swap
**Network peer:** `bm-eu-p1`, same Netcup product and location
**Final S1 closure:**
`/nix/store/1s8nlza2qv1mzv5f7hnmgksq9gxsad3y-nixos-system-bm-eu-s1-26.05.20260806.445d861`

## Scope

Isolate the post-NixOS host-performance complaint without running bm, then land
only measured fleet policy suitable for horizontally scaled, replaceable bm
machines. Local stores are disposable restart accelerators, not backed-up
assets, but filesystem integrity remains required: a fail-closed rebuild is
preferable to silent replay corruption.

S1's active bm process was stopped through systemd. It published a clean final
checkpoint at slot `437967649` and exited successfully before testing. Jito was
also stopped for each S1 sample. P1 was not rebuilt or rebooted; it served only
as an iperf peer through transient, source-restricted firewall rules and a
transient systemd unit, all removed after every network run.

## Method

The comparison was A-B-A on the same S1 guest:

| Leg | Kernel | Relevant block read-ahead | UDP maxima |
|---|---|---:|---:|
| A1 | Linux 6.18.42 | 8192 KiB | 4 MiB |
| B | Linux 6.12.101 | 128 KiB | 208 KiB |
| A2 | Linux 6.18.42 | 8192 KiB | 4 MiB |

NixOS, userspace, filesystem, hardware, and benchmark tools were otherwise
unchanged. Tools came from the booted system's pinned nixpkgs revision
`445d861c6d31b4af0c79d8d4be2331f762a361d7`: fio 3.41, stress-ng
0.21.01, iperf 3.20, and sysstat 12.7.7.

CPU tests used three 20-second runs at 1/4/8/12 workers plus a 12-worker STREAM
variant. Disk tests used a dedicated 32-GiB file, never the block device: direct
sequential and 4-KiB random I/O, mixed 70/30 random I/O, fsync writes, and an
mmap random-read test. The first sequential-write comparison was confounded by
fresh allocation versus overwrite, so the decisive test deleted and recreated
the dedicated file on each kernel. Network tests covered one and twelve TCP
streams in both directions plus 1200-byte UDP at 100/500/1000 Mbit/s.

## Results

### CPU

| Test | 6.18 A1 median | 6.12 median | 6.18 A2 median |
|---|---:|---:|---:|
| 12-worker matrix, bogo ops/s | 11,278 | 10,714 | 10,599 |
| 12-worker stream, bogo ops/s | 20,504 | 18,984 | 18,580 |

A1-to-A2 variation exceeded the B-to-A2 difference. Linux 6.12 was 1.1% faster
than A2 compute and 2.2% faster than A2 stream; there is no defensible CPU
regression between the kernels. All legs scaled across twelve vCPUs without
steal-time or scheduler collapse.

### Disk

| fio workload | 6.18 A2 | 6.12 | Delta for 6.12 |
|---|---:|---:|---:|
| Fresh-file 1-MiB sequential write | 779 MiB/s | 1,896 MiB/s | **+143%, 2.43x** |
| 1-MiB sequential read, overwrite control | 4,096 MiB/s | 4,096 MiB/s | 0% |
| 4-KiB random read, QD1 | 34.5 MiB/s | 32.8 MiB/s | -4.9% |
| 4-KiB random read, QD3 | 101 MiB/s | 102 MiB/s | +1.0% |
| 4-KiB random read, QD32 | 391 MiB/s | 391 MiB/s | 0% |
| 4-KiB 70/30 mixed, QD32 total | 376 MiB/s | 364 MiB/s | -3.2% |
| 4-KiB write+fsync | 6,183 KiB/s | 6,849 KiB/s | +10.8% |
| mmap 4-KiB random read | 36.0 MiB/s | 31.8 MiB/s | -11.7% |

The main regression is fresh allocation/write throughput on 6.18, not raw CPU
or network capacity. The 6.12 gain is directly relevant to append segments and
checkpoint publication, while its direct random-read tradeoff is small except
for the synthetic mmap test. This also restores the kernel family used by the
former Debian `6.12.94` host.

### Network

Both kernels sustained approximately 2.1-2.38 Gbit/s TCP between S1 and P1.
At 1 Gbit/s UDP, 6.18's reverse sample lost 0.05%; untuned 6.12 lost 0.19% and
added 1,950 `UdpRcvbufErrors` on its fresh boot. Raising socket defaults to 4
MiB and maxima to 128 MiB produced zero new local `UdpRcvbufErrors` across three
subsequent reverse packet-rate runs. Those later runs encountered a repeatable
external 293-Mbit/s UDP policing ceiling, so their end-to-end loss is excluded;
only the unchanged local kernel error counter is used as evidence.

No evidence justified changing `netdev_max_backlog`, the `none` block scheduler,
the hypervisor's rotational flag, or explicit read-ahead. Those remain defaults.

## Result

The shared Netcup KVM profile now:

- pins Linux 6.12 LTS for both fleet roles;
- sets UDP send/receive defaults to 4 MiB and maxima to 128 MiB;
- tests both the kernel family and socket policy in the Nix host-policy check.

The complete x86_64 flake evaluation passed on S1, including both system
closures and `host-policy`. The final S1 closure rebooted successfully with
Linux `6.12.101`, 128-KiB block read-ahead, the declared socket values, default
backlog 1000, Jito and Alloy active, bm inactive, zero failed units, about 30
GiB available memory, and no kernel I/O/OOM/hung-task/watchdog entries. P1 was
not activated, so production remains on its prior closure until a separately
authorized deployment.

Raw text artifacts remain at `/var/lib/blockmachine/perf/` on disposable S1.
Their `SHA256SUMS` manifest hashes to
`4aec6bab138d29aa574f289c6f7352908acfd7c464b3a3ccf3a861176af70fb5`;
the two 32-GiB temporary data files were removed after hashing the result files.

This is host-substrate evidence only. It does not run bm, prove replay
throughput, close the 32-GiB memory gate, or advance fidelity/restart/epoch
acceptance.
