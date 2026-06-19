# BlockMachine `bm` — remote run/monitor/benchmark runbook

Operational guide for running the `bm` substrate on the remote **`snapshot`** host.
Written for an agent (or human) starting with **zero prior context**. Pair it with the
dated reports in `docs/reports/` for concrete numbers.

---

## 0. TL;DR

```sh
# from your laptop — all commands assume the `snapshot` SSH alias is configured
ssh -o ClearAllForwardings=yes snapshot 'bash -lc "cd /home/sol/prototype && git fetch && git checkout <branch> && cargo build -p bm --release"'

# run it — GOSSIP_HOST IS MANDATORY (see §4), use tmux so it survives SSH drops
scp -o ClearAllForwardings=yes docs/operations/scripts/bench-launch.sh snapshot:/home/sol/   # or hand-roll, see §6
ssh -o ClearAllForwardings=yes snapshot 'bash -lc "bash /home/sol/bench-launch.sh"'

# watch it
ssh -o ClearAllForwardings=yes snapshot 'tail -f /home/sol/bm-bench-run.log'   # Ctrl-C to detach
```

The things that bite you: **(1)** `bm` crashes at phase 5 without `GOSSIP_HOST` set (§4);
**(2)** the on-disk snapshot is weeks stale so live TVU decodes nothing (§9); **(3)** the host **ufw**
firewall drops unsolicited inbound UDP, so turbine reception is 0 until you open the TVU range (§4b).
None is a crash you caused — all are explained below.

---

## 1. Host access

- SSH alias: **`snapshot`** (user `sol`, IPv4 `152.53.86.48`).
- The SSH config sets up a local forward on `127.0.0.1:12345`; if that port is busy locally,
  **always pass `-o ClearAllForwardings=yes`** to non-interactive commands.
- The remote login shell is **fish**. For anything with POSIX syntax (`&&`, `2>&1`, `$(...)`,
  `VAR=val cmd`) wrap the remote command in **`bash -lc "..."`**. Plain `cd`/`tmux`/`ls` are fine
  in fish but don't risk it — default to `bash -lc`.
- Long monitoring SSH sessions get **reset by an idle middlebox** if no bytes flow for ~15-30 s.
  Add `-o ServerAliveInterval=15 -o ServerAliveCountMax=4` AND make remote wait-loops emit a
  heartbeat line each iteration (see §7). A reset only kills your SSH — the tmux run keeps going.
- Host: Debian, kernel 6.12, **12 vCPU AMD EPYC 9645 (AVX512)**, **31 GiB RAM, no swap**, root
  fs `/dev/vda4` ~1 TB (≈840 GB free with no store built).

---

## 2. Repo, branch, build

- Path: **`/home/sol/prototype`**, remote `origin` = `github.com/BlockMachineHQ/prototype.git`.
- Branch under test here: `replay-tvu-ingest-connect`. The host may sit on a local-only branch
  (e.g. `wip-rocksdb` with unpushed commits) — `git checkout <branch>` is safe, it leaves those
  commits on their branch.
- Build (release — always use release; debug is far too slow for 1 B-account unpack + sigverify):
  ```sh
  ssh -o ClearAllForwardings=yes snapshot 'bash -lc "cd /home/sol/prototype && cargo build -p bm --release"'
  ```
  Binary: `/home/sol/prototype/target/release/bm`. Incremental builds are ~20-30 s.

---

## 3. What `bm` does, in phases

`bin/bm/src/main.rs` runs straight-line phases (all thread-based, no tokio):

1. **phase 1 — snapshot acquisition.** Probe `<ledger>/extracted/db/`:
   - populated store (`bank_slot != 0`) → **reuse instantly** (skip gossip/download/unpack);
   - else a local archive in `<archives_dir>` → **unpack it** (skip gossip/download);
   - else → join gossip, discover, **download**, unpack.
2. **phase 2 — leader schedule** from the store (scan stake+vote owners, build `SlotPubkeys`).
   Fails fast if empty (an empty map silently discards every shred).
3. **phase 3 — replay driver** init (`bm_replay::OverlayStore` + `ReplayDriver`).
4. **phase 4 — re-join gossip** for TVU (the snapshot phase, if it ran, shut gossip down to
   bound an RSS leak).
5. **phase 5 — TVU ingest**: `bm_shred::spawn` binds/advertises TVU sockets and starts
   receiver → prefilter → sigverify → FEC decode; `bm_replay::spawn_feed` consumes decoded sets.
   Blocks until Ctrl-C or a 24 h watchdog.

---

## 4. ⚠️ MANDATORY: `GOSSIP_HOST`

`bm` defaults `--gossip-host` / `GOSSIP_HOST` to **`0.0.0.0:0`** (`bin/bm/src/cli.rs`). With that
default the node's own `ContactInfo` gets **no advertisable gossip address** (agave's socket
sanitizer rejects an unspecified IP + port 0), so **phase 5 crashes**:

```
phase 5: starting TVU shred ingest
Error: "ContactInfo has no gossip socket — gossip not started?"
```

Gossip itself works on the default (it discovers peers fine) — only the self-advertisement is
missing, and TVU needs it to tell leaders where to send shreds. **Always launch with a real
IPv4 host:**

```sh
GOSSIP_HOST=152.53.86.48:8001 RUST_LOG=info ./target/release/bm
```

- Use the **IPv4** `152.53.86.48` (gossip binds `socket2::Domain::IPV4`; the IPv6 that
  `curl ifconfig.me` returns will not work). Find it with `ip route get 1.1.1.1`.
- Port `8001` is the conventional gossip port; verify free with `ss -lun | grep :8001`.
- TVU sockets bind the range `8000-10000` (default, 8 sockets) and advertise `152.53.86.48:<port>`.

---

## 4b. ⚠️ Firewall — open the TVU UDP range (else turbine reception = 0)

The host runs **ufw** (iptables-nft) with `INPUT` policy **drop**. The only inbound that passes is
`ct state related,established` (so request/response traffic — gossip pulls, repair replies, the
snapshot download — works), plus SSH. There is **no inbound-UDP allow for the TVU range**, so
**unsolicited inbound turbine shreds are dropped** and `prefilter/sigverify/decode` show 0 packets.
Repair still works (request/response → conntrack-allowed), which is why catch-up runs anyway.

Open the range once (persists across reboots):

```sh
ssh -t snapshot 'sudo ufw allow 8000:10000/udp'    # needs sudo PASSWORD — must be interactive (-t)
ssh -o ClearAllForwardings=yes snapshot 'sudo ufw status verbose'   # confirm: 8000:10000/udp ALLOW Anywhere
```

- Source must be **Anywhere** — turbine comes from many leaders, repair from many peers.
- `sudo` on this host **prompts for a password** (no passwordless sudo): run it interactively
  (`ssh -t`) — a non-interactive `bash -lc "sudo ..."` will fail with "a password is required".
- Inspect the live ruleset with `sudo nft list ruleset` or `sudo iptables-save`.
- Stale cruft to ignore/clean: a dead `udp dport 8001` rule pinned to source `1.2.3.4` (0 packets),
  and TCP allows on 8000/9001 from earlier experiments.
- After opening: re-run `bm` and watch the TVU counters. Non-zero ⇒ firewall was the cause; still 0 ⇒
  the unstaked / not-in-turbine-tree question is the next thing to chase (or a provider-edge firewall).

---

## 5. Data locations & sizes

| Path | Purpose | Size when populated |
|------|---------|---------------------|
| `~/.config/solana/id.json` | validator identity keypair | — |
| `~/.blockmachine/ledger/extracted/db/` | rocksdb account store (the `AccountsStore`) | ~158 GB |
| `~/.blockmachine/snapshots/` | downloaded snapshot archives | ~120 GB (full + incremental) |

- **Store schema is versioned.** A store built by an older branch may be rejected:
  `Error: schema version mismatch: on-disk N, expected M`. To rebuild, **delete
  `extracted/db`** and re-run — phase 1 then unpacks the local archive (no re-download if the
  `snapshot-*.tar.zst` is still in `~/.blockmachine/snapshots`).
- `rm -rf extracted/db` is the supported reset; the archive is the source of truth.

---

## 6. Running it (tmux)

Use `docs/operations/scripts/bench-launch.sh` (in this repo) — it starts the sampler + `bm` in two tmux sessions
with correct quoting. Or, minimal run without the sampler:

```sh
ssh -o ClearAllForwardings=yes snapshot 'bash -lc "cd /home/sol/prototype && \
  tmux new-session -d -s bm-run -c /home/sol/prototype \
  '\''env GOSSIP_HOST=152.53.86.48:8001 RUST_LOG=info ./target/release/bm 2>&1 | tee /home/sol/bm-run.log'\''"'
```

Notes:
- `env VAR=val cmd` works in both bash and fish (don't rely on `VAR=val cmd` — fish rejects it).
- `tee` to a **fresh** log file per run so you parse only that run.
- Verify startup: `pgrep -a bm` and `tmux list-sessions`. If the tmux session vanished within
  seconds, `bm` exited fast — read the log for the error (e.g. schema mismatch, or §4).

---

## 7. Monitoring

```sh
# live tail
ssh -o ClearAllForwardings=yes snapshot 'tail -f /home/sol/bm-run.log'

# snapshot the tmux pane without attaching
ssh -o ClearAllForwardings=yes snapshot 'tmux capture-pane -t bm-run -p -S -200'

# attach interactively
ssh -t snapshot 'tmux attach -t bm-run'
```

The log is **very noisy** with `solana_metrics` gossip datapoints. Filter them:
`grep -av solana_metrics`. Strip ANSI color: `sed -E "s/\x1b\[[0-9;]*m//g"`.

**Wait for a milestone without burning many round-trips** — one SSH call that polls remotely,
breaks on a phase marker / error / process exit, and heartbeats each loop so the connection
stays warm:

```sh
ssh -o ClearAllForwardings=yes -o ServerAliveInterval=15 snapshot 'bash -lc "
for i in \$(seq 1 28); do
  pgrep -x bm >/dev/null || { echo PROCESS_EXITED; break; }
  grep -Eq \"TVU shred ingest running|Error|panic\" /home/sol/bm-run.log && { echo HIT; break; }
  echo hb-\$i \$(date +%H:%M:%S); sleep 15
done
grep -av solana_metrics /home/sol/bm-run.log | tail -20 | sed -E \"s/\x1b\[[0-9;]*m//g\""'
```

⚠️ Don't put parentheses `()` in `echo` inside a remote `bash -lc` string — it parses as a
subshell and errors. Avoid `(...)` in remote echo text.

Health-check the process directly:
```sh
ssh -o ClearAllForwardings=yes snapshot 'ps -o pid,%cpu,%mem,rss,etime -p $(pgrep -x bm)'
```

---

## 8. Benchmarking (resource sampler)

`docs/operations/scripts/bm-sampler.py` (pure stdlib, reads `/proc`) samples every N seconds while `bm` is alive
and writes a CSV. Columns:

```
ts_iso, elapsed_s, phase, proc_rss_mb, proc_cpu_pct, sys_cpu_busy_pct,
sys_iowait_pct, disk_read_mbps, disk_write_mbps, load1, mem_used_gb
```

- `proc_cpu_pct` is summed across cores (>100 = multi-core).
- `phase` is parsed from the bm log tail (phase A/B/C, phase 1-5, etc.).
- Disk device defaults to `vda` (root is `/dev/vda4`).

Run it alongside `bm` (the launcher does this automatically):
```sh
scp -o ClearAllForwardings=yes docs/operations/scripts/bm-sampler.py snapshot:/home/sol/
ssh -o ClearAllForwardings=yes snapshot 'bash -lc "tmux new-session -d -s bm-bench \
  \"python3 /home/sol/bm-sampler.py 3 /home/sol/bm-run.log /home/sol/bm-metrics.csv vda\""'
```

Pull + analyze:
```sh
scp -o ClearAllForwardings=yes snapshot:/home/sol/bm-metrics.csv runs/
# peak RSS per phase, peak iowait, etc. — see the dated *-benchmarks.md report
```

To benchmark the **heavy** path (unpack), you must force a fresh ingest: `rm -rf extracted/db`
first (the steady-state TVU run on a stale snapshot is idle and uninteresting to profile).

---

## 9. Why live TVU decodes nothing (not a bug)

The local snapshot is from a fixed slot (e.g. `422039182`, taken weeks ago). The prefilter
clamps `max_slot = bank_slot + 1024`, so **every live mainnet shred is dropped as "too new"**
and `bm_replay::feed` reports `decoded_sets=0 entries_replayed=0`. The pipeline is healthy;
there's just nothing in range. To exercise real decode/replay you need a **fresh** snapshot
within ~1024 slots of the live tip: remove `extracted/db` **and** the stale archives in
`~/.blockmachine/snapshots` so phase 1 discovers + downloads a current one.

---

## 10. Stopping

```sh
ssh -o ClearAllForwardings=yes snapshot 'tmux send-keys -t bm-run C-c'   # graceful (flips exit flag, joins, shuts gossip)
ssh -o ClearAllForwardings=yes snapshot 'tmux kill-session -t bm-bench'  # stop the sampler
```
Don't leave a stale-snapshot run alive — it idles for 24 h holding resources. Relaunch is instant
once the store is built.

---

## 11. Pipeline timeline & expected magnitudes

Mainnet snapshot @ slot ~422 M on this 12-vCPU / 31 GiB host (see the dated benchmark report for
the full per-phase table):

| Stage | ~Duration | Resource character |
|-------|-----------|--------------------|
| Phase A (scatter) | ~10 min | RSS ~4 GB (av.rs staging), proc CPU ~120%, disk **write** 0.5-0.9 GB/s |
| Phase B (sort+dedup+SST) | ~8 min | CPU-heavy (8-way rayon), RSS up to ~10 GB |
| Phase C (owner SST) | <1 s | trivial (owner index filtered to stake+vote) |
| bulk_load + open | seconds | SST ingest at LSM bottom (metadata, no rewrite) |
| phases 2-5 | ~20 s | leader-schedule scan + gossip reconnect + TVU bind |

Account counts seen: ~1.146 B scattered → ~1.131 B after dedup. `bank_slot` ends at the
incremental's slot.

---

## 12. Known issues / TODO

- **`gossip_host` default `0.0.0.0:0` makes a default-args run unusable** (§4) and the crash lands
  *after* the multi-minute store build. Fix: auto-detect public IP (ip-echo, like agave) or
  fail fast at startup with a clear message. Also reword `lib/shred/src/socket.rs:36` — gossip is
  started; only the advertisable address is missing.
- **Host ufw firewall blocks inbound turbine** (§4b): `INPUT` policy `drop` + only
  `established,related` allowed → unsolicited inbound UDP to the TVU range is dropped, so turbine
  reception is 0. `sudo ufw allow 8000:10000/udp` to test real turbine; repair is unaffected.
- Store schema bumps require a manual `rm -rf extracted/db` + re-ingest; no auto-migration.
