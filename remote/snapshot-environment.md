# Snapshot Remote Environment

Last inspected: 2026-06-18 03:49 MYT / 2026-06-17 21:49 remote local time.

## Access

- SSH host alias: `snapshot`
- Remote user: `sol`
- Hostname: `snapshot`
- Prototype path: `/home/sol/prototype`
- Default remote shell appears to be `fish`; use `bash -lc` in scripted SSH commands when relying on POSIX shell behavior.
- SSH config attempts a local forward on `127.0.0.1:12345`; if that port is already bound locally, add `-o ClearAllForwardings=yes` to inspection commands.

Example:

```sh
ssh -o ClearAllForwardings=yes snapshot 'bash -lc "cd /home/sol/prototype && git status --short --branch"'
```

## Project

- Repo: `https://github.com/BlockMachineHQ/prototype.git`
- Branch: `wip-rocksdb`
- HEAD: `400c6c0 Add incremental snapshot bootstrap support`
- Git state when inspected: clean, tracking `origin/wip-rocksdb`
- Rust workspace with one runnable binary: `bm`
- README run command: `cargo run -p bm`
- Existing built binary used for tmux run: `/home/sol/prototype/target/release/bm`

Key layout:

```text
/home/sol/prototype
  bin/bm
  lib/gossip
  lib/shred
  lib/snapshot
  lib/store
  lib/wire
  target/release/bm
```

## Host Resources

- OS/kernel: Debian, Linux `6.12.90+deb13.1-amd64`
- CPU: 12 vCPU, AMD EPYC 9645, AVX512 available
- Memory: 31 GiB total, about 27 GiB available at inspection
- Swap: none
- Disk: root filesystem 1007G total, 284G used, 683G available

Installed tooling observed:

```text
tmux 3.5a
Python 3.13.5
cargo 1.95.0
go1.24.4
```

Node/npm/pnpm/yarn were not installed or not on PATH.

## BlockMachine Data

Default runtime data exists:

```text
/home/sol/.config/solana/id.json
/home/sol/.blockmachine/ledger
/home/sol/.blockmachine/ledger/extracted/db
/home/sol/.blockmachine/snapshots
```

Sizes at inspection:

```text
156G  /home/sol/.blockmachine/ledger
112G  /home/sol/.blockmachine/snapshots
```

The README says `bm` reuses `/home/sol/.blockmachine/ledger/extracted/db/` if it contains a populated RocksDB store; otherwise it uses local snapshot archives or downloads a fresh snapshot.

## Current tmux Run

Started a detached tmux session:

```sh
ssh -o ClearAllForwardings=yes snapshot 'bash -lc "cd /home/sol/prototype && tmux new-session -d -s blockmachine-prototype -c /home/sol/prototype '\''RUST_LOG=info ./target/release/bm 2>&1 | tee -a /home/sol/blockmachine-prototype.log'\''"'
```

Session:

```text
blockmachine-prototype
```

Log:

```text
/home/sol/blockmachine-prototype.log
```

Process status shortly after start:

```text
./target/release/bm running under tmux
PID observed: 15858
RSS observed: about 2.8-2.9 GiB
CPU observed: about 90-100%
UDP socket observed: 0.0.0.0:37220
```

The log showed successful gossip startup and mainnet peer discovery, including `RPC Enabled Nodes` and `cluster_info_stats` datapoints. No startup failure was observed during the initial check.

## Useful Agent Commands

Attach interactively:

```sh
ssh -t snapshot 'tmux attach -t blockmachine-prototype'
```

Capture current pane without attaching:

```sh
ssh -o ClearAllForwardings=yes snapshot 'tmux capture-pane -t blockmachine-prototype -p -S -200'
```

Tail the persistent log:

```sh
ssh -o ClearAllForwardings=yes snapshot 'tail -200 /home/sol/blockmachine-prototype.log'
```

Check whether `bm` is still running:

```sh
ssh -o ClearAllForwardings=yes snapshot 'bash -lc "pgrep -a bm; tmux list-sessions"'
```

Stop the running prototype gracefully via tmux:

```sh
ssh -o ClearAllForwardings=yes snapshot 'tmux send-keys -t blockmachine-prototype C-c'
```

Restart from the existing release binary:

```sh
ssh -o ClearAllForwardings=yes snapshot 'bash -lc "cd /home/sol/prototype && tmux new-session -d -s blockmachine-prototype -c /home/sol/prototype '\''RUST_LOG=info ./target/release/bm 2>&1 | tee -a /home/sol/blockmachine-prototype.log'\''"'
```

Build or test manually:

```sh
ssh -o ClearAllForwardings=yes snapshot 'bash -lc "cd /home/sol/prototype && cargo build -p bm"'
ssh -o ClearAllForwardings=yes snapshot 'bash -lc "cd /home/sol/prototype && cargo test --workspace"'
```
