# Running bm

`bm` is a **pre-Alpenglow research prototype**, not a validator or a supported
current-mainnet client. Historical mainnet runs describe their pinned revisions
and slot ranges; they do not establish compatibility with today's network.
See [STATUS.md](../STATUS.md) for open correctness and acceptance gaps.

Build first using [Local development](development/local.md). Starting the binary
is a separate operation: it can contact gossip peers, download and extract large
snapshots, receive shreds, send repair requests, and write persistent state.
There is no self-contained local-validator or offline-replay launcher here.

## CLI and configuration

[`bin/bm/src/cli.rs`](../bin/bm/src/cli.rs) owns flags, environment variables and
defaults. `main.rs` loads `.env` through dotenvy before parsing; explicit CLI
arguments override environment values, which override defaults. There is no
separate application configuration-file flag. `RUST_LOG` controls tracing.

**Help/version can perform DNS lookups.** The Clap command definition evaluates
`default_values_t` by calling `parse_addr` for three mainnet entrypoints;
`parse_addr` calls `ToSocketAddrs`. This happens during command construction,
even before a supplied entrypoint can replace the defaults. Consequently
`bm --help` and `bm --version` can resolve those names or panic if resolution
fails. They exit before metrics binding, store opening and gossip/snapshot
startup, but are not reliable network-free inspection commands. This conclusion
comes from source inspection, not from executing those commands for this guide.

### Identity and paths

Supply `--identity /absolute/path/id.json` (environment: `IDENTITY`), a Solana
keypair JSON file. The default is `~/.config/solana/id.json`; bm reads an existing
file and does not generate it. If you already have the Solana keygen utility,
`solana-keygen new --outfile /absolute/path/id.json` creates one. That utility is
not needed to compile or test bm. This identity signs network messages; bm does
not require a vote account to run.

Default persistent paths are `~/.blockmachine/ledger` and
`~/.blockmachine/snapshots`, overridden with `--ledger-dir` and
`--snapshot-archives-dir`. The account database is under `ledger/extracted/db`;
transient shreds default to `ledger/shreds`. Choose separate explicit directories
for separate experiments.

### Ingress and listeners

- `--ingress turbine` is the CLI default: bm binds and advertises TVU sockets.
- `--ingress jito` receives forwarded shreds at `--jito-bind` and does not
  advertise TVU. A separately configured shredstream proxy/feed must send to
  that address. bm does not start or authenticate a Jito proxy for you.
- Gossip remains necessary for discovery, votes and repair peers. Entrypoints
  default to mainnet-beta; `--entrypoints` accepts comma-separated addresses.
- Metrics defaults to **`0.0.0.0:9100`**. Select
  `--metrics-bind 127.0.0.1:9100` for local access.
- RPC and streaming are off unless enabled by their flags or environment.
  Use `--rpc-bind 127.0.0.1:8100` and
  `--stream-bind 127.0.0.1:8101` for local clients. Bare versions of those flags
  also select these loopback defaults.
- Gossip defaults to `0.0.0.0:0`; `--gossip-host` changes its bind. Repair is on
  by default and binds **`0.0.0.0:<repair-port>`**, with an OS-assigned port when
  zero. There is no repair bind-address option; `--no-repair` disables it.

For an already provisioned, compatible network experiment with a local Jito
forwarder, set `BM_RESEARCH_ENTRYPOINTS` to its comma-separated gossip entrypoints.
The direct invocation shape is:

```sh
./target/release/bm \
  --entrypoints "${BM_RESEARCH_ENTRYPOINTS:?Set compatible research-network entrypoints}" \
  --identity "$HOME/.config/solana/id.json" \
  --ledger-dir "$HOME/.blockmachine/experiment/ledger" \
  --snapshot-archives-dir "$HOME/.blockmachine/experiment/snapshots" \
  --ingress jito \
  --jito-bind 127.0.0.1:8001 \
  --gossip-host 0.0.0.0:8002 \
  --repair-port 9001 \
  --metrics-bind 127.0.0.1:9100 \
  --rpc-bind 127.0.0.1:8100 \
  --stream-bind 127.0.0.1:8101
```

This is a networked configuration example, not a current-mainnet quickstart.
Loopback Jito/API bindings do not confine gossip, repair or snapshot traffic.
The Makefile's `run` target is an operator-specific profile: it selects Jito
external ingress and wildcard gossip, Jito, metrics, RPC and stream bindings.
It is not the generic fresh-clone launch command.

## Bootstrap and reuse

A compatible clean checkpoint is reused. Otherwise supported local snapshot
archives may be extracted, or bootstrap discovers and streams a network
snapshot. A pinned `--snapshot-peer pubkey@host:port` is tried first;
`--snapshot-peer-only` prevents fallback to other snapshot peers, not all gossip
activity. Snapshot inputs and extracted state can be large; historical resource
measurements are in [reports](reports/), not minimum hardware guarantees.

Reuse is **clean-only**. A dirty, interrupted, mismatched or incompatible store
fails closed rather than automatically being replaced. `--fresh-snapshot`
explicitly selects a fresh network bootstrap and can replace existing extracted
state; it is not a repair command for a dirty checkpoint. Schema-v8 crash-recovery
reports do not describe current schema-v10 behavior.

## Controlled shutdown

Run the built binary directly so Cargo does not mediate signals. In the
foreground, press **Ctrl+C twice within two seconds**. The first press leaves
bm running; an expired confirmation window starts over. For a known bm PID,
one `kill -TERM <pid>` requests graceful shutdown immediately; SIGHUP does the
same. Further handled signals do not escalate. Wait for cancellation, drain,
checkpoint publication and process exit.

A signal requests shutdown; it does not guarantee a clean checkpoint after a
fatal failure. Check successful exit and, under `ledger/extracted/db`, nonempty
`state.bin` and `meta/resume_checkpoint`, with neither `delta/dirty` nor
`state.bin.tmp` remaining. Forced termination is not a clean-reuse path.

The Makefile's `stop` target is specifically for its logged operator run on
Linux: it matches `/proc/<pid>/exe` to this checkout's unchanged release binary,
requires a run log, sends one SIGTERM, waits without escalation, and checks the
exit marker and checkpoint. It is not a portable stop command for the direct
invocation above. Stop before replacing/rebuilding a running executable.
