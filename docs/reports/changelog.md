# bm — changelog

Chronological trail of landed work and validation events, newest first. Deep
evidence lives in the per-event reports under `docs/reports/`; this file is the
at-a-glance index. Going forward each new entry is **date + one line + link**
(added in the same commit as the change it records — see the update discipline
in `CLAUDE.md`). The narrative entries below were moved **verbatim** from
`PROGRESS.md` ("Recent" + "Landed") on 2026-07-13 when PROGRESS.md became the
compact live-status page.

## 2026-08-16

- **Passed A1's network-only snapshot transfer acceptance from both clean consumers** — with bm inactive, serialized 25-second reads of the same immutable 109.8-GB full averaged 156,212,317 B/s from P1 and 192,368,996 B/s from D1, projecting 703 and 571 seconds against bm's 1,800-second ceiling; the then-current 724-MB incremental completed in 5.20 and 3.60 seconds. A1 remained healthy on original PID `3481` with zero restarts; this did not run bm's internal conservative window sampler or measure extraction/index/open, and sustained production, restart reuse, and the memory/disk envelope remain open -> [evidence](2026-08-16-a1-p1-d1-transfer-acceptance.md), [current status](../../PROGRESS.md)

- **Completed A1 metrics synchronization and initial local provider-health proof** — exact corrective `58ecb65` built on P1 and activated as A1 closure `mn8sqy8…`; recursive archive discovery now resolves the nested 109.8-GB full, all 11 new metric families reached Grafana, advertised/local slots agree, retention is one full plus two incrementals with aligned base `439649407`, and provider readiness became 1. Both observability activations preserved Agave PID `3481`, its 12:34:20 UTC active timestamp, and zero restarts; sustained production, restart reuse, and P1/D1 transfer acceptance remain open -> [dashboard](https://keenrocket2582.grafana.net/d/bm-a1-snapshot-provider), [current status](../../PROGRESS.md)

- **Corrected A1 full-archive discovery after the first metrics activation exposed Agave's nested bootstrap layout** — exact `593cac4` built on P1 and switched on A1 without changing Agave PID, active timestamp, or zero restart count; all new series appeared, but retention counted the full under `snapshots/remote/` while the latest-file scan remained root-only. Archive discovery is now recursive and the non-final-work description explicitly includes bank snapshot files; corrected closure activation remains pending -> [current status](../../PROGRESS.md)

- **Extended A1 snapshot-provider observability without touching Rust** — the unactivated Nix textfile collector now separates RPC reachability from catch-up health, exports `numSlotsBehind` and RPC-advertised full/incremental slots, parses retained counts and incremental base alignment, and accounts temporary/directory bytes; the published fail-closed dashboard matches its 24-panel repository artifact and cross-checks those outcomes against local archives, runway, and host pressure. JSON/layout and live-compatible PromQL validation plus all-system flake/host-policy evaluation pass, while Linux closure build, collector activation, and transfer/restart acceptance remain unclaimed -> [dashboard artifact](../../ops/grafana/a1-snapshot-provider-dashboard.json), [current status](../../PROGRESS.md)

- **Reached A1 operational-RPC but not caught-up-provider state** — after the 109.8-GB full and 311-MB incremental bootstrap downloads and account loading, RPC 8897 became reachable from both P1 and D1 at local slot `439669547`; `getHighestSnapshotSlot` advertised full `439649407` and incremental `439667607`, while `getHealth` remained 6,583 slots behind and the latest minute closed 15 slots. This opens catch-up observation but closes no snapshot-production, transfer, restart, or provider-acceptance gate -> [current status](../../PROGRESS.md)

- **Prepared source-restricted P1 and D1 access for manual A1 provider acceptance** — the next A1 closure admits only the two clean consumer hosts to private RPC/snapshot HTTP 8897; acceptance uses serialized bounded transfers to `/dev/null`, installs no watchers, starts no bm process, and explicitly excludes extraction/index/open time from the network ETA. Activation and transfer evidence remain pending -> [current status](../../PROGRESS.md), [runbook](../development/nixos-hosts.md)

- **Started A1's source-pinned non-voting Agave and entered snapshot bootstrap** — after `ebe5c68` corrected the Nix-daemon file-limit precondition, the exact closure activated with both preflights passing, zero restarts, TVU exactly on F1-only UDP 8002, roughly 2,984 gossip nodes, all four known validators advertising snapshot slot 439642207, and an active retry at 4.2 GiB after the first source failed Agave's 10-MiB/s floor. RPC/catch-up, produced snapshots, restart reuse, resource peaks, and P1 transfer acceptance remain open -> [evidence](2026-08-16-bm-eu-a1-initial-start.md), [current status](../../PROGRESS.md)

- **Corrected A1's Nix-daemon file-limit precondition before the first Agave start** — the first start-authorized activation stopped before closure copy because declared `fs.nr_open=1,000,000` was below Nix 2.34's `LimitNOFILE=1,048,576`, causing systemd `status=205/LIMITS`; the declaration now meets that floor and host policy locks it while A1 remains on the closed generation and Agave remains never-started -> [current status](../../PROGRESS.md), [runbook](../development/nixos-hosts.md)

- **Authorized A1's first Agave start declaratively, pending exact-closure activation and runtime checks** — the infrastructure-accepted host changes only `allowStart` from false to true; this places Agave in the boot target and removes manual-start refusal once deployed, while gossip/TVU catch-up, socket placement, snapshot production/retention, resource behavior, restart reuse, and P1 transfer acceptance remain unclaimed -> [current status](../../PROGRESS.md), [runbook](../development/nixos-hosts.md)

- **Commissioned A1's start-gated Agave 4.2.1 infrastructure without starting Agave** — exact `b0ea1b0` first activated safe P1/F1 closures, then installed A1's verified UEFI single-disk ext4 plus 32-GiB swap layout with its preserved host key and independent exact-pubkey-checked SOPS identity; two boots passed exact closure, dual-stack network, firewall, zero-failed-unit, node/textfile-metrics, and F1-scrape checks while P1 stayed stopped and F1 Jito/Alloy stayed healthy. Gossip/TVU catch-up, snapshot production/reuse, memory/disk behavior, and P1 transfer acceptance remain blocked on a separate committed start authorization -> [evidence](2026-08-16-bm-eu-a1-commissioning.md), [current status](../../PROGRESS.md), [runbook](../development/nixos-hosts.md)

## 2026-08-15

- **Retired the failed standalone F1 snapshot-cache experiment on the new `wip-next` design line while preserving bm's live-proven fast-source acquisition** — `bm-snap`, A/B publication and HTTP serving, daemon metrics/dashboard, cache mounts/ports/scrape, and P1/D1 default cache coupling are removed; F1 returns to Jito fanout plus centralized Alloy, while bm retains expanding CRDS discovery, finalist rotation, the 30-minute qualification/seek ceiling, 35-minute watchdog, generic `--snapshot-peer`, and bounded post-full incremental retry -> [current status](../../PROGRESS.md), [runbook](../development/nixos-hosts.md)

## 2026-08-14

- **Live-proved multi-FEC data-only repair readiness and initial exact replay on D1** — after the prior operator stop failed to publish `state.bin`, schema-v10 correctly forced exact pushed `00a3437` to start fresh; D1 rejected F1's 10,639-second projection, qualified 425/476-second gossip full sources, retained full `439148565` through transient incremental 429/404s, and rooted at incremental `439188006`. It advanced to `439188034` with 28 replayed slots and 28 exact matches among reconciled slots, one pending hash, and zero mismatches, structural rejects, decode parse errors, or repair handoff drops. This closes only the readiness/initial-replay proof, not F5 or any promotion gate -> [report](2026-08-14-d1-multifec-readiness-acceptance.md), [current status](../../PROGRESS.md)
- **Corrected the data-only readiness path for normal multi-FEC repaired slots after D1's third cold attempt exhausted data-index debt without producing readiness** — exact `38cfbb1` retained full `439148565` through transient incremental errors, qualified incremental `439167836`, and reached phase 9; repair inserted 110,941 shreds with zero handoff drops, but all 1,024 slots remained incomplete because the prior one-FEC regression never exercised Agave's coding-geometry-dependent adjacent-chain helper. The window now rejects misaligned fixed-FEC assignment, non-fixed coding geometry, and misaligned LAST before capacity mutation; when `num_data` is unavailable readiness requires fixed 32-shred adjacency plus the authenticated MR/CMR link. Multi-FEC data-only and structural-rejection regressions plus focused gates pass; host replay proof remains open -> [corrected evidence](2026-08-13-wip-frontier-ab-launch.md), [current status](../../PROGRESS.md)
- **Added bounded post-full incremental qualification retry after two D1 cold attempts hit transient 429s** — exact `e46a7a4` rejected slow F1, qualified 216-271K-KB/s gossip peers, streamed/extracted full `439148565` in 651/676 seconds, and started early Jito spool both times, but each one-shot fresh incremental probe hit HTTP 429 then found the discovered exact identity already removed with 404s; bm now keeps the full extract and spool while retrying fresh-then-exact qualification within the existing 30-minute seek bound, with thresholds unchanged and 65 tests plus clippy/format passing -> [current status](../../PROGRESS.md)
- **Fixed the singular snapshot-peer CLI mismatch found by the first D1 consumer launch** — exact `284ef74` synchronized and built on D1 in 15.6 seconds, but bm exited before network startup because Clap inferred `--snapshot-peers` while the runbook, P1 unit, host-policy test, and intended repeatable interface use `--snapshot-peer`; the public long flag is now explicit and command-schema tested, with no replay/store mutation and F1 unaffected -> [current status](../../PROGRESS.md)
- **Fixed live F1 finalist starvation and added successful qualification/transfer provenance logs** — with 257 peers and 87 compatible matches, the daemon correctly rejected 3.1-to-12.5-hour sources but repeatedly selected the same two because all short-probed peers entered cooldown before finalist selection and the one-minute retry expired before the next four-minute round; only actually sustained-probed finalists now enter a 30-minute F1 cooldown, allowing failed rounds to advance through alternatives, while success logs add source/rate/projection/duration/bytes/BLAKE3. The 30/35-minute ceilings are unchanged and local tests/clippy/format pass; live fast-peer proof remains open -> [current status](../../PROGRESS.md)
- **Completed F1's first durable A→B snapshot rotation and fixed cancellation during restart digest verification** — exact `10d8786` published full `439048421` with incremental `439112934` on A, then incremental `439115134` on B with checksummed metadata and a durable B-active/A-retired pointer; Jito/Alloy stayed uninterrupted and transfers had zero failures. Restart correctly withheld readiness while rehashing 112 GiB, but its copy loop ignored SIGINT until systemd killed it at 90 seconds, so full BLAKE3 recovery now checks cancellation between 1-MiB reads; local tests/clippy/format pass and corrected restart acceptance remains open -> [current status](../../PROGRESS.md)
- **Fixed the ext4 `lost+found` and qualification-shutdown blockers found by live F1 bm-snap activation** — exact `ab4b12f` activated with Jito/Alloy uninterrupted and correct identity/endpoints/firewall, but qualified acquisition tried to remove root-owned `lost+found`; cleanup now preserves that filesystem entry. A follow-up stop proved SIGINT alone insufficient because synchronous alias and speed probes ignored cancellation, so the daemon now threads its exit flag through all qualification stages. The 52 snapshot/bm-snap tests, focused clippy, rustfmt, and diff hygiene pass; corrected activation remains open -> [current status](../../PROGRESS.md)
- **Added a standalone bm-snap Grafana operator dashboard without changing the parallel F1/D1 deployment** — the current nine-metric surface now drives scrape/readiness/source-policy hero states plus snapshot slots, inventory, acquisition timeline, publication/failure events, and sampled inactive-mount runway; descriptions qualify inferred/stale values and explicitly leave transfer throughput/ETA, HTTP load, leases, and publication age uninstrumented, with JSON/layout/metric/diff checks passing and no live-acceptance claim. The deleted artifact remains recoverable from historical commit `3094584` -> [current status](../../PROGRESS.md)
- **Corrected the F1 snapshot-cache closure's stale cargo vendor hash before activation** — exact `5296236` passed flake evaluation but its remote F1 build failed closed on the fixed-output mismatch before switching generations; the builder-reported hash is now pinned, evaluation and diff hygiene pass, and F1 stayed on its prior closure with Jito and Alloy active at zero restarts while bm-snap remained absent -> [current status](../../PROGRESS.md)
- **Selected D1 as the first bm consumer for F1 snapshot-cache deployment** — F1 still activates and passes acquisition/rotation/recovery first, then manual Debian D1 performs the attended fresh cache bootstrap, Jito-spool handoff, and repair catch-up; P1 remains unchanged until that sequence passes -> [current status](../../PROGRESS.md), [runbook](../development/nixos-hosts.md)
- **Closed the final snapshot transport and recovery review findings** — bm-snap now bounds post-full incremental seeking with fresh-then-exact identity fallback, tolerates and durably drops only invalid retired generations, bm retries every qualified source for one incremental identity with a clean full-extract restart after body consumption, and the 30-minute qualification policy now has a 35-minute active-transfer ceiling -> [current status](../../PROGRESS.md)
- **Implemented and locally gated F1's fast-only `bm-snap` cache plus independent native-peer bm bootstrap** — shared snapshot code now continuously refreshes expanding inventories, shortlists in parallel, serially sustained-qualifies finalists, and refuses projected transfers over 30 minutes; the daemon durably rotates checksummed/BLAKE3 A/B generations while serving active and lease-safe retired immutable files, and bm adds F1 as one ordinary source without losing gossip independence. Nix evaluation and 76 focused tests pass; no live F1 acquisition, rotation, or client bootstrap is claimed -> [current status](../../PROGRESS.md), [runbook](../development/nixos-hosts.md)

## 2026-08-13

- **Recorded the completed removal of D1 Alloy** — live inspection confirms no Alloy unit, binary, config, process, credential, or listener on manual Debian D1; obsolete repository Alloy intended state is removed, F1 remains the sole application scraper, D1 retains only F1-source nftables policy, and its bm target stays down while attended bm is stopped -> [runbook](../development/nixos-hosts.md), [current status](../../PROGRESS.md)
- **Commissioned F1 and cut the fleet to sole-F1 Jito plus centralized application scraping** — exact `e1f1b69` installed the inventoried UEFI two-disk/no-swap NixOS host with preserved SSH/SOPS identity; first-boot JSON target syntax was corrected before cutover at `a732462`. D1-first capture and rising P1 counters prove F1 fanout with zero failed forwards, P1 is bm-only, D1 remains manual Debian/node-only Alloy, mount-loss isolation passes, and two F1 reboots retain exact closure, mounts, secrets, firewall, and zero-restart services. D1 bm is stopped, so its central target remains intentionally down -> [report](2026-08-13-bm-eu-f1-commissioning.md), [runbook](../development/nixos-hosts.md), [current status](../../PROGRESS.md)
- **Restored Agave-parity data-only slot readiness for legacy repair** — D1 decode fairness processed repair quickly with zero handoff loss but could not complete a slot because bm required coding geometry while legacy `WindowIndex` repair serves data shreds. Like Agave `SlotMeta::is_full`, bm now accepts a contiguous signed data prefix through LAST when retained FEC identities form a valid MR/CMR chain; exact coding geometry remains mandatory for Reed-Solomon recovery. The deterministic data-only deshred/take test and focused gates pass; host proof remains pending -> [evidence](2026-08-13-wip-frontier-ab-launch.md), [current status](../../PROGRESS.md)
- **Added bounded decode fairness after D1 proved request pacing alone insufficient** — exact `f5cc2fd` eliminated repair handoff drops under empty-seed recovery, but the 32K queue stayed near full because live Jito received batch-sized decode service while repair received one payload per selection. Decode now drains a bounded 256-payload repair burst before each mixed selection, retaining one writer and recurring live-ingest service; focused tests/clippy/release pass and host proof remains pending -> [evidence](2026-08-13-wip-frontier-ab-launch.md), [current status](../../PROGRESS.md)
- **Closed the first D1 `wip-frontier` arm as an invalid coupled-configuration failure and locally gated repair response-debt pacing** — D1's fast bootstrap reached phase 9 at `438878020`, but its 512-slot tail yielded `spool_seed_slots=0`; a saturated 16K repair handoff dropped 2,960,556 of 3,409,964 verified responses, completed no confirmed root child, and replayed zero slots before a clean checkpoint. Grafana retained the unchanged frontier/drop total. New request debt is now capped by decode-channel headroom and the complete 278-test local gate passes; the corrected D1 arm will keep P1's slot/count/32K-channel limits and differ only at 1-GiB shred memory. F5 remains open -> [evidence](2026-08-13-wip-frontier-ab-launch.md), [current status](../../PROGRESS.md)
- **Launched the exact `29ea1c4` `wip-frontier` fresh P1/D1 A/B without advancing F5** — after wiping both documented terminal schema-v10 stores, P1 started the 2-GiB/1,024-slot arm at 2026-08-12 20:00:33Z and D1 started a proportionally tighter 1-GiB/512-slot arm at 20:01:06Z; both independently selected snapshot pair `438847900 -> 438876312` and entered streaming extract without an early fatal/error. This records provenance only: cache construction, catch-up, tip hold, repair recovery, stall plateau, clean restart, epoch boundary, and memory acceptance remain unproven -> [launch](2026-08-13-wip-frontier-ab-launch.md), [current status](../../PROGRESS.md)

## 2026-08-12

- **Implemented and locally gated the F0-F4 `wip-frontier` candidate without host claims** — exact Agave fork `f64e58c039` backs the hard-bounded RAM-only cache, exact-geometry MR/CMR-coherent assembly, authoritative leased readiness, atomic validated recovery, bootstrap live-tail retention, and generation-safe eviction/repair integration. The final local gate passes 277 locked workspace tests, all-target check, workspace clippy `-D warnings`, rustfmt, both release allocator builds, dependency-tree inspection, dashboard JSON parse, and diff hygiene. Bounded orphan ancestry remains deferred at the legacy shred-payload-only response seam; the experimental 2-GiB/1,024-slot defaults, F5 host acceptance, P0-2, P0-10, memory/soak, and promotion gates remain open -> [plan](../design/bounded-frontier-shred-cache.md), [current status](../../PROGRESS.md)
- **Selected and documented the `wip-frontier` successor plan without implementation claims** — the resident 8,192-slot ring and unbounded disk lead are replaced in design by a hard-bounded RAM-only frontier cache, Firedancer-inspired farthest-FEC/branch eviction plus explicit repair invalidation, authoritative generation-checked readiness, and one coherent Merkle/FEC candidate that fails closed on observed ambiguity; a compact Bank-free Agave-fork toolkit owns protocol parsing/identity/recovery while bm retains memory, eviction, repair, and replay policy. P0-2, P0-10, the 32-GiB envelope, and all host/promotion gates remain open → [plan](../design/bounded-frontier-shred-cache.md), [current status](../../PROGRESS.md)
- **Closed both exact `54aea8b` schema-v10 cold runs as terminal failures** — P1 was global-OOM-killed at a 30.2-GiB cgroup peak after a 12,040-second confirmation-gate stall filled all 8,192 protected Zone-H slots with 13.11 GB of resident shreds while 43.12 GB spilled to disk (`flush_backlog=0`), proving the 32-GiB envelope still fails without periodic checkpoints; D1 later emitted `bm_fatal{reason="window"}` on an undecodable completed slot after Jito returned `FailedPrecondition: "Solana network is degraded."` and repair delivered a large verified backfill. Both terminal hash identities close exactly with zero reconciled mismatches, both dirty stores require fresh snapshots, and P0-10 variant mixing remains plausible but unproven without retained payload/Merkle/FEC identity → [terminal report](2026-08-12-p1-d1-schema-v10-terminal.md), [current status](../../PROGRESS.md)

## 2026-08-10

- **Advanced both exact schema-v10 cold runs to live tip-hold evidence and completed D1 viewer-side metrics acceptance** — at the coordinated `11:36:51Z` Grafana sample D1/P1 were phase 9 at lag 1/0 and 2.375/2.386 slots/s with exact accounting `85656 = 85651 matched + 4 unreconciled + 1 pending` / `117758 = 117753 + 4 + 1`, reconciled mismatches and fatal state zero, and all pipeline heartbeats live. D1's slow-peer bootstrap left 1,953 sigverify-forward drops plus two prefetch faults, both flat for six hours; P1 remained loss-free. Six-hour anonymous pages still rose 1.89/1.63 GB, so the memory gate remains open; viewer-side D1 bm/node `up` checks now close host-operations Backlog #37 → [report](2026-08-10-p1-d1-schema-v10-live-check.md), [current status](../../PROGRESS.md)
- **Retired `bm-eu-s1` from active infrastructure and made P1 plus manual Debian D1 the sole current topology** — the obsolete flake output, host declaration, mutable runtime, staging role, policy checks, rsync script, and SOPS recipient are removed; P1 remains the only declarative host, P1-to-D1 Jito forwarding remains protected, D1 keeps its independent identity, and historical S1 evidence remains unchanged in reports and this changelog → [runbook](../development/nixos-hosts.md), [current status](../../PROGRESS.md)
- **Configured Alloy 1.17.1 on `bm-eu-d1` for five-second self, Unix-node, and bm metrics** — loopback-only endpoints and the existing root-only credential remain unchanged; `development`-labeled node/bm targets passed format, validation, no-restart reload, exact-interval, target-health, and remote-write checks, reaching 47,973 sent samples with failed/retried/enqueue errors zero and a stable five-second batching lag. Viewer-side PromQL remains unrun because this OpenCode process has no Grafana read credentials → [report](2026-08-10-bm-eu-d1-alloy.md), [current status](../../PROGRESS.md)
- **Commissioned minimal Debian development host `bm-eu-d1`, activated exact `63fbd53` P1 multi-destination Jito forwarding, and launched D1 cold** — D1 passes key-only SSH, no-swap, source-restricted firewall, measured socket, pinned Rust/Agave CLI, independent-identity, reboot, and 4m57s release-build acceptance; P1 retained its bm PID through the attended proxy restart, Jito resumed with zero failed forwards, D1 captured source-correct packets with zero kernel drops, and its tmux bm reached streaming snapshot plus live Jito spool with initial stage drops/prefetch faults zero. Bootstrap, replay, fidelity, resource, resume, soak, and promotion gates remain open → [report](2026-08-10-bm-eu-d1-debian-commissioning.md), [current status](../../PROGRESS.md)
- **Removed 571.9 GiB of local Nix-store source bloat and corrected the evaluation runbook** — `path:.` had bypassed Git filtering and copied the ignored 18-GiB `target/` tree into repeated flake sources; GC deleted 15,628 dead paths, reducing the store from 577 GiB to 495 MiB, and local checks now use the Git-aware `.` reference while the explicitly filtered S1 workflow remains unchanged → [runbook](../development/nixos-hosts.md), [current status](../../PROGRESS.md)

## 2026-08-09

- **Launched exact `54aea8b` schema v10 cold on P1 under the operator-selected unguarded persistent exception** - clean flake evaluation and remote closure build produced binary `baaba9c...c37a`; after the authorized empty-root reset, 35 peers selected full `438246140` plus incremental `438275047`, the 147,511-KB/s source began the 118.6-GB pure-pipe stream, and the inline manifest started the epoch-1014/1015 Jito spool. Initial exposed drops/prefetch faults/Jito forward failures were zero with 26.9 GiB memory and 878 GiB disk available; every completion, replay, fidelity, memory, restart, boundary, and promotion gate remains open -> [launch report](2026-08-09-p1-schema-v10-cold-launch.md), [current status](../../PROGRESS.md)
- **Closed the S1 schema-v10 launch as a memory-envelope failure** - the latest exact `485bee5` process aborted after 1h37m when Rust could not allocate an alternative stack, at a 30.3-GiB systemd peak with no swap; the last synchronized sample was `11225 = 11223 matched + 1 pending + 1 unreconciled`, mismatches/drops/prefetch faults zero, but the uncontrolled abort left the store dirty and non-resumable. S1 was powered down before P1 started -> [terminal report](2026-08-09-s1-schema-v10-cold-terminal.md), [launch report](2026-08-09-s1-schema-v10-cold-launch.md), [current status](../../PROGRESS.md)
- **Launched exact schema-v10 source `485bee5` cold on S1 without claiming a soak result** - binary `97a60b42...22c501` started from empty ledger/snapshot/shred roots at 00:01:19Z, selected full `438046034` plus freshest incremental `438090983`, streamed at about 5.6 MB/s after a 6,389-KB/s probe, and started the Jito spool with zero restarts, 29 GiB available memory, and 984 GiB disk available; P1 bm remained inactive, and every bootstrap/replay/fidelity/resume/memory/promotion gate remains open -> [launch report](2026-08-09-s1-schema-v10-cold-launch.md), [current status](../../PROGRESS.md)
- **Completed the bounded P1 schema-v9 cold control and clean-stopped for schema-v10 replacement** — exact `7cf6686` ran 3h36m35s from zero state, completed bootstrap, caught up in 724 seconds, held lag 1 with `24331 = 24329 matched + 2 pending` and zero synchronized mismatches/drops/prefetch faults, then SIGINT-published final `438066838` in seven seconds; its empty flush queue still retained 1,000,099 hot accounts, preserving the control mechanism removed by v10, while the run remains too short for the memory/restart/boundary gates → [terminal report](2026-08-08-p1-cold-soak-terminal.md), [current status](../../PROGRESS.md)
- **Implemented exact `47acb9d`, the unvalidated `wip-fast` schema-v10 clean-shutdown-only storage cut** — periodic/full-state generations, per-slot resume serialization, generation pins, crossbeam epoch reclamation, poison/store-ID protocols, transactional rollback reservations, durable million-account hot retention, and their metrics are removed; controlled exits queue one final checkpoint after all sealed writes, with a lost-state sentinel and closed-store lifecycle preventing silent rollback. Follow-up review moved dirty creation from open to immediately before the first canonical mutation and made typed `FeedExit` the mandatory publication capability, so read-only startup remains reusable while fatal completion disconnects and all other fatal exits cannot publish. Dirty/mismatched/interrupted/missing/incompatible state and `--fresh-snapshot` force a fresh network snapshot. Targeted store/snapshot/replay/bm suites, clippy, both release builds, and Nix evaluation pass; the follow-up pins the changed Cargo vendor hash. Host throughput, shutdown duration, memory, live fidelity, and promotion remain open → [current status](../../PROGRESS.md)

## 2026-08-08

- **Reduced the live branch model to `main` and `wip`** — all feature and experiment branches were retired locally and on `origin`; the latest modularization experiment is retained only as tag `archive/wip-mod`, and the primary checkout now carries `main` while the integration checkout carries `wip` → [current status](../../PROGRESS.md)
- **Wiped P1's complete 531-GiB disposable bm state and launched the required true cold soak** — the resumed process first clean-checkpointed `437920898`, all ledger/snapshot/shred roots were recreated empty, and exact `7cf6686` started at 17:35:04Z; ten peers selected fresh `437945997+438036233`, pure-pipe download/extract plus Jito spool are active with initial 1.084 GB/856 append-vecs/1.257M accounts landed, drops/prefetch-faults/restarts zero, and 29.1-GiB memory plus 975.7-GiB disk runway; bootstrap and every replay acceptance remain pending → [launch report](2026-08-08-p1-cold-soak-launch.md), [current status](../../PROGRESS.md)
- **Rolled the measured Linux-6.12/socket profile to P1 and passed initial host plus replay acceptance** — exact pushed `6125cc6` installed generation 6 `/nix/store/sg0anfzd…`, rebooted with 128-KiB read-ahead and 4-MiB/128-MiB socket policy, auto-started Jito/Alloy/bm with zero restarts or host errors, restored durable `437917919`, and advanced with `22163 = 22160 matched + 1 aged-out + 2 pending`, mismatches/drops/prefetch-faults zero, 20.6 GiB memory and 448 GiB disk available; lag widened 95 slots during the first 13-minute repair window, so catch-up and the 32-GiB gate remain open → [report](2026-08-08-p1-linux-6.12-rollout.md), [current status](../../PROGRESS.md)
- **Terminated the S1 soak after 26m52s on a duplicate fleet-identity failure exposed by P1 auto-start** — exact `b800de5` had reduced lag `61595→59581` with last synchronized `15346 = 15344 matched + 2 pending`, mismatches/drops/prefetch-faults zero and 3.791 slots/s versus 2.364 tip, then Agave rejected concurrent `LGQ9…SjM1`; the guard did not fire, S1 remains stopped with a dirty/non-poisoned durable `437973281`, and the runbook now forbids overlapping bm processes across same-identity hosts → [terminal report](2026-08-08-s1-kernel-performance-soak-terminal.md), [current status](../../PROGRESS.md)
- **Authorized an early P1 Linux-6.12 rollout with automatic unguarded bm start before S1's six-hour terminal result** — P1 retains `allowBmStart=true`, no memory/timer watchdog, no swap, and `Restart=no`; the previous Linux-6.18 generation remains the rollback target, and this explicit rollout override does not complete the S1 soak or close the memory/promotion gates → [current status](../../PROGRESS.md)
- **Launched an authorized guarded six-hour S1 warm-resume soak on exact `b800de5` / Linux 6.12** — byte-identical binary `d9e75009…e9e77` resumed durable `437967649`, reached phase 9 at an initial 4.198 slots/s versus 2.297 tip slots/s with `10075 = 10074 matched + 1 pending`, mismatched/drops/prefetch-faults zero, and 24 GiB host memory available; corrected transient invocation `03a2b0aa…` gracefully SIGINT-stops at 22:44:45Z, below 4-GiB `MemAvailable`, or below 100-GiB disk, with no restart; this is launch evidence only → [launch report](2026-08-08-s1-kernel-performance-soak-launch.md), [current status](../../PROGRESS.md)
- **Isolated the post-NixOS host regression with a bm-free S1 Linux 6.18→6.12→6.18 A-B-A and activated the measured fleet candidate only on S1** — CPU and saturated reads were equivalent after host variance, while fresh-allocation writes improved 2.43x (`779→1,896 MiB/s`); shared policy now pins 6.12 LTS and uses measured 4-MiB/128-MiB UDP socket defaults/maxima that added zero local receive-buffer errors, with no speculative scheduler/backlog/read-ahead tuning; exact final closure `/nix/store/1s8nlza2…` rebooted cleanly with Jito/Alloy active and bm inactive, while P1 was only a transient iperf peer and was not activated → [report](2026-08-08-nixos-kernel-host-performance.md), [runbook](../development/nixos-hosts.md), [current status](../../PROGRESS.md)
- **Commissioned development-only `bm-eu-s1` on NixOS and passed two-boot host/Jito/incremental-build acceptance** — exact install `3d04021` preserved the verified SSH/SOPS identity and final correction `97f2349` boots as `/nix/store/s8175pd7…`; BIOS-GRUB/ext4/no-swap, dual-stack/DNS/sudo/QEMU/security, 21-source firewall, zero failed units/restarts, Jito auth plus `189740` unique shreds/15s with zero forward failures, staging Alloy queue drain, absent production `bm.service`, inactive manual `bm-dev`, and Rust 1.97.1 cold 5m26s plus cached 0.59s builds pass, while the Grafana datasource-side staging `up` query remains unrun because read-only MCP is disabled → [report](2026-08-08-bm-eu-s1-nixos-commissioning.md), [runbook](../development/nixos-hosts.md), [current status](../../PROGRESS.md)
- **Prepared and fully evaluated development-only NixOS for `bm-eu-s1` without touching its disk or P1** — fresh BIOS/disk/memory/MAC/static dual-stack/SSH-key inventory is independently declared over the shared storage/security policy; both SOPS files include S1, staging Alloy and pinned Jito are enabled, Rust 1.97.1 plus persistent Cargo caches back a manual mutable `bm-dev.service` and sentinel-guarded rsync build with no remote Git, no production `bm.service` is declared, and P1's runtime behavior remains unchanged; destructive `nixos-anywhere --copy-host-keys` installation and two-boot acceptance await explicit approval → [runbook](../development/nixos-hosts.md), [current status](../../PROGRESS.md)
- **Started P1 bm from exact authorization `bc4c3af` and passed initial systemd/network/Grafana acceptance** — closure `/nix/store/w5cc3890…` started at `01:09:26Z`, found shred version 50093 and snapshot consensus at full 437845962 + incremental 437896271, entered phase-4 streaming extraction at ~217 MB/s with active Jito spool reception, zero bm/Jito restarts, no failed units, and Grafana node plus bm `up=1`; this is an explicitly unguarded no-swap run and does not close the 32-GiB gate → [report](2026-08-08-p1-bm-start.md), [dashboard](https://keenrocket2582.grafana.net/d/bm-substrate?from=now-1h&to=now&var-instance=bm-eu-p1), [current status](../../PROGRESS.md)
- **Explicitly authorized an unguarded persistent bm run on P1 before the 32-GiB gate passes** — the operator selected no memory/timer watchdog and accepted the repeated no-swap OOM risk; `allowBmStart=true` enables the boot target while `Restart=no`, SIGINT shutdown, and the ten-minute checkpoint allowance remain, and this exception does not close Backlog #36 → [current status](../../PROGRESS.md), [runbook](../development/nixos-hosts.md)
- **Commissioned P1's gated runtime on exact `797ff39` and passed reboot acceptance** — fleet identity `LGQ9…SjM1` renders byte-identically, 21 source-specific iptables rules survive boot with rising counters, and pinned Jito authenticates then receives ~490k-520k packets/15s and forwards ~183k-189k unique shreds with zero failures/restarts; Alloy is active, no units failed, while bm remains package-present but inactive with manual starts refused under the open 32-GiB gate → [report](2026-08-08-bm-eu-p1-runtime-commissioning.md), [current status](../../PROGRESS.md)
- **Corrected P1 to fleet identity `LGQ9…SjM1` and isolated an iptables-vs-nftables ingress rule error** — SOPS rendered byte-identical bytes, Jito auth plus heartbeats passed, and tcpdump saw documented Frankfurt sources, but P1's iptables backend ignored the nftables-only source rule and dropped UDP 8000; temporary source-specific accepts immediately yielded ~22k-40k packets/s with zero forward failures, and the equivalent declarative iptables correction is prepared pending exact activation/reboot acceptance → [current status](../../PROGRESS.md), [runbook](../development/nixos-hosts.md)
- **Activated gated P1 runtime `ddbf867`, then stopped Jito on a fail-closed identity-selection finding** — both pinned packages and the complete NixOS closure built, SOPS rendered the selected key byte-identically, bm remained inactive with manual starts refused, and the firewall/listener activated; Jito reached the block engine but `4zSV…8oqh` was unauthorized and received zero shreds, so the proxy was stopped and the secret corrected to the fleet-wide `LGQ9…SjM1` identity pending exact redeployment/auth acceptance → [current status](../../PROGRESS.md), [runbook](../development/nixos-hosts.md)
- **Prepared but did not activate P1's reproducible bm/Jito runtime generation** — the flake now pins Rust 1.97.1 bm plus the hardened Jito proxy `7b897c2`/Rust 1.84.1, both package builds pass on P1, the approved shared Solana identity is SOPS-encrypted for runtime-only delivery, Jito's public UDP source is restricted, and bm is package-present but systemd start-refused with no auto-restart while the 32-GiB gate remains open; deployment, Jito authentication, reboot acceptance, and Grafana read-side verification remain pending → [runbook](../development/nixos-hosts.md), [current status](../../PROGRESS.md)
- **Commissioned `bm-eu-p1` from exact NixOS configuration `aba3b53` and passed two-boot host acceptance** — the fresh Debian image was replaced by pinned NixOS 26.05 on the declared BIOS/ext4/no-swap layout; key-only `bm` access, root/password refusal, static dual-stack networking and DNS, sudo, firewall, QEMU guest support, sops-nix secret recovery, and all required services passed with no failed units; Alloy restarted cleanly and drained `33715` samples with zero failed/pending, while the read-side Grafana `up` check remains unrun for lack of Viewer credentials, S1 remains pending fresh inventory, and the open 32-GiB gate still forbids bm on P1 → [report](2026-08-08-bm-eu-p1-nixos-commissioning.md), [current status](../../PROGRESS.md)
- **Prepared reproducible NixOS commissioning for the Netcup production/staging fleet without touching P1's disk** — the pinned NixOS 26.05 flake now separates shared policy, storage profiles, roles, and explicit host facts; `bm-eu-p1` has a reviewed BIOS/ext4/no-swap and static dual-stack declaration, key-only access, sops-nix Grafana credentials, declarative Alloy node telemetry with collision-free labels, and dashboard job scoping; x86_64 evaluation, Alloy parsing, JSON/diff checks, preserved-host-key matching, bootstrap SSH, and kexec prerequisites pass, while destructive install plus two-reboot/Grafana acceptance remain Backlog #37 and bm remains forbidden by the open 32-GiB gate → [runbook](../development/nixos-hosts.md), [current status](../../PROGRESS.md)

## 2026-08-07

- **Promoted schema v9 into `wip` under an explicit integration override, without accepting the memory envelope** — exact `62f0422` published 442 streamed generations and clean-stopped under the authorized 4-GiB guard with `226172 = 226154 matched + 17 unreconciled + 1 pending`, `mismatched=0`, proving the multi-copy/tombstone fixes; natural lag nevertheless reached 5.7k when 22-26s synchronous generations and heavier slots filled the flush queue, driving Zone-H shreds to 8.64 GB and the run to 25.20 GiB anonymous RSS + 0.85 GiB page tables. Backlog #34/#36 and every 48-hour/restart/boundary gate remain open → [terminal report](2026-08-06-store-v9-cold-memory-guard.md), [current status](../../PROGRESS.md)

## 2026-08-05

- **Launched exact schema-v9 fresh host validation after a second v8 control OOM** — current-`wip` `a6d0682` repeated rc=137 with a full 64-request flush queue, 4,359-slot lag, 26.19 GiB anonymous RSS + 0.78 GiB page tables, and exact terminal hash accounting (`172264 = 172240 + 23 + 1`, `mismatched=0`); its evidence was hash-preserved and 534-GiB root retired under operator authorization, then `fix/store-v9-critical @ 62f0422` / `6ad104ae…11871f3` started from an empty root with independent memory/state telemetry and an authorized 4-GiB/100-GiB safety stop. Snapshot `437345464+437385000` streaming extract is launch evidence only; all Backlog #34/#36 acceptance remains open → [active status](../../PROGRESS.md)
- **Implemented the unsoaked schema-v9 critical store candidate on `fix/store-v9-critical`** — account modification slots now survive base/delta/read-cache loads into SVM, delta-only deletes remove their index keys while base deletes retain tombstones, and generation persistence streams a checksummed fixed-header payload directly from held index shards without flattened-index or payload/envelope-sized copies; v8 stores deliberately rebuild, targeted store/replay/snapshot tests and clippy pass, while Backlog #34/#36 host acceptance remains open → [current status](../../PROGRESS.md)

## 2026-08-04

- **Launched an operator-stopped fresh current-`wip` cold characterization run** — exact code milestone `a6d0682` / binary `b6f8df6a…17dfb7` selected the 21-peer `436944451+437044838` snapshot pair, installed epoch-1011/1012 manifest state, and began a 118.1-GB pure-pipe stream with Jito spool active; no replay, fidelity, memory-stability, or boundary result is claimed yet, and passive telemetry is archived separately with no timer or automatic restart → [active status](../../PROGRESS.md), Backlog #34/#36

## 2026-08-03

- **Removed the standalone code-design rulebook** — active documentation now keeps project-specific mechanisms and constraints in `CLAUDE.md` and current migration work in `PROGRESS.md`; the 2026-07-27 entry below remains unchanged as historical evidence and its retired rulebook link no longer resolves → [current status](../../PROGRESS.md)

## 2026-07-27

- **Centralized stable engineering policy in a normative code-design rulebook** — caller-owned service lifecycle, explicit channel/link contracts, fidelity and failure semantics, durability, resource bounds, observability, dependencies, safety/trust, tests, exceptions, and documentation ownership now have stable rule IDs; duplicate detailed top-level policy is replaced by direct links and concise summaries, with no runtime, capability, checkbox, or promotion-gate disposition change → [rulebook](../development/code-design.md), [current status](../../PROGRESS.md)
- **Retired `wip-epoch` after full integration into `wip`; designated `wip-oom` for the memory fix** — code milestone `a6d0682` and its full Tower-era feature support now live on the integration baseline, while the former branch/ref and worktree are gone; `wip` carries the terminal evidence/status docs only, and checkpoint/tombstone implementation plus tests and soak validation belong on `wip-oom` → [current status](../../PROGRESS.md), Backlog #34/#36

## 2026-07-25

- **Exact baseline `a6d0682` matched manifest-seeded 1006→1007, then repeated the prior OOM at the identical checkpoint/queue position** — the 42h02m wiped control reached `352401 = 352286 matched + 110 explicitly unreconciled + 5 pending`, `mismatched=0`, before Linux killed it at 28.00 GiB anonymous RSS + 0.95 GiB PTEs; both OOMs ended at `durable + 512 + 64 + 1`, the latest dashboard showed `flush_backlog=64`, and its 903-MB state exposed 20.19M delta keys including a projected ~9.49M base-absent tombstones; P0-6 and the 32-GiB envelope remain open → [terminal report](2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md), Backlog #34/#35/#36

## 2026-07-23

- **Clean-stopped the recovered baseline and launched a new empty-root pre-bootstrap cold control** — exact `a6d0682` checkpointed `434734882` with `rc=0`, `245996 = 245929 matched + 66 aged-out + 1 pending`, and `mismatched=0`; under operator authorization its 564-GB root was retired, then the same binary started untimed in tmux `epoch34-fresh`, selected fresh pair `434740191+434798627`, delivered the epoch-1006 manifest, started Jito spool, and reached 2.0% of the 117.34-GB full stream; generated/restored acceptance therefore moves to 1007→1008 at `435456000` → [active status](../../PROGRESS.md), Backlog #34

- **Adaptive cold r3 exact-matched manifest-seeded 1005→1006, then failed its terminal soak by OOM** — uncommitted candidate based on `742031a` with code-diff SHA-256 `bb05bac459b9cd043332c95c6f34203e2d8ed2a550842a7b6be13be6b62d8c87` completed wiped full+incremental bootstrap, replayed through `434592000`, and reached last synchronized pre-OOM accounting `242630 = 242563 matched + 66 explicitly unreconciled + 1 pending`, `mismatched=0`; Linux killed it after 31h52m at 27.90 GiB anonymous RSS plus 1.12 GiB page tables, with two prefetch faults, while baseline `a6d0682` subsequently recovered its durable generation and clean-checkpointed → [terminal report](2026-07-23-adaptive-bootstrap-r3-boundary-match-oom.md), Backlog #34/#35/#36

## 2026-07-22

- **Launched the timer-free `wip-epoch @ a6d0682` cold fallback for P0-6** — a direct fresh-clone continuation from clean `434160091` exact-matched 143 more slots (`239805 = 239758 matched + 46 aged-out + 1 pending`, `mismatched=0`) but replayed about 0.48 slots/s while the tip advanced about 2.37 slots/s, so it clean-stopped at `434160234` (`BM_RC=0`, no dirty/poison marker); under operator authorization the shared fixture tree was retired for disk runway, and exact binary `b6f8df6a…17dfb7` started a no-runtime-watchdog/no-timeout fresh-download run in tmux `epoch34-cold`, selecting consensus snapshot `434339439+434415374`; 1005→1006 is now the manifest-seeded checkpoint and generated/restored acceptance moves to 1006→1007 at `435024000` → [plan + live status](../design/epoch-boundary-replay.md), Backlog #34

- **`wip-epoch` produced bm's first live exact epoch-boundary hash match; 9a/9b/9d/9e COMPLETE** — a schema-aware master preserved the clean `434159999` generation; repair-backfilled disposable runs on Phase 1 `3686d13` and complete candidate `a6d0682` independently crossed mainnet 1004→1005, activated `discard_unexpected_data_complete_shreds`, and exact-matched `434160000` with `mismatched=0`; `a6d0682` then clean-reopened at `434160052`, restored active rewards + pending oracle state, matched through `434160084`, and clean-checkpointed `434160091`; P0-6 remains open only for the live 1005→1006 generated/restored-stakes crossing → [terminal report](2026-07-22-wip-epoch-live-boundary-match.md), Backlog #34

- **`wip-epoch` Phase 8 LANDED — full deterministic transition fixture + current-truth docs** — the production N→N+1→restart→N+2 fixture now seeds eight pending gates and covers generic/builtin/rent/inflation/core-BPF/SIMD-0232/VAT/stake-minimum transitions, live V4+BLS VAT admission, a 0.5-SOL delegation excluded from both fresh and reconstructed ACTIVE reward plans, invalid custom-collector fee burn, and a double-registered future hard fork across post-fork restart; this exposed and fixed the final stale restore refusal by sharing `minimum_reward_delegation` between fresh + restart reward calculation; migration/epoch docs and P0-6 status now reflect the full candidate; 262 locked tests, clippy `-D warnings`, both release builds → [plan + status](../design/epoch-boundary-replay.md), Backlog #33 (9d/9e remain)

- **`wip-epoch` Phase 7 LANDED — one Alpenglow feature refusal + structural preflight** — removed the obsolete `unported_boundary_transition` classifier, transition-class vector, duplicate active-Alpenglow check, and per-gate prepare assertion; because the boundary `FeatureSet` already includes pending activations, one post-activation Alpenglow check now covers pending + active forms while every Tower-era feature proceeds; structural unavailability still clean-halts, publication/integrity still fails fatal, and the feature-gated-precompile rebase guard remains; clean-halt log names structural state/Alpenglow explicitly; 262 locked tests, clippy `-D warnings`, both release builds → [plan + status](../design/epoch-boundary-replay.md), Backlog #33

- **`wip-epoch` Phase 6 LANDED — hard-fork persistence, LastRestartSlot, and hash mixing** — the manifest now preserves exact `(slot, registration_count)` HardForks instead of refusing future entries; pristine and resume seeds reconstruct the static set, every bank ports agave's write-on-change LastRestartSlot update, and `bank_hash` appends the fork-count SHA-256 stage exactly when `(parent_slot, slot]` crosses registrations; a double-registered future slot-70 fixture proves the sysvar transition and post-fork restart identity, with focused registration-count/hash tests; 265 locked tests, clippy `-D warnings`, both release builds → [plan + status](../design/epoch-boundary-replay.md), Backlog #33

- **`wip-epoch` Phase 5 LANDED — SIMD-0357 VAT filtering + conditional burn** — agave's `clone_and_filter_for_vat` is ported verbatim (V4 BLS key, nonzero stake, post-activation-rent balance, top 2000, all cutoff ties dropped); one pre-burn selected snapshot feeds rewards, generated epoch artifacts, leader schedules, epoch total stake, and fork-choice weights while the live cache remains full; `maybe_burn_vat_from_staked_accounts` transfers 1.6 SOL/account to the incinerator only under the original `alpenglow && vat` condition and only when a new leader-schedule epoch is inserted; VAT boundary/startup refusals removed; focused admission/tie tests + the seven-gate live-V4/BLS integrated boundary/restart fixture pass; 263 locked tests, clippy `-D warnings`, both release builds → [plan + status](../design/epoch-boundary-replay.md), Backlog #33

- **`wip-epoch` Phase 4 LANDED — reward filter + SIMD-0232 fee path** — `filter_stake_delegations` parity (calculation.rs:393-411/stake_utils.rs:20-27) gates both the reward points denominator and the reward pass, replacing the fatal `stake_minimum_delegation_for_rewards` assert; the SIMD-0232 `custom_commission_collector` path is ported verbatim (`fees::deposit_to_collector` + `check_collector_account`, fee_distribution.rs:116-257): the driver resolves the slot leader's `block_revenue_collector` from the leader-schedule epoch-stakes vote accounts (lazy per-epoch map, pre-v4 leader-identity fallback), all leaders maps now carry `SlotLeader` (identity + vote address), and the CCC boundary gate + construction assert are removed; the boundary fixture seeds a pending CCC gate and crosses both the manifest and generated epochs through the 0232 deposit path; 261 locked tests, clippy `-D warnings`, both release builds → [plan + status](../design/epoch-boundary-replay.md), Backlog #33

- **`wip-epoch` Phase 3 LANDED — core-BPF migration machinery** — verbatim port of agave `bank/builtins/core_bpf_migration` (target/source/synthesis checks in `lib/replay/src/core_bpf_migration.rs`; the driver's `migrate_builtin_to_core_bpf` / `upgrade_core_bpf_program` / `upgrade_loader_v2_program_with_loader_v3_program` incl. `directly_invoke_loader_v3_deploy` — the REAL `deploy_program` ELF validation merged into the global program cache), applied generically over BUILTINS/STATELESS migration configs (slashing enshrinement with verified-build-hash) plus p-token and stake-v5; agave's warn/error-and-continue failure semantics reproduced as the documented log-and-continue exception with `bm_replay_core_bpf_migration_failed_total`; migration classes removed from the refusal set; the boundary fixture drives a pending stake-v5 upgrade through the real deploy (agave's `noop_aligned.so`), asserting the ProgramData slot+ELF rewrite and buffer deletion byte-identical across restarts; 260 locked tests, clippy `-D warnings`, both release builds → [plan + status](../design/epoch-boundary-replay.md), Backlog #33

- **`wip-epoch` Phase 2 LANDED — rent gates, builtin enables, inflation handlers** — the non-migration side-effect classes of `compute_and_apply_new_feature_activations` are ported and removed from the refusal set: SIMD-0194 + 5× SIMD-0437 rent gates (`rent_after_activations` verbatim rent_collector.rs:50-58/bank.rs:5612-5650 + the boundary `update_rent` sysvar write), the generic BUILTINS `enable_feature_id` loop (`add_builtin_account` bank.rs:5996-6036 with squatter burn + capitalization delta; processor half = the boundary `register_builtins` rebuild), and pico/full inflation handlers (bank.rs:5652-5661; running inflation moved into the epoch context and persisted per checkpoint as `replay_inflation_v1`, legacy manifest fallback exact by construction); the integrated boundary test seeds one pending gate per ported class (generic / zk-token / rent-696 / pico) and proves all transitions + the section restore byte-identical across two restarts; 256 locked tests, clippy `-D warnings`, both release builds → [plan + status](../design/epoch-boundary-replay.md), Backlog #33

- **`wip-epoch` Phase 1 LANDED — generic feature-activation write + per-class boundary preflight** — `prepare_slot` now applies agave's `activated_at = Some(boundary_slot)` gate-account write (bank.rs:5592-5603) as the first boundary action (process_new_epoch ordering, bank.rs:1749-1751), staged into the boundary slot's lattice fold; `advance_epoch`'s blanket pending-feature refusal is replaced by `features::unported_boundary_transition` (generic-write-only activations cross — incl. the 2026-07-20 halt's `discard_unexpected_data_complete_shreds`; rent/inflation/builtin/core-BPF/reward-filter/SIMD-0232/VAT classes + Alpenglow still clean-halt); builtin/precompile guard tests pin the classification, and `boundary_test.rs` seeds a real pending gate (crossed + stamped + restart-deterministic); 252 locked tests, clippy `-D warnings`, both release builds; 9a/9b attended-host runbook added → [plan + status](../design/epoch-boundary-replay.md), Backlog #32

- **Planned the `wip-epoch` full feature-gate-support line and created its worktree** — full phased plan (agave 4.1.2 `file:line`-cited) to remove every epoch-boundary feature exit gate: full E3 (generic `activated_at` write for all pending features, rent gates, builtin enables, inflation handlers, core-BPF/p-token/stake-v5 migration machinery), SIMD-0232 custom commission, VAT filter+burn, `filter_stake_delegations`, hard-fork/LastRestartSlot; Alpenglow stays the sole documented fail-closed exception and structural integrity gates remain; time-critical first deliverable = generic write + the preserved-`434159999`-store 1004→1005 live crossing (back up the store first — mismatch poisons); branch `wip-epoch` from `wip` at this plan change-set (docs base `141ae43`, code `72d5fec`), worktree `/Users/aniket/Projects/BlockMachine/wip-epoch` → [plan](../design/epoch-boundary-replay.md), Backlog #32–33

## 2026-07-20

- **The `wip @ 509a5b1` promotion soak ended in a clean fail-closed halt at the 1004→1005 boundary — NOT a crossing** — 28h37m timer-free run: catch-up + tip hold with `239,523` reconciled slots `mismatched=0` over `433919942..=434159999`, then the P0-6 preflight refused the pending `discard_unexpected_data_complete_shreds` activation at `434160000` and clean-halted (`BM_RC=0`, resumable checkpoint at `434159999`); surfaced that the generic `activated_at` boundary account write (agave bank.rs:5592-5603) is unported → [report](2026-07-20-wip-cold-soak-epoch-1004-boundary-halt.md), backlog #32

## 2026-07-19

- **Launched the fresh `wip @ 509a5b1` cold epoch-crossing soak on `ssh snapshot`** — cleaned the host (wiped the 522G `m55-acc56a4` store, old bins, stale logs, and all legacy script harnesses; kept jito proxy + repo), rebuilt bm fresh (binary sha256 `5245d600…0fb387`), and started a timer-free wiped Jito-ingress cold run in tmux `wip-soak` (no watchdog/self-kill/auto-restart) to ride catch-up into the next crossing; promotion candidate for `wip → main` after a clean boundary → [status](../../PROGRESS.md)
- **Retired the `wip-core` branch (local + `origin`)** — it was a full ancestor of `wip-spec-replay` (which carries its 4.1.1 docs head), so deletion lost no work; its open stabilization gates (fresh cold start, catch-up, tip hold, repair-only recovery, clean resume, fault-injection matrix, CI) now live solely in the PROGRESS.md wip→main promotion matrix → [status](../../PROGRESS.md)
- **Archived the unmerged core-hardening reference** —
  `archive/core-hardening @ e6cfb84` preserves the complete three-commit H0/H1a/H1b
  line, including H1a's six regression-tested malformed-state fixes and the
  explicitly unvalidated H1b follow-on; the former local and origin
  `wip-safe-core-hardening` refs are retired with no history rewrite or integration
  claim → [status](../../PROGRESS.md)
- **Consolidated the Yellowstone/processed-replayer prototype stack into archived
  attempt 1** — `archive/spec-replayer-attempt-1 @ f30f71d` preserves the
  confirmed-stream milestone `c2934cd` and all 19 descendant processed-replay and
  StakesCache experiment commits; the two former local and origin `wip` refs are
  retired with no rebase, squash, integration, or validation claim →
  [audit §6](2026-07-13-full-implementation-audit.md#6-branch-matrix-and-salvage)
- **Consolidated local bm and Agave worktrees onto their current baselines** —
  preserved `wip-safe-core-hardening @ e6cfb84` locally and on `origin`, retired
  its worktree plus the integrated dependency-upgrade worktree, removed all three
  clean version-specific Agave worktrees, and made the sole Agave checkout
  `bm-4.1.2-shred-exports @ 31086c97` tracking `bm-fork` →
  [migration notes](../design/agave-4.1-migration.md)
- **Promoted the locally verified Agave 4.1.2 dependency baseline into `wip` by
  fast-forward** — code milestone `72d5fec` advances the full Agave stack and
  compatible direct dependencies without bm source changes; all recorded local
  gates pass, while host soak and live bank-hash evidence remain open →
  [migration notes](../design/agave-4.1-migration.md)

## 2026-07-18

- **Opened and locally verified the isolated `wip-deps-upgrade` Agave 4.1.2
  experiment** — published `BlockMachineHQ/agave` branch
  `bm-4.1.2-shred-exports` at `31086c97` (upstream `v4.1.2` plus the unchanged
  25-line recovery export), advanced compatible direct dependencies, and passed
  249 locked tests, all-target check, clippy `-D warnings`, duplicate-tree audit,
  and both allocator release builds with no bm source changes; no host soak or
  live fidelity claim → [migration notes](../design/agave-4.1-migration.md)

## 2026-07-17

- **Removed the unrequested hard-coded 24 h process watchdog and launched a
  timer-free fresh host run** — the active artifact is runtime-code-identical to
  this shutdown-only change on `wip` base `135c0e4`; all 24 `bm` tests pass, the
  release binary contains no runtime-watchdog shutdown path, and the first tip
  sample has zero reconciled mismatches, drops, or prefetch faults →
  [status](../../PROGRESS.md)

## 2026-07-15

- **Guarded epoch candidate promoted into `wip` by fast-forward under an
  explicit early-integration override** — code milestone `3bc4625` carries
  deterministic N→N+1→restart→N+2 coverage and all review/parity fixes, but no
  boundary hash has matched live, the running host artifact predates item 28,
  and P0-6 remains open. The promotion corrects branch/test/soak documentation,
  records five-epoch startup retention as non-blocking Backlog #31, retires the
  merged epoch feature branch, and leaves `main`, `wip-core`, and the separate
  dirty `wip-safe-core-hardening` worktree untouched →
  [promotion record](2026-07-15-epoch-wip-integration-promotion.md)
- **Item 28 landed on `wip-core-epoch` (`3bc4625`)** — integrated
  deterministic N→N+1→restart→N+2 boundary test: synthetic 32-slot epochs
  over a fabricated real base + v2 stake-capture sidecar, both legs driven
  through the production `init_replay` / `attach_epoch_source` / feed
  `replay_slot` seams; byte-identical bank hashes straight-through vs
  restarted (rewards-Active + mid-epoch restarts), generated epoch-3/4
  artifacts published, epoch 3 restored across both restart legs, and epoch 4
  left durable for a future restart. Closes the deterministic gap gating the
  attended phase-D boundary window (`bin/bm/src/boundary_test.rs`)
- **WSS confirmed-lag smoke on the running pre-boundary soak** — exact
  per-slot join of bm's `slot replayed` log timestamps against a mainnet
  node's `optimisticConfirmation` stream: median **+0.203 s** (p90 +0.324 s)
  behind mainnet confirmed with 100 % slot coverage; the executor is 74 %
  idle (~4× headroom), so the tail is the 52 % confirmation gate plus one
  slot's execution, by design →
  [report](2026-07-15-wss-confirmed-lag-smoke.md)
- **Full 1:1 agave-4.1.1 replay parity audit + nine fixes landed on
  `wip-core-epoch` (`36cfeed`)** — 24-row published compatibility matrix from
  a 30-item working inventory: all
  mainnet-reachable paths MATCH or GUARDED; fixed the unknown-epoch harvested
  vote feed-thread panic (agave zero-stake parity + counter), feed-thread
  supervision (`bm_fatal{reason="feed_dead"}`, closing the false-clean rc=0
  watchdog exit), the zero-points reward-set divergence, the E2b warp-edge
  tier keying, four missing agave asserts, a silent corrupt-snapshot
  fall-through, construction-time active-feature refusal, and future-hard-fork
  + non-5000-fee manifest refusals →
  [compat report](2026-07-15-replay-agave-parity-compat.md)
- **Phase 9 review follow-ups (M1–M5 + capability marker) landed on
  `wip-core-epoch`** — layered on `d03b5f3`: invalid manifest vote accounts
  warn+drop at the manifest-parse boundary (agave
  `deserialize_accounts_hash_map` parity; positive-stake frozen drops refuse
  loud), every stake-cache member removal records an exception candidate
  (remove-then-owner-transition restart divergence closed, regression-tested),
  a forward checkpoint on a sidecar store missing `replay_stakes_v1` is
  refused, live generated epoch state and checkpoint refs are pruned to agave's
  `MAX_LEADER_SCHEDULE_STAKES = 5` window (startup/restored raw-map normalization
  is the later Backlog #31 follow-up),
  the SVM stake context is keyed by agave's unconditional `epoch + 1`
  (bank.rs:5277-5284), and `stake-capture.capable` makes a lost sidecar a hard
  error instead of a silent intra-epoch downgrade. 246 workspace tests,
  `-D warnings` clippy, and the release build pass; the integrated
  N→N+1→restart→N+2 boundary test remains open
  ([status](../../PROGRESS.md)).

- **Epoch-candidate review fixes landed on `wip-core-epoch`** — a review of
  `8aa7459` against Agave 4.1.1 fixed eight labeled findings in six grouped
  implementation changes before any live boundary
  attempt: in-place stake-state writes in partitioned reward distribution
  (200-byte account length preserved — was a guaranteed lattice-hash
  divergence), zero-stake vote accounts no longer panic driver construction,
  v1 oracle checkpoints warm-resume via the legacy full-map fingerprint, hard
  boundary publication failures are fatal (`epoch_advance`/
  `epoch_advance_panic`) instead of clean rc=0 halts, the stake-capture
  sidecar is v2 (count + blake3 checksum, durable rename), and epoch-artifact
  publication is crash-durable with unique cleaned temporaries. 241 locked
  workspace tests, `-D warnings` clippy, and the release build pass; remaining
  open findings are tracked as Backlog Phase 9 (items 23–28) in
  [PROGRESS.md](../../PROGRESS.md).

- **`wip` fast-forwarded into `main` under an explicit operator override** —
  `main` moved from `18b732d` (4.0.0-beta.7) to the then-current `wip` head
  (code `d0717ec`, 4.1.1). At that override, gates #3 and #4 had partial
  evidence, #6 and #7 passed, and #9's reporting format was exercised; #1, #2,
  #5, #8, and #10 remained open. Recorded as an override, not a gate pass;
  `main` is not a fully-gated
  baseline until those close ([status](../../PROGRESS.md)).

- **Cold fresh-download + 8 h-cap tip-hold soak passed on `wip-core` (artifact
  `e4ffaf36…`)** — wiped-disk zero-RPC cold start streamed a ~117 GB mainnet
  snapshot, built the base index (`bank_slot=432886663`, epoch 1002), caught up
  from a 397-slot backlog, and held the tip for ~7 h at lag 1 / ~2.47 slots/s.
  Whole-run `mismatched=0`, `prefetch_faults=0`, `drops=0`, zero fatal;
  `timeout --signal=INT 8h` clean-stopped at `432949369` (`rc=124`, no dirty
  marker); exact accounting `62,697 = 62,680 + 16 + 1`. Upgrades the same binary's
  prior warm-resume-only evidence; advances the `main` matrix on cold start
  (trusted not verified, P0-5), multi-hour hold, and reporting only. `wip`
  fast-forwarded to match
  ([report](2026-07-15-cold-fresh-download-8h-soak.md)).

- **Guarded multi-epoch implementation candidate `8aa7459` assembled on
  `wip-core-epoch`** — deterministic tests cover shared epoch stake consumers,
  extraction-time stake restoration, sparse crossed-epoch cache checkpoints,
  active reward reconstruction, `StakeHistory`, and durable N+2 artifacts.
  Unsupported transitions fail closed; no boundary hash had matched live, so
  P0-6 remained open ([status](../../PROGRESS.md)).

## 2026-07-14

- **Local-only `wip-safe-core-hardening` H1a landed at `2b0a492` and remains
  separate** — six regression-tested fail-loud fixes cover malformed base
  locators, executable bytes, short append-vec tails, append-vec filenames,
  extract cleanup errors, and unreadable archive directories. The branch and
  its later uncommitted follow-on work are not included in `wip`
  ([status](../../PROGRESS.md)).

- **Safe-core cleanup promoted through `wip-core` into `wip` by fast-forward** —
  source `b862741` carries implementation/host artifact `d0717ec`: retired
  prep/BSP/tx-DAG paths and selectors plus `bm-wire` are removed; harvest/DAG
  workers keep inline fallbacks, completion disconnects and required-state
  invariants fail loud, and jemalloc remains selected. All 192 workspace tests,
  locked check, `-D warnings` clippy, and both allocator-feature release builds
  pass. The host artifact replayed 2,520 mismatch-free slots,
  clean-checkpointed, strictly reopened that checkpoint, and clean-exited again
  with zero drops/faults; `main` remains unchanged
  ([report](2026-07-14-safe-core-cleanup-soak.md)).

- **Obsolete no-RPC and replay-seal source branches retired after promotion** —
  the selected work already lives on `wip`; the superseded branches and their
  dedicated worktrees were removed without archive tags, while both Yellowstone
  reference branches remain ([status](../../PROGRESS.md)).

- **Replay-seal candidate promoted through `wip-core` into `wip` by fast-forward**
  — promotion base `5b526e4` carries tested implementation `36bcc0d`: T0/T1, bounded
  harvest+DAG workers, T4 config parity, prune-safe vote re-harvest,
  completed-slot immutability, and default jemalloc. Prep deletion and allocator
  A/B remain follow-ups; `main` is unchanged
  ([status](../../PROGRESS.md)).

- **Final jemalloc prep-16 host check supports removing cross-slot prep** — the
  exact-artifact depth-16 window ran 4.637 slots/s at a 71.2% hit rate, but
  carried 18% less summed SVM work than prep-0 and processed 1% less summed SVM
  work per wall second while spending 195 ms/slot in the prep worker. Both paths
  were memory-safe and divergence-free; prep-16 clean-checkpointed with `rc=0`
  ([report](2026-07-14-jemalloc-prep16-final.md)).

- **Grafana dashboard v15 replaces the unreadable dense hero stats with large
  graphs** — nine two-column time-series panels now carry at most six related
  signals, table legends expose last + mean values, and right axes separate mixed
  units across catch-up, replay, spill, repair, pressure, Fidelity, and durability
  ([dashboard](../../ops/grafana/bm-dashboard.json)).

- **Grafana dashboard v14 expands the hero into a catch-up/replay operator
  console** — grouped panels now expose workload-normalized replay costs,
  bottleneck ratios, spill/window state, repair effectiveness, back-pressure,
  dedicated exact-hash Fidelity, and durability; the stage timeline also includes
  heartbeat-derived runtime lanes such as repair
  ([dashboard](../../ops/grafana/bm-dashboard.json)).

- **Agave-parity jemalloc made the default bm process allocator** —
  `tikv-jemallocator 0.6.0` interposes linked native allocations, startup logs
  the effective allocator, and `--no-default-features` retains a reproducible
  system-allocator control. Both configurations pass `bm` check, 14/14 tests,
  release build, and startup/link smoke. Exact commit `36bcc0d` launched a
  Nuremberg/Jito catch-up soak with exact hash accounting and zero
  mismatches/fatal/drops/faults; this is launch evidence, not an allocator-benefit
  claim ([status](../../PROGRESS.md)).

- **Replay-seal worker split selected harvest+DAG on and prep off** — exact
  `656b90a` with an 8-GiB host override sustained 4.230 slots/s on the combined
  worker path versus inline 3.868/3.760; changing block shape limits attribution,
  but alternative entries/s and transactions/s rates remained +6.2%/+8.1%. All
  three runs had exact vote/hash accounting, zero mismatches/fatal/drops/faults,
  and clean exits. Prep depth now defaults to zero; the portable cache default
  stays 4 GiB ([report](2026-07-14-replay-seal-hd8-ab.md)).

- **Corrected replay-seal candidate `656b90a` passed the bounded host A-B-A** —
  default T3 sustained 4.117 slots/s versus inline 4.175/4.156, with exact
  one-for-one computed/matched deltas, zero reconciled mismatches/fatal/drops/
  faults, repair-gap recovery, and clean `rc=0` checkpoints. T3 removed
  ~14.5 ms/slot of feed work and cleared 1.5x the observed cluster rate, but net
  uplift and sustained 5 slots/s were not demonstrated; a 113 s deep-burst
  shutdown keeps the known latency gate open
  ([report](2026-07-14-replay-seal-completed-slot-ab.md)).

- **Replay-seal completed-slot immutability correction locally verified** — the
  corrected candidate `656b90a` ports Agave's two data `last_index` admission
  guards plus data/code index bounds before storage/FEC mutation, compares exact
  completion in `u64`, and ignores post-completion coding/recovery so T3's peeked
  entries stay stable through consume for admitted shreds. Resident,
  recovered-LAST, malformed-overshoot/index, and spilled
  regressions pass with workspace all-target check, release build, `bm` 14/14,
  `bm-replay` 82/82, and `bm-shred` 42/42; host A/B remains pending
  ([corrected audit](2026-07-14-replay-seal-core-rebase-audit.md)).

- **Replay-seal candidate rebased onto `wip@6d92601`, prune/relink liveness fixed,
  and locally verified** — tested code `57a62d0` retains harvest dedup only for
  slots surviving the new fork-choice root, so repaired disconnected slots
  re-apply votes instead of remaining at zero subtree stake. Changed-file
  rustfmt, workspace all-target check, `bm` 14/14, `bm-replay` 82/82, and
  `bm-shred` 35/35 passed; host A/B remains pending
  ([audit](2026-07-14-replay-seal-core-rebase-audit.md)).

- **`wip-core` fast-forwarded into `wip` as an explicit early-integration override** — the one-hour `vote-soak` sample was healthy, but open validation gates remain blocking for `main` ([status](../../PROGRESS.md)).

- **Repository-wide documentation truth sweep** — centralized volatile status in
  `PROGRESS.md`, aligned tip/frontier/oracle semantics, qualified P0-1/P0-2 and
  storage/egress claims, and reconciled current branch/throughput/history facts
  across the stable [README](../../README.md), [operations reference](../../CLAUDE.md),
  and design/reference docs.

- **Grafana dashboard v13 makes the oracle hero predictive** — cumulative
  age-outs moved to Fidelity, while the hero now warns on oldest-pending age as
  it approaches the 8192-slot retention bound
  ([dashboard](../../ops/grafana/bm-dashboard.json)).

- **Grafana dashboard v12 classifies oracle age-outs as coverage gaps** — the
  cumulative counter remains visible, but nonzero values are now yellow and
  explicitly nonfatal rather than a permanent red health state
  ([dashboard](../../ops/grafana/bm-dashboard.json)).

- **Grafana dashboard v11 reconciled with the current metric surface** — the
  single-instance hero now exposes fatal state, executed / latest-exact-match /
  durable frontiers, rollback exposure, bounded oracle coverage, and verified
  gossip-vote flow; stale durability/confirmation wording and misleading PromQL
  derivations were corrected ([dashboard](../../ops/grafana/bm-dashboard.json)).

- **Seal-throughput T-line advanced to `wip-replay-seal@6e8a23c`** — T1 cut
  finalize wall ~3.3×, T2's per-tx scheduler was rejected on a ~5–6% ceiling
  gap, and T3 stateless prep + T4 `limit_to_load_programs=false` are now
  implemented/local-green at `d03bc0d`; host A/B waits for the single Jito
  loopback after `vote-soak`
  ([implementation design](https://github.com/BlockMachineHQ/prototype/blob/6e8a23c/docs/design/replay-seal-throughput.md),
  [host A/B evidence](https://github.com/BlockMachineHQ/prototype/blob/50d8d86/docs/design/replay-seal-throughput.md#host-ab-2026-07-14-t0-verdict--t1-validation)).

- **Verified gossip votes supplement the `wip-core` fork-choice gate** —
  `b5ea3ca` landed the independent 100 ms sanitized/sigverified listener + idle
  gate recheck and passed its launch smoke; P0-2 remains open because raw
  descendant-block harvest votes still weight the gate
  ([report](2026-07-14-verified-gossip-vote-smoke.md),
  [design](../design/vote-driven-fork-choice.md)).

- **T3 static cross-slot prep + bounded harvest/DAG workers and T4 config parity
  implemented on `wip-replay-seal`; host A/B pending** — prep uses Agave's
  static→dynamic RuntimeTransaction boundary (no predicted ALT/SlotHashes state),
  exact ALT/locks remain after `prepare_slot`, selected predecoded slots are
  consumed before seal, and `limit_to_load_programs=false` now matches Agave
  replay. Local gate: `cargo check -p bm`, 81 replay tests, focused window test
  (`docs/design/replay-seal-throughput.md`).

- **T-line host A/B: T1 confirmed, T2 NO-GO; `seal-soak` now runs `wip-replay-seal`
  (`e884be4`) on the host** — live swap on the warm store (core soak clean-stopped
  rc=0 @ `432717879`, seal build clean-resumed, ~295-slot gap caught up in ~280 s,
  `mismatched=0` with oracle state carried over). T1: finalize 22–25 → 7.4 ms/slot
  (~3.3× down, byte-identity oracle-proven). T0: tx-DAG ceiling only ~5–6% above
  the entry-DAG ceiling (3.53 vs 3.32 at tip) → the per-tx scheduler port is not
  justified; T3 prep pipeline promoted (~30 ms/slot stateless prep + the new
  `harvest_votes` catch-up-scaling finding, 9.5 → 24–27 ms/slot when buffered
  deep). Numbers: `docs/design/replay-seal-throughput.md` "Host A/B (2026-07-14)".

- **Seal-throughput T-line opened (`wip-replay-seal`, rebased onto `wip-core`) — T0+T1
  landed** — a fresh 224-slot live sample (execute wall 84% of a ~250 ms timed
  wall; realized 2.49× of a 3.40× entry-DAG ceiling; finalize 23.7 ms serial) plus
  an agave-4.1.1 re-audit reordered the throughput work: T0 adds the
  tx-granularity DAG ceiling (`critical_path_txdag_ns`, sizes the per-tx scheduler
  port before building it) and itemizes the previously-untimed feed residue
  (harvest/locks/oracle/checkpoint-seal/housekeeping); T1 parallelizes the freeze
  lattice fold in agave's exact `fold_chunks(128)`+`reduce(mix_in)` shape
  (`calculate_delta_lt_hash`, accounts_lt_hash.rs:102-197). Suite green; host A/B
  pending (`docs/design/replay-seal-throughput.md`).

- **Zero-RPC bootstrap merged into `wip-core` (fast-forward from `wip-core-norpc`
  @ `ee9b2b2`)** — the exact combined build (Phase-2 crash/oracle containment +
  the manifest-hook zero-RPC bootstrap, `142d1ff0…74bc39`) PASSED the basic
  integration soak on the host: zero-RPC cold network fetch, mid-stream manifest
  leader map, catch-up to `lag=0` pacing the cluster with `frontier_stall≈0`,
  `mismatched=0`, clean Ctrl+C (`rc=0`, checkpoint persisted, no dirty marker) at
  slot `432714812`, and warm resume with restored oracle state and no divergence
  ([report](2026-07-14-core-norpc-integration-soak.md)). The full `wip-core`
  promotion matrix (multi-hour hold, repair-only, fault matrix, CI) remains.

- **Phase 2 + zero-RPC integration rebased on `wip-core-norpc`** — code head
  `a5bd616` combines `wip-core@8f851fb` with the three `wip-norpc` commits. The
  prior `e4a7b33` cold run reached `lag=0` with 8,833 reconciled matches and zero
  mismatches but exited `rc=1` on duplicate-identity detection; the later
  Phase-2 Jito run confirmation-stalled at `432690360`. Neither was promotion
  evidence for the combined build. The integration gate also serialized three
  test-only global-epoch reclamation cases after the default parallel suite
  exposed a nondeterministic extra-segment assertion; production delta behavior
  is unchanged.

- **Backlog Phase 2 implemented; host fault smoke passed** — executed / exact-oracle /
  durable frontiers; pending-oracle checkpointing + successful-execution vote filter;
  transactional schema-v8 store with lifecycle/open-store locks, dirty/poison
  fail-closed markers, periodic COW generations, bounded flush backpressure, and
  persisted base jump sidecars. Full workspace tests + release build are green;
  host runs proved 512-slot-distance generations,
  bounded rollback, 3.17–4.22s sidecar reopen, oracle-state restore, clean restart,
  and literal SIGKILL recovery with `mismatched=0`. A continuing Jito sample
  exercised 1,725 promotions / zero prefetch faults and explicitly counted three
  unreconciled age-outs; its ~0.3 slots/s catch-up margin is throughput evidence,
  not a completed catch-up gate (`ccc328b`,
  [report](2026-07-13-phase2-cow-oracle-smoke.md)).

## 2026-07-13

- **Snapshot progress terminal-sample fix on `wip-norpc`** — successful full
  and incremental stream consumption now publishes `bm_download_pct=100`
  immediately, instead of leaving a stale sub-100 value through base indexing
  when EOF fell between the reader's two-second samples.

- **`lib/rpc` + `shred-probe` + `fork-probe` deleted** (`wip-norpc`, follow-up
  to the zero-RPC bootstrap) — the probes were snapshot-free and RPC was their
  only leader/stake source; `bm` makes no JSON-RPC calls and has no direct
  JSON-RPC client crate. The workspace `serde_json` pin (only lib/rpc used it)
  went with them.
  `docs/design/reception-probe.md` carries the retirement banner + preserved
  reception evidence.

- **Zero-RPC bootstrap landed on `wip-norpc`** — the spool leader schedule is
  now built from the bank manifest captured MID-STREAM (new hook in
  `unpack_archive`; the manifest sits before the accounts section, so it lands
  minutes into the download) and installed as whole epochs N + N+1 (no refresh
  machinery); the live tip comes from the gossip vote-tip proxy, spawned at
  manifest capture with the manifest's frozen stakes and ADOPTED by phase 5 at
  hand-off. The RPC tip tracker + `getSlot`/`getSlotLeaders` bootstrap
  (~6k HTTPS calls to the public RPC per fresh bootstrap, a rate-limit +
  availability hazard) are gone from `bm`; `--rpc-peers`/`--rpc-quorum`/
  `--leader-refresh-interval`/`--tip-poll-interval` removed. The spool now
  starts at manifest capture; the ~minute of earlier slots joins the existing
  post-hand-off repair gap. `lib/rpc` + the probe binaries are deleted in the
  follow-up commit.

- **Fatal-path metrics truthfulness landed** (Backlog Phase 1 #5 — Phase 1
  complete) — `bm_bankhash_mismatched_total` is emitted AT reconciliation time
  (not only at the 10 s cadence, where a fatal halt could scrape as 0), a new
  `bm_fatal{reason}` gauge is set the moment the feed declares a fatal halt
  (bank_hash_mismatch / svm_panic / ambiguous_parent / …), and the feed
  force-flushes all periodic counters on every exit path (fatal, epoch halt,
  external exit, channel disconnect). `bm-metrics::Collector` is now public
  for deterministic cross-crate metric tests.
- **Checkpoints without `running_state` are now rejected** (Backlog Phase 1 #3,
  P0-6) — store schema bumped v6→v7 (`running_state` mandatory; a pre-v7
  `state.bin` fails at open → rebuild), and the resume path refuses a
  missing/empty/corrupt blob instead of silently reseeding snapshot-slot
  capitalization/block-height from the manifest. One-time operator note: v7
  triggers a re-extract on the remote host's existing store.
- **Proactive epoch halt landed** (Backlog Phase 1 #2, P0-6 containment) — the
  feed now stops CLEANLY **before** any unsupported boundary attempt: a
  select-time guard refuses to take/prepare a beyond-support slot, a
  top-of-loop guard halts the moment `frontier+1` crosses the boundary (no
  180 s stall, no empty-buffer deadlock — the P0-6C edge), and the wedge
  branch's `advance_epoch` attempt is removed (E0–E2 machinery stays parked
  for `wip-epoch`). No boundary bank hash can be computed on the core line;
  exit zero with an explicit reason (promotion gate 8).
- **P0-8 `--shreds-dir` delete guard landed** (Backlog Phase 1 #1) —
  `ShredWindow::open` now only ever deletes a dedicated `window/` child it
  created (proven by an ownership marker); filesystem-root/`$HOME` paths and
  unmarked non-empty `window/` dirs are refused at startup. One-time operator
  note: a pre-guard `<shreds_dir>/segments` layout is left in place (stale) —
  delete it manually.
- **Docs restructure** — PROGRESS.md rewritten as the single volatile status
  owner (branch table / NOW / living backlog / gates / known-broken / capability
  matrix); history moved here; CLAUDE.md trimmed to stable operational
  knowledge + session protocol.
- **Repo-wide documentation truth pass** (`97fa368`, `df5a155`, `b141d26`) —
  every fidelity/durability claim qualified against the
  [full implementation audit](2026-07-13-full-implementation-audit.md)
  (`aaf7c17`); code comments corrected with no behavior changes; `wip`
  fast-forwarded to match.
- **`wip-core` stabilization plan defined** (`7d7c576`,
  [core-before-epoch plan](2026-07-13-core-before-epoch-plan.md)).

## Entries moved verbatim from PROGRESS.md "Recent" (2026-07-13)

- [x] **2026-07-13 strategy reset — `wip-core` first.** Work now branches from `wip`
      into `wip-core` to harden plain confirmed replay before any new epoch or
      Yellowstone implementation. `wip-core` includes snapshot/extract, mmap base +
      bounded delta, Jito/turbine ingest, repair, resident shred ring, fork choice,
      SVM replay, bank-hash oracle, W1/W2/W4/S1/S2/S3/S5/D1, and the 2026-07-09
      cleanup/optimization batches. It explicitly excludes new epoch-boundary work,
      Yellowstone transport, processed speculation, and transaction-meta streaming.
      After `wip-core` soaks cleanly, branch `wip-epoch` or `wip-yellowstone` from it.
- [x] **1000→1001 epoch-boundary RCA recorded.** The first boundary-bank-hash
      validation reached slot `432432000` and halted with a bank-hash mismatch because
      BM missed Agave's `StakeHistory` sysvar write. Agave writes a new StakeHistory
      entry at every epoch boundary (`Bank::update_stake_history`, fed by
      `Stakes::calculate_activated_stake` / `activate_epoch`); BM only reads
      StakeHistory for reward math and never stores it. Ruled out for that run:
      feature activations (none at the slot), E2b commission-snapshot provenance, and
      later stake-reward distribution writes. Collateral findings: next-epoch shreds
      waited for the 180 s wedge branch before sigverify extension, and the diverged
      boundary slot could be persisted as a clean checkpoint. These are `wip-epoch`
      and robustness tasks, not `wip-core` scope except for safe halt/checkpoint
      handling before promotion.
- [x] **D1 — parent capture at load LANDED** (`6e3a901`, 2026-07-09):
      `StoreCallback::inspect_account` is a verbatim port of agave
      `inspect_account_for_accounts_lt_hash` (`accounts_lt_hash.rs:284`) — each
      writable loaded account's pre-slot state is captured first-seen-wins during
      SVM loading, and commit reads the lattice parent from the capture instead of
      a per-write `store.get` (~13% of all store reads deleted; one bankhash-lock
      acquisition per SVM entry; a capture miss is a fail-loud panic). Salvaged
      from the retired `wip-replay-optimize` line — its D2 (single-owner commit)
      was **rejected** (agave commits on handlers; it would grow the feed-dispatch
      residual) and its D3/S4 findings folded into `wip-replay-execute-path.md`.
- [x] **2026-07-09 cleanup/contention audit + hot-path batches** (`wip`,
      `docs/reports/2026-07-09-cleanup-audit.md`): overlay incremental eviction
      index (no O(hot) scan under the write lock), RS-recovery outside the window
      mutex + the agave `consumed` completion counter, bounded repair→decode
      hand-off (decode is the single window inserter), Zone-H promotions off the
      feed thread, `apply_writes` bankhash-lock batching, plus dead-code removal
      and stale-docs corrections.
- [x] **Epoch-boundary line E0–E2 PROMOTED to `wip`** (rebased onto 4.1.1 as
      `wip-replay-epoch-41`, fast-forwarded, lineage branches deleted): swappable
      per-epoch `EpochContext`, cross-boundary ingest + `advance_epoch`,
      partitioned epoch rewards; a **live 998→999 crossing replayed with
      `mismatched=0`** (`docs/reports/2026-07-08-epoch-boundary-live-soak.md`) —
      NOTE (audit §5): that run validated **E1 only**; it halted before computing
      any epoch-999 bank hash, and no boundary hash has ever matched.
      **E2b (`delay_commission_updates`) PORTED** (`a429527`). The later 1000→1001
      attempt reached a real boundary hash and exposed the missing `StakeHistory`
      write, so epoch completion continues on a future `wip-epoch` branch.
- [x] **Replay execute-path line S1+S2+S3+S5+F3 LANDED + soaked** (`wip`, 2026-07-06,
      `docs/reports/2026-07-05-wip-replay-s1-s2-soak.md`). **S1** — verify-overlap +
      PoH entry-hash chain + `verify_ticks` (cumulative tick-height, handles skipped
      slots): the 125 ms/slot serial `sanitize_verify` prefix collapsed to ~10–40 ms
      and the previously-absent PoH/tick 1:1 gaps are closed. **S2** — commit on the
      handler threads, off the feed critical path. **S3/S5/F3** — read-cache 4 GiB
      default, `feed_dispatch_ns` instrument, fail-loud protocol defaults. **~19 h /
      170 k-slot live-mainnet soak held `lag=0` at the tip, `mismatched=0`**; transient
      spikes absorbed with bounded ~70-slot wobbles (vs the prior 7.8 k excursion). The
      soak also caught + fixed a real `verify_ticks` skipped-slot false-halt. Residual
      serial cost = the ~10–13% feed-dispatch loop → the **S4** target (deferred
      behind `wip-core`).
- [x] **Frontier-anchored resident shred ring LANDED + validated** (`70fbede`,
      2026-07-05, `docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md`).
      ~19 h Jito soak on `wip`: the ring killed the 2026-07-04 death-spiral — under a
      **7,858-slot lag excursion** (heavy-traffic parity margin) it never spilled
      (`window_bytes=0`) and never faulted (`prefetch_faults=0`), resident set bounded
      to ~2 slots, `take_slot` ~2 ms. Mid-soak the **Jito proxy crashed** (external
      glibc heap abort, 19:36 UTC, no supervision); **repair-only** then pulled ~103k
      slots forward, absorbed the lag peak, and drove replay back to `lag=0` at the
      confirmed tip — `mismatched=0` across **170,989** slots. The lag itself is the
      execute-path parity margin (W3–W5), not a ring or fidelity issue.
- [x] **24 h bounded-delta soak PASSED; shred-window liveness defect found → since fixed**
      (2026-07-04, `docs/reports/2026-07-04-shred-window-lock-contention-death-spiral.md`).
      Jito soak on `wip`: the bounded slab/free-list delta held over ~24 h / 112 k
      slots — capacity plateaued 5.27 GB, **98.8% slot reuse**, `read_retries=0`, no
      SIGBUS, **`mismatched=0`** throughout (primary goal MET). A *separate*,
      pre-existing shred-window defect surfaced: with zero replay margin over cluster
      pace, a transient opened a gap and replay fell to **~102 k slots behind** in a
      self-reinforcing collapse — O(N) `repair_targets`/gauge scans under the single
      window `Mutex` (every 100 ms) + page-cache eviction once the 27–37 GB window
      exceeded the 31 GiB box. **Not a fidelity divergence.** Clean Ctrl+C exit
      (checkpoint persisted, resumable). Fix designed:
      `docs/design/frontier-anchored-shred-ring.md`.
- [x] **Jito cold-start reaches + HOLDS `lag=0`** (2026-06-29,
      `docs/reports/2026-06-29-streaming-extract-fresh-incremental.md`). Fresh wipe
      → Jito bootstrap: discovery `429756373` → freshest incremental `429758077`
      (+1704, near tip), store ready, self-check **PASSED**, spool seed 2147 slots,
      hand-off warn silent. From a ~2147-slot hand-off gap replay closed to
      **`replay_lag_slots = 0` in ~11 min** and **held it continuously** (replay
      ~2.5 slots/s pacing cluster ~2.4, `gate_waiting=true`), `mismatched=0`
      throughout (2144 → 2638 matched). Resources: ~4.3/12 cores, ~7 GiB real RAM
      (25 GB RSS is mmap base), no swap. **First time the Jito path closed the gap
      and held it.** Further execute-throughput headroom is the W3–W5 target.
- [x] **Streaming extract validated end-to-end** (turbine cold-start, 2026-06-29) —
      ~40 min wipe→caught-up: ~470 GB decoded fully overlapped under the download,
      base merge 92 s, freshest incremental `429750161` (+3209 vs discovery),
      replay reconciled to `lag=0`, `mismatched=0`. The freshest-incremental change
      diverges from agave (re-resolve at download time, no disk-cached full to
      re-download) — justified as bootstrap infra, not protocol logic.
- [x] **Dashboard: clamp "slots behind" at 0** (`5e3007d`) — `live_tip −
      current_slot` reads slightly negative when replay's committed frontier runs a
      few slots ahead of the (5 s-sampled, gossip-vote) tip-proxy gauge; both panels
      now `clamp_min(…, 0)`. (`bm_tip_slot` is a ~2%-stake voted-frontier estimate,
      NOT a commitment level — the confirmed frontier is `forkchoice_confirmed_tip`.)
- [x] **Stall diagnostic** (`feed.rs`, commit `b0ea05f`) — a paused replay
      frontier now self-classifies: child-block-missing (repair) vs
      child-on-disk-but-descendant-votes-not-yet-harvested (confirmation). The
      periodic feed line carries `forkchoice_confirmed_tip` + `gate_waiting`.
- [x] **First Jito-ingress cold-start, end-to-end** (2026-06-27,
      `docs/reports/2026-06-27-jito-ingress-catchup.md`). From a fully wiped state:
      clean bootstrap, **5469 slots `mismatched=0`**, and — unlike 2026-06-20 — **no
      hard stall** (repair took over from the spool seed cleanly, the frontier
      advanced past it). Established that the catch-up *plumbing* is solved;
      execute-throughput headroom (then ~2.0× of a 2.5–4× DAG ceiling) → W3/W4/W5.
- [x] **Catch-up throughput lifted ~5×** (`631dc2b`, host A/B on `ssh snapshot`, 12
      cores). Phase 0 found account loads were **87% of SVM execute time** (the old
      "not load-bound" read was wrong). The W2 read cache (88% hit) cut that to
      ~22% and lifted replay **~0.8 → ~3.45 slots/s** — above the ~2.5/s tip in a
      lighter-traffic region, so the gap closes *there* (`catchup_eta` finite). On 12
      saturated cores the cache also frees CPU for repair (`buffered_slots` 1 →
      ~240). `mismatched=0` throughout. This resolves the prior W6b finding —
      catch-up was load-bound, not (only) repair-bound.

## Landed-capability narratives moved verbatim from PROGRESS.md (2026-07-13)

Validation narratives for the capabilities now summarized in PROGRESS.md's
"Landed capabilities" table.

- [x] **Snapshot acquisition** — discover / fetch / unpack into the mmap
      `AccountsStore` base; see the mmap-store item below.
- [x] **mmap account store** — replaced the rocksdb-of-accounts store + the
      `scatter → sort → SST → ingest` unpack with an immutable mmap'd snapshot
      append-vec **base** (per-shard sorted pubkey→location index + jump table) +
      a mmap **delta** (now the bounded slab — next item). Bootstrap lands
      append-vecs verbatim + scatters locator rows
      only (no data copy) → base index (no SST, no `bulk_load`); the `.tar.zst` is
      deleted post-extract (account data written once). Goal: cut
      time-to-first-replay + remove rocksdb. Durability is **Ctrl+C-only** (atomic
      `state.bin`). rocksdb is now only a transitive `solana-ledger` dep;
      `store-lt-check` deleted. `docs/design/bm-accounts-store.md`. **Host-validated
      2026-06-29** — multiple cold starts, `mismatched=0`; the `kill -9` →
      PRISTINE-open fallback (`clean_segments` wipes the orphan delta, reverts to the
      immutable base) verified working *at the time*. **As-built caveat (audit
      P0-4):** with the current bounded slab delta (below), the delta is no longer
      append-only — slot reuse + segment unlink invalidate any `state.bin` older
      than the live mmap state, and `commit_slot` is not failure-atomic, so after an
      unclean exit the prior `state.bin` must be treated as unsafe (pristine open /
      re-extract is the only safe fallback). Known cost: cold-cache reopen reads the
      ~54 GB index (~3.9 min) — parked (lazy mmap-resident index).
- [x] **Bounded slab/free-list delta** (branch `wip-storage`) — replaced the
      append-only mmap delta (which grew unbounded → a 419 GB SIGBUS) with
      class-homogeneous mmap'd slab segments + a sharded free-list index. An
      overwrite recycles a slot (free-list first) so delta capacity plateaus toward
      the live set instead of growing without bound; reader safety is epoch-guarded
      (crossbeam-epoch) + an optimistic `Loc`/generation re-check; a statvfs +
      `fallocate` disk-runway guard fails loud before an mmap store can SIGBUS.
      `docs/design/bounded-slab-delta.md`. **Host-validated 2026-07-03** — a fresh
      Jito cold-start reached and held `replay_lag_slots = 0` at the tip, ~20 min
      wipe→live, `mismatched=0` across 12 k+ consecutive slots.
- [x] **Base-index jump-table account-loss fix** (branch `wip-storage`) — the base
      index jump table silently dropped accounts whose 8-byte pubkey prefix spans a
      jump-block boundary → a deterministic bank-hash divergence; the `narrow` fix is
      host-validated through the previously-divergent slot with `mismatched=0`.
      `docs/reports/2026-07-03-base-index-jump-table-account-loss.md`.
- [x] **Catch-up ETA metric semantics** — `bm_catchup_eta_seconds` now reads `0`
      anywhere inside the caught-up band (`lag <= CAUGHT_UP_LAG_SLOTS`), not only at
      `lag == 0`; `+Inf` is reserved for genuinely falling behind. Fixes the dashboard
      flashing "∞ years" when a caught-up node hits one cluster-faster interval. The
      "Replay slots/s" panel now colors on keeping cluster pace (green ≥ 2.4), not on
      closing a cold-start gap (was green ≥ 3.0).
- [x] **Streaming extract + freshest-incremental re-resolve** (branch
      `wip-streaming-extract`) — the snapshot download is piped STRAIGHT into the
      extract pipeline (`unpack_archive(impl Read)`), so the compressed archive
      never lands on disk and decode/land/scatter overlap the download (~470 GB
      decoded under a ~92 MB/s download → download-bound, ~20 min saved vs serial).
      After the full extracts, `discover::resolve_latest_incremental` re-HEADs peers
      for the **freshest** incremental (`base_slot == full.slot`) and streams that —
      dodging the discovery-incremental 404 (the moving target rolls away ~17 min
      later) AND landing replay near tip (+1.7–3.2 k slots of head-start). A rolled
      base is a typed `BaseRolled` hard-error (re-run). `docs/reports/2026-06-29-streaming-extract-fresh-incremental.md`.
- [x] **Leader schedule** from the manifest's frozen epoch stakes (matches the
      cluster; shreds sigverify).
- [x] **TVU substrate** — receive → prefilter → sigverify → FEC decode →
      shred window (turbine), verbatim agave ports (prefilter reproduces the
      reachable subset — see `lib/shred/src/prefilter.rs` header + audit §3.4).
- [x] **Incremental lattice bank hash** — per-slot bank hash from the accounts
      lattice + fees + real active `FeatureSet`, byte-identical to agave (beta.7
      then 4.1.1).
- [x] **Free vote oracle** — cluster-attested vs computed bank hash reconciled
      from replayed votes, no external RPC. Mismatch = fatal halt. (Coverage is
      not total — audit P0-1.)
- [x] **Fidelity validated** — 8398 consecutive matched slots, `mismatched=0`
      (2026-06-20 soak); re-validated 2026-06-27 over Jito on snapshot `429227083`.
- [x] **Vote-driven confirmation-gated fork choice** — slot-keyed
      `HeaviestSubtreeForkChoice` minus Tower; commit gate is a 52%
      `stake_voted_subtree` latch (replaces the exact-slot `(slot,hash)` tally
      that wedged mainnet). `lib/shred/src/fork_choice.rs`. (Counts raw
      execution-unverified votes — audit P0-2.)
- [x] **Resumable replay** — restart resumes from a lattice checkpoint in ~9 s
      (warm cache; clean-exit checkpoints only — audit P0-4).
- [x] **Dependency-level parallel replay** — per-slot conflict schedule lifts
      execute parallelism ~2× → ~3.5×.
- [x] **W1 — lattice once at freeze** (`driver.rs::mix_slot_delta`) — verbatim
      `calculate_delta_lt_hash` port; O(distinct accounts) not O(writes). `mismatched=0`.
- [x] **W2 — base read cache** (`lib/replay/src/read_cache.rs`) — agave
      `ReadOnlyAccountsCache` port (sharded, byte-budget, sampled-LRU evictor),
      invalidate-on-write. **88% hit; load fraction 87% → 22%; replay ~0.8 → ~3.45
      slots/s, above the 2.5/s tip.** `--read-cache-bytes`.
- [x] **W4 — continuous-dataflow unified scheduler** (`a96553d`, default-on;
      `lib/replay/src/scheduler.rs`) — a faithful port of agave's
      `unified-scheduler-logic` Fifo path at bm's entry granularity; replaced the
      level-barrier (BSP) executor. `REPLAY_SCHEDULER=bsp` keeps the old path for
      A/B. Byte-faithful (`mismatched=0`). **UNDER-delivered its target:** a live
      180,059-slot soak measures realized parallelism **2.40× of a 3.03× DAG
      ceiling** (0.79 realized), because commit was still serial on the feed thread
      (~51% of the realized-vs-ceiling gap) — since addressed by S2.
- [x] **Phase 0 throughput instrumentation** — `load_fraction`, `dag_ceiling`
      (true-DAG critical path), overlay hot/base + cache hit/miss/evict counters.
- [x] **Repair decoupling** — pool-scaled per-tick budget, request redundancy,
      probe-first discovery (steady-state only; bootstrap-phase repair was
      removed — `docs/design/continuous-spool-to-tip.md`).
- [x] **Jito ShredStream ingress** — `--ingress jito --jito-bind 127.0.0.1:8001`.
- [x] **fork-probe** — snapshot-free, replay-free fork-choice diagnostic.
- [x] **Metrics** — tokio-free Prometheus pull endpoint (`bm-metrics`).
- [x] **Branch consolidation** — fork choice + Jito ingress + fork-probe folded
      into `wip` (fast-forward), pushed to origin.
- [x] **agave 4.1.1 migration LANDED on `wip`** — builds clean, unit tests pass
      (`bm-replay` 58/58, window/FEC 11/11), ~20.5 h Jito cold-start soak held
      `lag=0` with `mismatched=0` across 178 k slots
      (`docs/reports/2026-07-09-agave-4.1-jito-soak.md`); whole stack built from
      the `BlockMachineHQ/agave` fork (`bm-4.1-shred-exports @ d0c32ce4`) via
      `[patch.crates-io]` — `docs/design/agave-4.1-migration.md`.
