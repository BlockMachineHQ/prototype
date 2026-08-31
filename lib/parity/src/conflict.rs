//! Variant- and proof-size-aware classification of shred-version conflicts
//! in the Phase 0 passive captures.
//!
//! The pre-classification cut keyed conflict candidates on `(slot, shred
//! index)` and counted every digest mismatch as an event, which the live A1
//! corpus showed is dominated by repair fan-out returning different bytes
//! per peer. This module re-keys on Agave's own shred identity
//! `ShredId(slot, index, ShredType)` and classifies each distinct
//! conflicting payload:
//!
//! - `data_conflict` — two distinct payloads for one data-shred `ShredId`:
//!   a genuine duplicate-slot block-version candidate (merkle root and
//!   parent on the event line discriminate the versions);
//! - `code_same_fec` — two distinct payloads for one coding-shred `ShredId`
//!   within the same erasure set (`fec_set_index`): still a candidate, but
//!   coding shreds are re-encodable, so weaker evidence than data;
//! - `code_recomposed` — coding shreds whose `fec_set_index` differs from
//!   the first-seen payload for the identity: the repair fan-out /
//!   differently-composed FEC-set artifact class, not duplicate-version
//!   evidence.
//!
//! Fan-out repeats of an already-recorded payload digest are deduplicated
//! (one event per distinct `(ShredId, payload digest)`), and per-slot
//! rollups join the conflict evidence with the cluster's own
//! `DuplicateShred` proofs (count, distinct provers, chunk bytes — the
//! proof-size signal). Digests are 64-bit and probabilistic, as everywhere
//! in the carving tooling: counting evidence, not byte-identity proof.
//!
//! Intake is byte-compatible with the runtime: datagrams are sliced to the
//! canonical shred payload before parsing (see [`parse_wire_shred`]), so
//! trailing repair nonces or forwarder padding never reach the digest.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::io::{BufWriter, Write};
use std::path::Path;

use bm_carve::{Stream, for_each_udp_packet};
use serde::{Deserialize, Serialize};

use crate::gossip_decode::{DuplicateShredRecord, decode_gossip_packet_detail, extract_records};
use solana_ledger::shred::{Shred, ShredId, ShredType};
use solana_pubkey::Pubkey;

/// Canonical merkle shred payload sizes from the pinned Agave wire layout
/// (`ledger/src/shred/wire.rs::get_shred_size`, const-asserted 1203/1228 at
/// `3e51643`). Runtime intake (`layout::get_shred` /
/// `get_shred_and_repair_nonce` in bm's decode/repair) slices each datagram
/// to its canonical shred before parsing: trailing bytes — the repair
/// nonce, forwarder padding — are not part of the shred and must not reach
/// the digest (the A1 captures carry canonical shreds plus trailing bytes
/// on both streams; exact-size parse alone rejects 100% of turbine
/// datagrams).
const DATA_SHRED_PAYLOAD: usize = 1203;
const CODE_SHRED_PAYLOAD: usize = 1228;

/// Intake-compatible shred parse: exact-size first, then canonical slices
/// for longer datagrams. Deterministic outcome (the variant byte at the
/// shred head rejects a wrong-sized slice), matching the pinned
/// `get_shred_size` slicing.
pub fn parse_wire_shred(payload: &[u8]) -> Option<Shred> {
    if let Ok(shred) = Shred::new_from_serialized_shred(payload.to_vec()) {
        return Some(shred);
    }
    for len in [DATA_SHRED_PAYLOAD, CODE_SHRED_PAYLOAD] {
        if len < payload.len()
            && let Ok(shred) = Shred::new_from_serialized_shred(payload[..len].to_vec())
        {
            return Some(shred);
        }
    }
    None
}

/// Upper bound on retained `(ShredId, digest)` dedup entries. Real corpora
/// stay well under this; past the cap, deduplication degrades and events
/// are flagged `uncapped` instead of growing memory without bound.
pub const ALT_DIGEST_CAP: usize = 16_000_000;

/// Coarse conflict classification for one conflicting payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictClass {
    /// Two distinct data-shred payloads for one `ShredId`.
    DataConflict,
    /// Coding shreds of the same identity and erasure set.
    CodeSameFec,
    /// Coding shreds of the same identity but different erasure set —
    /// the repair fan-out / FEC recomposition artifact class.
    CodeRecomposed,
    /// Recorded past the dedup cap; classification is unreliable.
    Uncapped,
}

/// One deduplicated conflicting-payload event: a payload digest never seen
/// before for its `ShredId`.
#[derive(Debug, Clone, Serialize)]
pub struct ShredVersionConflict {
    pub ts_us: u64,
    pub slot: u64,
    pub shred_index: u32,
    pub shred_type: &'static str,
    pub stream: Stream,
    pub src: String,
    /// 64-bit payload digest, hex.
    pub digest: String,
    pub payload_len: usize,
    pub fec_set_index: u32,
    pub version: u16,
    /// Chained merkle root of this payload's version, when parseable.
    pub merkle_root: Option<String>,
    /// Parent slot carried by a data shred, when parseable.
    pub parent: Option<u64>,
    pub class: ConflictClass,
}

/// Per-slot rollup: the unit for offline joins between capture conflicts
/// and cluster `DuplicateShred` proofs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlotConflictSummary {
    pub slot: u64,
    pub data_conflict_keys: u32,
    pub code_conflict_keys: u32,
    /// Identities with exactly two distinct payload versions (first +
    /// one alternate): the clean conflict shape.
    pub data_two_version_keys: u32,
    pub data_many_version_keys: u32,
    pub code_two_version_keys: u32,
    pub code_many_version_keys: u32,
    /// Deduplicated conflict events hitting this slot.
    pub conflict_events: u64,
    /// Cluster-disseminated duplicate-shred proofs for this slot.
    pub dup_proofs: u32,
    pub dup_proof_distinct_from: usize,
    pub dup_proof_chunk_bytes: u64,
    pub dup_proof_max_chunks: u32,
    /// Data-conflict keys corroborated by at least one proof.
    pub proof_backed: bool,
}

/// Per-file decode and classification counters (the `summary.ndjson` row).
#[derive(Debug, Clone, Default, Serialize)]
pub struct ConflictCounters {
    pub packets: u64,
    /// Packets sent BY the capture host (when `--host-ip` is given): the
    /// host's own outbound gossip/repair traffic, excluded from mining.
    pub host_outbound: u64,
    pub min_ts_us: Option<u64>,
    pub max_ts_us: Option<u64>,
    pub gossip_packets: u64,
    pub gossip_decoded: u64,
    /// Gossip packets that failed decode/validation.
    pub gossip_decode_failed: u64,
    /// Valid gossip packets that are not push/pull (pings, prunes, pull
    /// requests) — previously overcounted as failures.
    pub gossip_non_push_pull: u64,
    /// Inbound packets on the gossip port that failed gossip decode but
    /// parse as shreds — a shred feed misdirected to the gossip port (the
    /// A1 capture's F1 stream; fed to conflict mining).
    pub misdirected_shreds: u64,
    pub votes: u64,
    pub dup_shreds: u64,
    pub shred_packets: u64,
    /// Shreds parsed from the turbine stream (udp/8001).
    pub turbine_shreds: u64,
    /// Shreds parsed from the repair stream (udp/9001) — repair responses.
    pub repair_shreds: u64,
    /// Turbine-stream packets that failed shred parse.
    pub shred_parse_failed: u64,
    /// Repair-stream packets that failed shred parse (repair protocol
    /// traffic: requests/acks — previously overcounted as failures).
    pub repair_non_shred: u64,
    /// Deduplicated conflicting-payload events.
    pub conflict_events: u64,
    pub conflict_keys_data: u32,
    pub conflict_keys_code: u32,
    pub conflict_slots: u32,
    pub dup_proof_slots: u32,
    pub proof_backed_data_conflict_slots: u32,
    /// Events recorded past the dedup cap.
    pub alt_digests_capped: u64,
}

#[derive(Debug, Default)]
struct FirstMeta {
    digest: u64,
    fec_set_index: u32,
}

#[derive(Debug, Default)]
struct SlotAgg {
    data_keys: u32,
    code_keys: u32,
    events: u64,
    dup_proofs: u32,
    dup_proof_froms: HashSet<Pubkey>,
    dup_proof_chunk_bytes: u64,
    dup_proof_max_chunks: u32,
    data_two_version_keys: u32,
    data_many_version_keys: u32,
    code_two_version_keys: u32,
    code_many_version_keys: u32,
}

/// Streaming classifier over parsed shreds and duplicate-shred proofs.
/// The `counters` field is owned here so packet-level accounting (which the
/// decode driver observes) and conflict accounting (which the classifier
/// observes) land in one summary row.
pub struct ConflictClassifier {
    /// Packet-level counters mutated by the decode driver.
    pub counters: ConflictCounters,
    first: HashMap<ShredId, FirstMeta>,
    alt_digests: HashSet<(ShredId, u64)>,
    key_alts: HashMap<ShredId, u32>,
    slot_agg: HashMap<u64, SlotAgg>,
    alt_cap: usize,
}

impl Default for ConflictClassifier {
    fn default() -> Self {
        Self::new(ALT_DIGEST_CAP)
    }
}

impl ConflictClassifier {
    pub fn new(alt_cap: usize) -> Self {
        Self {
            counters: ConflictCounters::default(),
            first: HashMap::new(),
            alt_digests: HashSet::new(),
            key_alts: HashMap::new(),
            slot_agg: HashMap::new(),
            alt_cap,
        }
    }

    /// Feed one parsed shred. Returns `Some(event)` when its payload digest
    /// differs from every previously recorded digest for its `ShredId` and
    /// has not been recorded before (fan-out repeats of a recorded
    /// alternate are deduplicated).
    pub fn on_shred(
        &mut self,
        shred: &Shred,
        stream: Stream,
        src: [u8; 4],
        ts_us: u64,
    ) -> Option<ShredVersionConflict> {
        let id = shred.id();
        let payload = shred.payload();
        let mut hasher = DefaultHasher::new();
        payload.hash(&mut hasher);
        let digest = hasher.finish();
        let meta = self.first.entry(id).or_insert(FirstMeta {
            digest,
            fec_set_index: shred.fec_set_index(),
        });
        if meta.digest == digest {
            return None; // same version (retransmission)
        }
        let mut class = if shred.is_data() {
            ConflictClass::DataConflict
        } else if shred.fec_set_index() != meta.fec_set_index {
            ConflictClass::CodeRecomposed
        } else {
            ConflictClass::CodeSameFec
        };
        if self.alt_digests.len() >= self.alt_cap {
            class = ConflictClass::Uncapped;
            self.counters.alt_digests_capped += 1;
        } else if !self.alt_digests.insert((id, digest)) {
            return None; // alternate version already recorded
        }
        let alts = self.key_alts.entry(id).and_modify(|c| *c += 1).or_insert(1);
        let is_new_key = *alts == 1;
        let agg = self.slot_agg.entry(id.slot()).or_default();
        agg.events += 1;
        if is_new_key {
            if matches!(id.shred_type(), ShredType::Data) {
                agg.data_keys += 1;
            } else {
                agg.code_keys += 1;
            }
        }
        Some(ShredVersionConflict {
            ts_us,
            slot: id.slot(),
            shred_index: id.index(),
            shred_type: if shred.is_data() { "data" } else { "code" },
            stream,
            src: format!("{}.{}.{}.{}", src[0], src[1], src[2], src[3]),
            digest: format!("{digest:016x}"),
            payload_len: payload.len(),
            fec_set_index: shred.fec_set_index(),
            version: shred.version(),
            merkle_root: shred.merkle_root().ok().map(|h| h.to_string()),
            parent: if shred.is_data() {
                shred.parent().ok()
            } else {
                None
            },
            class,
        })
    }

    /// Feed one cluster-disseminated duplicate-shred proof.
    pub fn on_dup_proof(&mut self, rec: &DuplicateShredRecord) {
        let agg = self.slot_agg.entry(rec.slot).or_default();
        agg.dup_proofs += 1;
        agg.dup_proof_froms.insert(rec.from);
        agg.dup_proof_chunk_bytes += rec.chunk.len() as u64;
        agg.dup_proof_max_chunks = agg.dup_proof_max_chunks.max(rec.num_chunks);
    }

    /// Finalize: fold per-identity version counts, produce per-slot
    /// summaries in slot order, and complete the scalar counters.
    pub fn finish(mut self) -> (Vec<SlotConflictSummary>, ConflictCounters) {
        for (id, alts) in &self.key_alts {
            let two = *alts == 1;
            let agg = self
                .slot_agg
                .get_mut(&id.slot())
                .expect("key with alternates has a slot aggregate");
            let is_data = matches!(id.shred_type(), ShredType::Data);
            match (is_data, two) {
                (true, true) => agg.data_two_version_keys += 1,
                (true, false) => agg.data_many_version_keys += 1,
                (false, true) => agg.code_two_version_keys += 1,
                (false, false) => agg.code_many_version_keys += 1,
            }
        }
        let mut slots: Vec<u64> = self.slot_agg.keys().copied().collect();
        slots.sort_unstable();
        let mut summaries = Vec::with_capacity(slots.len());
        for slot in slots {
            let agg = self.slot_agg.remove(&slot).expect("key present");
            self.counters.conflict_events += agg.events;
            self.counters.conflict_keys_data += agg.data_keys;
            self.counters.conflict_keys_code += agg.code_keys;
            if agg.dup_proofs > 0 {
                self.counters.dup_proof_slots += 1;
            }
            let proof_backed = agg.data_keys > 0 && agg.dup_proofs > 0;
            if proof_backed {
                self.counters.proof_backed_data_conflict_slots += 1;
            }
            summaries.push(SlotConflictSummary {
                slot,
                data_conflict_keys: agg.data_keys,
                code_conflict_keys: agg.code_keys,
                data_two_version_keys: agg.data_two_version_keys,
                data_many_version_keys: agg.data_many_version_keys,
                code_two_version_keys: agg.code_two_version_keys,
                code_many_version_keys: agg.code_many_version_keys,
                conflict_events: agg.events,
                dup_proofs: agg.dup_proofs,
                dup_proof_distinct_from: agg.dup_proof_froms.len(),
                dup_proof_chunk_bytes: agg.dup_proof_chunk_bytes,
                dup_proof_max_chunks: agg.dup_proof_max_chunks,
                proof_backed,
            });
        }
        self.counters.conflict_slots = summaries.len() as u32;
        (summaries, self.counters)
    }
}

/// Decode one capture file end to end: gossip votes and duplicate-shred
/// proofs stream to `{stem}.votes.ndjson` / `{stem}.dup_shreds.ndjson`,
/// deduplicated conflict events to `{stem}.shred_conflicts.ndjson`, and the
/// per-slot rollup to `{stem}.conflict_slots.ndjson`, all under `out_dir`.
pub fn decode_capture(
    file: &Path,
    out_dir: &Path,
) -> Result<ConflictCounters, Box<dyn std::error::Error>> {
    decode_capture_opts(file, out_dir, &DecodeOptions::default())
}

/// Direction-aware decode options.
///
/// Interface captures on `any` see both directions, and port-based stream
/// classification alone misreads them: peers' gossip ports are commonly
/// udp/8001, so the capture host's OUTBOUND gossip to peers looks like
/// inbound turbine shreds (the 2026-08-31 A1 capture's "turbine" stream
/// was exactly that), and a shred feed misdirected to the gossip port
/// looks like failed gossip. With `host` set, packets sourced from the
/// host are counted as `host_outbound` and skipped; everything else is
/// inbound and classified by destination port.
#[derive(Debug, Clone, Default)]
pub struct DecodeOptions {
    /// Capture host's IPv4 address.
    pub host: Option<[u8; 4]>,
}

pub fn decode_capture_opts(
    file: &Path,
    out_dir: &Path,
    opts: &DecodeOptions,
) -> Result<ConflictCounters, Box<dyn std::error::Error>> {
    let stem = file
        .file_name()
        .map(|n| n.to_string_lossy().trim_end_matches(".pcap").to_string())
        .unwrap_or_else(|| "capture".into());
    let votes_f = BufWriter::new(std::fs::File::create(
        out_dir.join(format!("{stem}.votes.ndjson")),
    )?);
    let dups_f = BufWriter::new(std::fs::File::create(
        out_dir.join(format!("{stem}.dup_shreds.ndjson")),
    )?);
    let conflicts_f = BufWriter::new(std::fs::File::create(
        out_dir.join(format!("{stem}.shred_conflicts.ndjson")),
    )?);
    let slots_f = BufWriter::new(std::fs::File::create(
        out_dir.join(format!("{stem}.conflict_slots.ndjson")),
    )?);
    let (mut votes_f, mut dups_f, mut conflicts_f, mut slots_f) =
        (votes_f, dups_f, conflicts_f, slots_f);

    let mut classifier = ConflictClassifier::default();

    for_each_udp_packet(file, |p| {
        let c = &mut classifier.counters;
        c.packets += 1;
        c.min_ts_us = Some(c.min_ts_us.map_or(p.ts_us, |m| m.min(p.ts_us)));
        c.max_ts_us = Some(c.max_ts_us.map_or(p.ts_us, |m| m.max(p.ts_us)));
        // Direction-aware: the host's own outbound traffic is excluded, and
        // inbound traffic is classified by DESTINATION port — peers' gossip
        // commonly sources from udp/8001, which the symmetric port
        // heuristic would misread as turbine shreds.
        let stream = if let Some(host) = opts.host {
            if p.src == host {
                c.host_outbound += 1;
                return;
            }
            match p.dst_port {
                8001 => Stream::Shred,
                9001 => Stream::Repair,
                8002 => Stream::Gossip,
                _ => Stream::Other,
            }
        } else {
            p.stream
        };
        match stream {
            Stream::Gossip => {
                c.gossip_packets += 1;
                match decode_gossip_packet_detail(&p.payload) {
                    crate::gossip_decode::DecodedGossip::Values(values) => {
                        c.gossip_decoded += 1;
                        let (votes, dups) = extract_records(&values);
                        for v in votes {
                            let root = v
                                .root
                                .map(|r| serde_json::json!(r))
                                .unwrap_or(serde_json::json!(null));
                            let line = serde_json::json!({
                                "ts_us": p.ts_us,
                                "from": v.from.to_string(),
                                "vote_account": v.vote_account.to_string(),
                                "slot": v.slot,
                                "hash": v.hash.to_string(),
                                "root": root,
                                "wallclock": v.wallclock,
                            });
                            writeln!(votes_f, "{line}").ok();
                            c.votes += 1;
                        }
                        for d in &dups {
                            let line = serde_json::json!({
                                "ts_us": p.ts_us,
                                "from": d.from.to_string(),
                                "wallclock": d.wallclock,
                                "slot": d.slot,
                                "shred_index": d.shred_index,
                                "shred_type": d.shred_type,
                                "num_chunks": d.num_chunks,
                                "chunk_index": d.chunk_index,
                                "chunk_len": d.chunk.len(),
                            });
                            writeln!(dups_f, "{line}").ok();
                            c.dup_shreds += 1;
                        }
                        for d in &dups {
                            classifier.on_dup_proof(d);
                        }
                    }
                    crate::gossip_decode::DecodedGossip::NonPushPull => {
                        c.gossip_non_push_pull += 1;
                    }
                    crate::gossip_decode::DecodedGossip::Invalid => {
                        // A shred misdirected to the gossip port parses as
                        // one; mine it and count it as what it is.
                        if let Some(shred) = parse_wire_shred(&p.payload) {
                            c.misdirected_shreds += 1;
                            if let Some(event) =
                                classifier.on_shred(&shred, p.stream, p.src, p.ts_us)
                            {
                                let line = serde_json::to_value(&event).expect("event serializes");
                                writeln!(conflicts_f, "{line}").ok();
                            }
                        } else {
                            c.gossip_decode_failed += 1;
                        }
                    }
                }
            }
            Stream::Shred | Stream::Repair => {
                c.shred_packets += 1;
                let Some(shred) = parse_wire_shred(&p.payload) else {
                    if p.stream == Stream::Shred {
                        c.shred_parse_failed += 1;
                    } else {
                        c.repair_non_shred += 1;
                    }
                    return;
                };
                match p.stream {
                    Stream::Shred => c.turbine_shreds += 1,
                    Stream::Repair => c.repair_shreds += 1,
                    _ => unreachable!(),
                }
                if let Some(event) = classifier.on_shred(&shred, p.stream, p.src, p.ts_us) {
                    let line = serde_json::to_value(&event).expect("event serializes");
                    writeln!(conflicts_f, "{line}").ok();
                }
            }
            Stream::Other => {}
        }
    })?;
    votes_f.flush().ok();
    dups_f.flush().ok();
    conflicts_f.flush().ok();

    let (summaries, counters) = classifier.finish();
    for s in &summaries {
        let line = serde_json::to_value(s).expect("summary serializes");
        writeln!(slots_f, "{line}").ok();
    }
    slots_f.flush().ok();
    Ok(counters)
}
