//! Node-tier evidence comparison. The shipped slot-only parsers and
//! [`diff_sequences`] are diagnostics, NOT bank-transition parity evidence.
//! Polling can miss transitions, `slot replayed` is not processed selection,
//! and frozen-bank inventories cannot identify the selected/served bank.
//!
//! [`compare_strict_traces`] accepts a separate, strict NDJSON v1 contract:
//!
//! - Exactly one `begin`: `schema: 1`, `node: "bm" | "agave"`, `revision`
//!   (full lowercase Git SHA), `run_id` (unique process leg), `window_id`
//!   (shared logical input-window identity), `semantics:
//!   "commitment_bank_transitions"`, and `initial` containing exactly
//!   `processed` and `confirmed`, each `{ "slot": u64, "bank_hash": base58 }`.
//! - Zero or more `transition` rows: `run_id`, `seq` (starting at 1), `ts`
//!   (nonempty diagnostic timestamp), `commitment: "processed" | "confirmed"`,
//!   `slot`, `bank_hash`. A row means the commitment bank identity actually
//!   CHANGED, not that a bank froze, a vote crossed a threshold, or a subscriber
//!   was notified. Consecutive identical identities are invalid; returns and
//!   same-slot hash changes are preserved. Each commitment needs at least one
//!   transition for a non-vacuous comparison in this bounded slice.
//! - Exactly one final `end`: `run_id`, `seq` (next sequence number). Sequence
//!   numbers are global within the file, assigned at the source BEFORE any
//!   lossy transport. Emit `end` only after lossless capture/drain of the whole
//!   declared window. Every row, including `end`, must be newline-terminated.
//!   Unknown/missing fields, gaps, restarts and concatenated runs are refused.
//!
//! All records use `type` as their tag. Capture initial identities atomically
//! with starting event collection; use the same logical bounds on both nodes,
//! not timestamp clipping or a common-prefix search. Compare each commitment's
//! identities in source order (including its initial state), ignoring timestamps
//! and cross-commitment interleaving. Finalized is outside this strict slice.
//!
//! Capture wiring is NOT implemented here. For the pinned Agave reference,
//! `rpc/src/rpc.rs::bank` resolves processed through the commitment cache and
//! BankForks, confirmed through the optimistic bank pointer. Instrument actual
//! resolved identity changes at source mutations (not sampled RPC reads),
//! including fallback/replacement paths. In
//! `rpc/src/optimistically_confirmed_bank_tracker.rs`, optimistic-bank pointer
//! assignments are distinct from `notify_or_defer_confirmed_banks`' ancestor
//! notifications and raw `OptimisticallyConfirmed` notifications. bm likewise
//! needs actual processed/confirmed view changes with the selected/served bank
//! hash, not the replayed bank or a threshold's attested hash. Provenance and
//! lossless capture are producer assertions, not authenticated by this harness;
//! a pass proves only equality of the supplied, declared window.

use std::collections::BTreeMap;
use std::path::Path;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use solana_hash::Hash;

/// One commitment level tracked by the node tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Commitment {
    Processed,
    Confirmed,
    Finalized,
}

impl Commitment {
    pub fn key(&self) -> &'static str {
        match self {
            Commitment::Processed => "processed",
            Commitment::Confirmed => "confirmed",
            Commitment::Finalized => "finalized",
        }
    }
}

/// A diagnostic slot observation, without bank identity or selection evidence.
/// `ts` is the observing harness's timestamp (tolerated to differ between
/// nodes); ordering within the trace is what carries meaning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotTransition {
    pub ts: String,
    pub slot: u64,
}

/// Ordered diagnostic slot observations per legacy commitment label.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TransitionTrace {
    pub source: String,
    pub transitions: BTreeMap<String, Vec<SlotTransition>>,
}

impl TransitionTrace {
    pub fn commitment(&self, c: Commitment) -> &[SlotTransition] {
        self.transitions
            .get(c.key())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Build a single-sequence trace (one commitment filled): the shape
    /// bm's single-gate sequence takes when diffed against one reference
    /// level.
    pub fn single(source: &str, seq: Vec<SlotTransition>, c: Commitment) -> Self {
        TransitionTrace {
            source: source.to_string(),
            transitions: BTreeMap::from([(c.key().to_string(), seq)]),
        }
    }
}

/// Parse diagnostic poller samples, compacting only adjacent repeated slots.
/// Returns to earlier slots remain; unsampled transitions cannot be recovered.
/// Malformed rows and null observations are skipped, so this is not strict
/// evidence even when its output happens to match another diagnostic trace.
pub fn parse_poller_ndjson(path: &Path) -> std::io::Result<TransitionTrace> {
    let text = std::fs::read_to_string(path)?;
    let mut trace = TransitionTrace {
        source: path.to_string_lossy().into_owned(),
        transitions: BTreeMap::new(),
    };
    for key in [
        Commitment::Processed,
        Commitment::Confirmed,
        Commitment::Finalized,
    ] {
        trace.transitions.insert(key.key().to_string(), Vec::new());
    }
    for line in text.lines() {
        #[derive(Deserialize)]
        struct Row {
            ts: String,
            processed: Option<u64>,
            confirmed: Option<u64>,
            finalized: Option<u64>,
        }
        let Ok(row) = serde_json::from_str::<Row>(line) else {
            continue; // poller restart gaps / malformed rows are skipped
        };
        for (field, slot) in [
            ("processed", row.processed),
            ("confirmed", row.confirmed),
            ("finalized", row.finalized),
        ] {
            if let Some(slot) = slot
                && let Some(seq) = trace.transitions.get_mut(field)
                && seq.last().map(|last| last.slot) != Some(slot)
            {
                seq.push(SlotTransition {
                    ts: row.ts.clone(),
                    slot,
                });
            }
        }
    }
    Ok(trace)
}

/// Parse bm `slot replayed` INFO lines (`tracing` format: message then
/// `slot=N` field, timestamps optionally wrapped in ANSI escapes as `tee`
/// writes them). Every occurrence is preserved in log order; store reopens
/// can re-log a slot. This parser neither identifies nor validates run legs.
pub fn parse_bm_slot_replayed_log(text: &str) -> Vec<SlotTransition> {
    let mut out = Vec::new();
    for line in text.lines() {
        // Strip ANSI first: the tracing field separator (`slot=`) is
        // itself interrupted by color codes in `tee`d logs.
        let stripped = ansi_stripped(line);
        let Some(marker) = stripped.find("slot replayed") else {
            continue;
        };
        let after = &stripped[marker + "slot replayed".len()..];
        let Some(slot_field) = after.find("slot=") else {
            continue;
        };
        let digits: String = after[slot_field + "slot=".len()..]
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .collect();
        let Ok(slot) = digits.parse::<u64>() else {
            continue;
        };
        let ts = stripped
            .find(|c: char| c.is_ascii_digit())
            .map(|i| {
                stripped[i..]
                    .split_whitespace()
                    .next()
                    .unwrap_or_default()
                    .to_string()
            })
            .unwrap_or_default();
        out.push(SlotTransition { ts, slot });
    }
    out
}

/// Parse historical diagnostic labels, NOT actual commitment-bank transitions.
/// The legacy `processed` label holds `slot replayed` events, not the selected
/// processed bank; `confirmed` and `finalized` hold slot notifications, not
/// necessarily served-bank changes. Missing classes leave empty sequences.
pub fn parse_bm_commitments_log(source: &str, text: &str) -> TransitionTrace {
    fn marker_seq(text: &str, marker: &str) -> Vec<SlotTransition> {
        let mut out = Vec::new();
        for line in text.lines() {
            let stripped = ansi_stripped(line);
            let Some(at) = stripped.find(marker) else {
                continue;
            };
            let after = &stripped[at + marker.len()..];
            let Some(slot_field) = after.find("slot=") else {
                continue;
            };
            let digits: String = after[slot_field + "slot=".len()..]
                .chars()
                .take_while(|c| c.is_ascii_digit())
                .collect();
            let Ok(slot) = digits.parse::<u64>() else {
                continue;
            };
            let ts = stripped
                .find(|c: char| c.is_ascii_digit())
                .map(|i| {
                    stripped[i..]
                        .split_whitespace()
                        .next()
                        .unwrap_or_default()
                        .to_string()
                })
                .unwrap_or_default();
            out.push(SlotTransition { ts, slot });
        }
        out
    }
    TransitionTrace {
        source: source.to_string(),
        transitions: BTreeMap::from([
            (
                Commitment::Processed.key().to_string(),
                marker_seq(text, "slot replayed"),
            ),
            (
                Commitment::Confirmed.key().to_string(),
                marker_seq(text, "cluster optimistically confirmed"),
            ),
            (
                Commitment::Finalized.key().to_string(),
                marker_seq(text, "cluster finalized"),
            ),
        ]),
    }
}

/// Strip ANSI CSI/escape sequences (log files piped through `tee` keep
/// the subscriber's color codes).
fn ansi_stripped(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            // Skip CSI ... final byte (0x40-0x7e) and two-byte escapes.
            match chars.next() {
                Some('[') => {
                    for f in chars.by_ref() {
                        if ('\u{40}'..='\u{7e}').contains(&f) {
                            break;
                        }
                    }
                }
                Some(_) => {}
                None => break,
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// One frozen bank observed on the reference Agave.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenBank {
    pub ts: String,
    pub slot: u64,
    pub hash: Hash,
}

/// Parse `bank frozen: {slot} hash: {hash} ...` INFO lines from a reference
/// Agave log. Duplicate appearances (replays after restart legs) are
/// preserved in order — freeze order is part of the evidence.
pub fn parse_bank_frozen_log(text: &str) -> Vec<FrozenBank> {
    let mut out = Vec::new();
    for line in text.lines() {
        let Some(marker) = line.find("bank frozen: ") else {
            continue;
        };
        let rest = &line[marker + "bank frozen: ".len()..];
        let Some((slot, rest)) = rest.split_once(" hash: ") else {
            continue;
        };
        let Ok(slot) = slot.parse::<u64>() else {
            continue;
        };
        let hash_str: String = rest.chars().take_while(|c| !c.is_whitespace()).collect();
        let Ok(hash) = Hash::from_str(&hash_str) else {
            continue;
        };
        let ts = line
            .find(|c: char| c.is_ascii_digit())
            .map(|i| {
                line[i..]
                    .split_whitespace()
                    .next()
                    .unwrap_or_default()
                    .to_string()
            })
            .unwrap_or_default();
        out.push(FrozenBank { ts, slot, hash });
    }
    out
}

/// Result of comparing two slot-transition sequences.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SequenceDiff {
    pub a_source: String,
    pub b_source: String,
    pub commitment: Commitment,
    /// Length of the identical prefix (in transitions).
    pub common_prefix: usize,
    pub a_divergence: Option<SlotTransition>,
    pub b_divergence: Option<SlotTransition>,
    /// Slots present in only one sequence after the common prefix
    /// (`missing_from_b` = seen in A but never in B).
    pub missing_from_b: Vec<u64>,
    pub missing_from_a: Vec<u64>,
}

/// Compare two diagnostic slot sequences. Equality (including empty equality)
/// is not strict bank-transition parity; use [`compare_strict_traces`] for that.
pub fn diff_sequences(
    a: &TransitionTrace,
    b: &TransitionTrace,
    commitment: Commitment,
) -> SequenceDiff {
    let sa = a.commitment(commitment);
    let sb = b.commitment(commitment);
    let mut common = 0;
    while common < sa.len() && common < sb.len() && sa[common].slot == sb[common].slot {
        common += 1;
    }
    let in_a: std::collections::HashSet<u64> = sa.iter().map(|t| t.slot).collect();
    let in_b: std::collections::HashSet<u64> = sb.iter().map(|t| t.slot).collect();
    SequenceDiff {
        a_source: a.source.clone(),
        b_source: b.source.clone(),
        commitment,
        common_prefix: common,
        a_divergence: sa.get(common).cloned(),
        b_divergence: sb.get(common).cloned(),
        missing_from_b: sa[common.min(sa.len())..]
            .iter()
            .map(|t| t.slot)
            .filter(|s| !in_b.contains(s))
            .collect(),
        missing_from_a: sb[common.min(sb.len())..]
            .iter()
            .map(|t| t.slot)
            .filter(|s| !in_a.contains(s))
            .collect(),
    }
}

/// A supplied bank hash, never a blockhash, Merkle root, or inferred default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BankIdentity {
    pub slot: u64,
    pub bank_hash: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct TraceProvenance {
    pub node: String,
    pub revision: String,
    pub run_id: String,
    pub window_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InitialBanks {
    processed: BankIdentity,
    confirmed: BankIdentity,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum StrictRecord {
    Begin {
        schema: u64,
        node: String,
        revision: String,
        run_id: String,
        window_id: String,
        semantics: String,
        initial: InitialBanks,
    },
    Transition {
        run_id: String,
        seq: u64,
        ts: String,
        commitment: String,
        slot: u64,
        bank_hash: String,
    },
    End {
        run_id: String,
        seq: u64,
    },
}

struct StrictTrace {
    provenance: TraceProvenance,
    states: BTreeMap<String, Vec<BankIdentity>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TraceStatus {
    Pass,
    Fail,
    Incomplete,
}

impl TraceStatus {
    pub fn exit_code(self) -> i32 {
        match self {
            Self::Pass => 0,
            Self::Fail => 1,
            Self::Incomplete => 2,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct BankSequenceDiff {
    pub status: TraceStatus,
    pub bm_states: usize,
    pub reference_states: usize,
    /// Identical states before divergence, INCLUDING the initial bank.
    pub common_prefix: usize,
    pub bm_divergence: Option<BankIdentity>,
    pub reference_divergence: Option<BankIdentity>,
}

#[derive(Debug, Serialize)]
pub struct StrictTraceReport {
    pub mode: &'static str,
    pub status: TraceStatus,
    pub bm_source: String,
    pub reference_source: String,
    pub expected_reference_revision: String,
    pub bm_provenance: Option<TraceProvenance>,
    pub reference_provenance: Option<TraceProvenance>,
    pub issues: Vec<String>,
    pub diffs: BTreeMap<String, BankSequenceDiff>,
}

fn is_revision(revision: &str) -> bool {
    revision.len() == 40
        && revision
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn parse_strict_trace(text: &str, expected_node: &str) -> Result<StrictTrace, String> {
    if text.is_empty() || !text.ends_with('\n') {
        return Err("empty or truncated evidence: every record needs a terminating newline".into());
    }
    let mut lines = text.lines().enumerate();
    let parse = |(index, line): (usize, &str)| {
        serde_json::from_str::<StrictRecord>(line)
            .map_err(|err| format!("line {}: {err}", index + 1))
    };
    let StrictRecord::Begin {
        schema,
        node,
        revision,
        run_id,
        window_id,
        semantics,
        initial,
    } = parse(lines.next().expect("nonempty text"))?
    else {
        return Err("line 1: missing begin record".into());
    };
    if schema != 1 || semantics != "commitment_bank_transitions" {
        return Err("unsupported schema/semantics: require v1 commitment_bank_transitions".into());
    }
    if node != expected_node || !is_revision(&revision) {
        return Err(format!(
            "require node={expected_node} and a full lowercase Git revision"
        ));
    }
    if run_id.trim().is_empty() || window_id.trim().is_empty() {
        return Err("run_id and window_id must be nonempty".into());
    }
    let mut trace = StrictTrace {
        provenance: TraceProvenance {
            node,
            revision,
            run_id,
            window_id,
        },
        states: BTreeMap::from([
            ("processed".into(), vec![initial.processed]),
            ("confirmed".into(), vec![initial.confirmed]),
        ]),
    };
    let mut next_seq = 1;
    let mut ended = false;
    for (index, line) in lines {
        if ended {
            return Err(format!(
                "line {}: evidence after end (possibly concatenated runs)",
                index + 1
            ));
        }
        let record = parse((index, line))?;
        let (StrictRecord::Transition { run_id, seq, .. } | StrictRecord::End { run_id, seq }) =
            &record
        else {
            return Err(format!(
                "line {}: restart/begin inside a capture",
                index + 1
            ));
        };
        if run_id != &trace.provenance.run_id || *seq != next_seq {
            return Err(format!(
                "line {}: run/sequence discontinuity; expected seq {next_seq} in {}",
                index + 1,
                trace.provenance.run_id
            ));
        }
        match record {
            StrictRecord::Transition {
                ts,
                commitment,
                slot,
                bank_hash,
                ..
            } => {
                if ts.trim().is_empty() {
                    return Err(format!("line {}: empty transition timestamp", index + 1));
                }
                let states = trace.states.get_mut(&commitment).ok_or_else(|| {
                    format!("line {}: unsupported commitment {commitment}", index + 1)
                })?;
                let bank = BankIdentity { slot, bank_hash };
                if states.last() == Some(&bank) {
                    return Err(format!(
                        "line {}: repeated bank is not a commitment transition",
                        index + 1
                    ));
                }
                states.push(bank);
                next_seq += 1;
            }
            StrictRecord::End { .. } => ended = true,
            StrictRecord::Begin { .. } => unreachable!(),
        }
    }
    if !ended {
        return Err("missing end record: capture is not declared complete".into());
    }
    for (commitment, states) in &trace.states {
        if states.len() < 2 {
            return Err(format!(
                "no {commitment} transitions: empty evidence cannot pass"
            ));
        }
        for (index, bank) in states.iter().enumerate() {
            if !Hash::from_str(&bank.bank_hash).is_ok_and(|hash| hash.to_string() == bank.bank_hash)
            {
                return Err(format!(
                    "{commitment} state {index}: invalid canonical base58 bank_hash"
                ));
            }
        }
    }
    Ok(trace)
}

/// Compare one declared complete processed/confirmed window from each node.
/// Invalid evidence/provenance takes precedence over divergence: it is
/// `incomplete`, never a pass or an attributed runtime parity failure.
pub fn compare_strict_traces(
    bm_source: &str,
    bm_text: &str,
    reference_source: &str,
    reference_text: &str,
    expected_reference_revision: &str,
) -> StrictTraceReport {
    let bm = parse_strict_trace(bm_text, "bm");
    let reference = parse_strict_trace(reference_text, "agave");
    let mut report = StrictTraceReport {
        mode: "strict_processed_confirmed",
        status: TraceStatus::Incomplete,
        bm_source: bm_source.into(),
        reference_source: reference_source.into(),
        expected_reference_revision: expected_reference_revision.into(),
        bm_provenance: bm.as_ref().ok().map(|t| t.provenance.clone()),
        reference_provenance: reference.as_ref().ok().map(|t| t.provenance.clone()),
        issues: Vec::new(),
        diffs: BTreeMap::new(),
    };
    for (source, result) in [(bm_source, &bm), (reference_source, &reference)] {
        if let Err(issue) = result {
            report.issues.push(format!("{source}: {issue}"));
        }
    }
    if !is_revision(expected_reference_revision) {
        report
            .issues
            .push("expected reference revision must be a full lowercase Git SHA".into());
    }
    if let Ok(reference) = &reference
        && reference.provenance.revision != expected_reference_revision
    {
        report
            .issues
            .push("reference revision does not match expected revision".into());
    }
    if let (Ok(bm), Ok(reference)) = (&bm, &reference)
        && bm.provenance.window_id != reference.provenance.window_id
    {
        report.issues.push(
            "window_id mismatch: captures do not declare the same logical input window".into(),
        );
    }
    if !report.issues.is_empty() {
        return report;
    }
    let (bm, reference) = (bm.unwrap(), reference.unwrap());
    report.status = TraceStatus::Pass;
    for (commitment, a) in &bm.states {
        let b = &reference.states[commitment];
        let common_prefix = a.iter().zip(b).take_while(|(a, b)| a == b).count();
        let status = if common_prefix == a.len() && common_prefix == b.len() {
            TraceStatus::Pass
        } else {
            report.status = TraceStatus::Fail;
            TraceStatus::Fail
        };
        report.diffs.insert(
            commitment.clone(),
            BankSequenceDiff {
                status,
                bm_states: a.len(),
                reference_states: b.len(),
                common_prefix,
                bm_divergence: a.get(common_prefix).cloned(),
                reference_divergence: b.get(common_prefix).cloned(),
            },
        );
    }
    report
}
