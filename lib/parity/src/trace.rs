//! Node-tier trace normalization and comparison for the Phase 0
//! differential oracle.
//!
//! The node tier compares *transition sequences*, not wall-clock timing:
//! `bm processed (slot, hash) sequence == reference Agave processed
//! sequence` (and likewise for confirmed), with arrival timing explicitly
//! tolerated to differ (docs/design/agave-observer-bank-parity.md,
//! "Parity contract").
//!
//! Inputs understood today:
//!
//! - the sahil observer slot-transition poller (`slot_transitions.ndjson`:
//!   `{"ts", "processed", "confirmed", "finalized"}` at ~250 ms cadence,
//!   written by `~/observer/poll.sh` on the reference host); and
//! - the reference Agave `bank frozen: {slot} hash: {hash} ...` INFO lines
//!   (pinned-source `runtime/src/bank.rs`), giving the frozen-bank
//!   `(slot, bank hash)` inventory with freeze order.
//!
//! bm-side transition traces plug in through the same
//! [`TransitionTrace`] type once the observer-bank runtime publishes them
//! (Phases 3-5); until then [`parse_bm_slot_replayed_log`] extracts the
//! current single-fork 52%-gate sequence from bm's `slot replayed` INFO
//! lines (emitted at `lib/replay/src/feed.rs` after a slot's single
//! irreversible commit), and the comparator's reference-side baseline diff
//! documents the current 52%-gate semantics against the reference profile.
//! bm's sequence carries no commitment of its own: the matched-window CLI
//! diffs it against each reference level separately, with the processed
//! and confirmed diffs being the Phase 3-5 parity targets.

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

/// A slot transition: the first observation of `slot` at `commitment`.
/// `ts` is the observing harness's timestamp (tolerated to differ between
/// nodes); ordering within the trace is what carries meaning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotTransition {
    pub ts: String,
    pub slot: u64,
}

/// Ordered first-seen slot sequence per commitment.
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

/// Parse one poller ndjson file into a [`TransitionTrace`]: per commitment,
/// the ordered sequence of distinct slots (a slot appears once, at its first
/// observation; gap-fills from catch-up replay therefore appear in slot
/// order, which is the intended node-tier semantics).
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
/// can legitimately re-log a slot, and the comparator's common-prefix
/// semantics handle it.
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

/// Parse bm's full commitment trace from one log: `slot replayed` INFO
/// lines are the processed/committed sequence, `cluster optimistically
/// confirmed` lines the exact-hash >2/3 confirmed sequence, and
/// `cluster finalized` lines the supermajority-root finalized sequence.
/// Missing line classes simply leave that commitment empty (an older
/// revision's log), so the same parser serves pre- and post-commitment
/// builds.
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

/// Compare two ordered slot sequences for one commitment. Node-tier parity
/// requires `common_prefix == a.len() == b.len()` (timing tolerated).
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
