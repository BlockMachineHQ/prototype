use std::{
    collections::BTreeMap,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant},
};

use ::metrics::{counter, gauge};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, bounded};
use solana_clock::Slot;
use solana_ledger::shred::{
    DATA_SHREDS_PER_FEC_BLOCK, MAX_CODE_SHREDS_PER_SLOT, MAX_DATA_SHREDS_PER_SLOT, Shred,
    ShredFlags, layout,
};
use solana_streamer::packet::PacketBatch;
use solana_streamer::streamer::StreamerReceiveStats;

use crate::metrics::{
    INGEST_LIVE_TIP_SLOT, PREFILTER_DISCARDED, PREFILTER_DOWNSTREAM_DEPTH,
    PREFILTER_FORWARD_DROPPED, PREFILTER_HEARTBEAT, PREFILTER_PACKETS, PREFILTER_SLOT_ABOVE_WINDOW,
    RECEIVE_DROPPED, RECV_CHANNEL_DEPTH,
};

const RECV_TIMEOUT: Duration = Duration::from_millis(500);

/// Root-bank-derived rules effective starting at a particular shred slot.
/// The publisher must apply Agave's historical limits and one-epoch-delayed
/// DATA_COMPLETE feature activation, not the replay frontier's feature state.
#[derive(Debug, Clone, Copy)]
pub struct ShredAdmissionRules {
    pub max_data_shreds: u32,
    pub max_code_shreds: u32,
    pub discard_unexpected_data_complete: bool,
}

impl Default for ShredAdmissionRules {
    fn default() -> Self {
        Self {
            max_data_shreds: MAX_DATA_SHREDS_PER_SLOT as u32,
            max_code_shreds: MAX_CODE_SHREDS_PER_SLOT as u32,
            discard_unexpected_data_complete: false,
        }
    }
}

/// Pinned fetch admission, also applied to recovery inputs. Recovery outputs use
/// these checks only after SIMD-0337, according to explicitly published rules.
pub(crate) fn validate_shred(
    data: &[u8],
    root: Slot,
    max_slot: Slot,
    version: Option<u16>,
    rules: ShredAdmissionRules,
) -> Result<Shred, crate::window::WindowError> {
    use crate::window::WindowError;
    let invalid = WindowError::InvalidShred;
    let wire_version = data
        .get(77..79)
        .map(|b| u16::from_le_bytes([b[0], b[1]]))
        .ok_or(invalid("missing shred version"))?;
    if version.is_some_and(|v| v != wire_version) {
        return Err(invalid("shred version mismatch"));
    }
    let slot = layout::get_slot(data).ok_or(invalid("missing slot"))?;
    if slot > max_slot {
        return Err(invalid("slot above admission window"));
    }
    let index = layout::get_index(data).ok_or(invalid("missing index"))?;
    let fec = layout::get_fec_set_index(data).ok_or(invalid("missing FEC index"))?;
    let flags = match layout::get_flags(data) {
        Ok(flags) => Some(flags),
        Err(solana_ledger::shred::Error::InvalidShredType) => None,
        Err(error) => return Err(WindowError::Shred(error.to_string())),
    };
    let (kind, max_exclusive) = if flags.is_some() {
        ("data", rules.max_data_shreds)
    } else {
        ("coding", rules.max_code_shreds)
    };
    if index >= max_exclusive {
        return Err(WindowError::ShredIndexOutOfBounds {
            slot,
            kind,
            index,
            max_exclusive,
        });
    }
    let width = DATA_SHREDS_PER_FEC_BLOCK as u32;
    if let Some(flags) = flags {
        let offset = data.get(83..85).ok_or(invalid("missing parent offset"))?;
        let parent = slot
            .checked_sub(u16::from_le_bytes([offset[0], offset[1]]) as Slot)
            .ok_or(invalid("parent offset underflow"))?;
        if !(root <= parent && parent < slot || slot == 0 && parent == 0 && root == 0) {
            return Err(invalid("parent outside rooted ancestry window"));
        }
        if rules.discard_unexpected_data_complete
            && flags.contains(ShredFlags::DATA_COMPLETE_SHRED)
            && fec.checked_add(width).and_then(|end| end.checked_sub(1)) != Some(index)
        {
            return Err(invalid("unexpected DATA_COMPLETE index"));
        }
        if flags.contains(ShredFlags::LAST_SHRED_IN_SLOT) && !(index + 1).is_multiple_of(width) {
            return Err(invalid("LAST data index is not fixed-FEC aligned"));
        }
    } else {
        if slot <= root {
            return Err(invalid("coding slot at or below root"));
        }
        let config = data.get(83..87).ok_or(invalid("missing erasure config"))?;
        if u16::from_le_bytes([config[0], config[1]]) as u32 != width
            || u16::from_le_bytes([config[2], config[3]]) as u32 != width
        {
            return Err(invalid("non-fixed erasure config"));
        }
    }
    if !fec
        .checked_add(width)
        .is_some_and(|end| index >= fec && index < end && fec.is_multiple_of(width))
    {
        return Err(invalid("shred violates pinned fixed-FEC layout"));
    }
    let shred = Shred::new_from_serialized_shred(data.to_vec())
        .map_err(|e| WindowError::Shred(e.to_string()))?;
    shred
        .merkle_root()
        .map_err(|e| WindowError::Shred(e.to_string()))?;
    shred
        .chained_merkle_root()
        .map_err(|e| WindowError::Shred(e.to_string()))?;
    Ok(shred)
}

/// Shared admission context. During spool, the lower bound follows the live tip;
/// after the slider is joined, handoff replaces it with the actual snapshot root.
/// Replay then publishes real roots, not selected/executed frontiers. Rules retain
/// the shipped superset until published.
#[derive(Clone)]
pub struct ShredFilterState {
    inner: Arc<ShredFilterInner>,
}

struct ShredFilterInner {
    root: std::sync::atomic::AtomicU64,
    max_slot: std::sync::atomic::AtomicU64,
    shred_version: u16,
    rules: RwLock<BTreeMap<Slot, ShredAdmissionRules>>,
}

impl ShredFilterState {
    pub fn new(shred_version: u16) -> Self {
        Self {
            inner: Arc::new(ShredFilterInner {
                root: std::sync::atomic::AtomicU64::new(0),
                max_slot: std::sync::atomic::AtomicU64::new(Slot::MAX),
                shred_version,
                rules: RwLock::new(BTreeMap::new()),
            }),
        }
    }

    pub fn set_root(&self, slot: Slot) {
        // The spool's temporary tip-band floor can exceed the snapshot root.
        // Using fetch_max instead of store would prevent handoff from admitting
        // near-snapshot repair and even peeking already-complete spool blocks.
        // The atomic store intentionally permits reanchoring downward. The window
        // independently enforces its monotone real root through validate_at_root's minimum.
        self.inner.root.store(slot, Ordering::Relaxed);
    }

    pub fn set_admission_rules(&self, first_slot: Slot, rules: ShredAdmissionRules) {
        self.inner.rules.write().unwrap().insert(first_slot, rules);
    }

    /// Agave filter.rs:568-579 gates ALL post-recovery fetch checks on this
    /// feature. Absence of root-bank rules is unknown, not an inactive feature.
    pub(crate) fn filter_recovered(&self, slot: Slot) -> Result<bool, crate::window::WindowError> {
        self.inner
            .rules
            .read()
            .unwrap()
            .range(..=slot)
            .next_back()
            .map(|(_, rules)| rules.discard_unexpected_data_complete)
            .ok_or(crate::window::WindowError::InvalidShred(
                "missing root-bank recovery admission rules",
            ))
    }

    pub(crate) fn validate(&self, payload: &[u8]) -> Result<Shred, crate::window::WindowError> {
        self.validate_at_root(payload, 0)
    }

    pub(crate) fn validate_at_root(
        &self,
        payload: &[u8],
        minimum_root: Slot,
    ) -> Result<Shred, crate::window::WindowError> {
        let (root, max_slot, version) = self.snapshot();
        let slot = layout::get_slot(payload).unwrap_or_default();
        let rules = self
            .inner
            .rules
            .read()
            .unwrap()
            .range(..=slot)
            .next_back()
            .map(|(_, rules)| *rules)
            .unwrap_or_default();
        validate_shred(
            payload,
            root.max(minimum_root),
            max_slot,
            Some(version),
            rules,
        )
    }

    pub fn set_max_slot(&self, slot: Slot) {
        self.inner.max_slot.store(slot, Ordering::Relaxed);
    }

    fn snapshot(&self) -> (Slot, Slot, u16) {
        (
            self.inner.root.load(Ordering::Relaxed),
            self.inner.max_slot.load(Ordering::Relaxed),
            self.inner.shred_version,
        )
    }
}

pub struct ShredPrefilter {
    pub downstream: Receiver<PacketBatch>,
    pub thread: JoinHandle<()>,
}

/// Drain `inbox` (the receiver half of the TVU EvictingSender), run
/// admission on every packet, mark losers via `Meta::set_discard`,
/// and forward the (possibly partially-marked) batch to `downstream`. Mirrors
/// agave's `ShredFetchStage::modify_packets` (`core/src/shred_fetch_stage.rs:63`).
///
/// We don't drop the entire batch when some packets fail — sigverify and
/// decoder downstream both honor `Meta::discard`, so per-packet marking lets
/// good shreds in the same recvmmsg burst keep flowing.
pub fn spawn(
    inbox: Receiver<PacketBatch>,
    recv_stats: Arc<StreamerReceiveStats>,
    state: ShredFilterState,
    exit: Arc<AtomicBool>,
) -> ShredPrefilter {
    let (downstream_tx, downstream) = bounded::<PacketBatch>(8192);

    let thread = Builder::new()
        .name("solBlockMShredPre".into())
        .spawn(move || run(inbox, recv_stats, downstream_tx, state, exit))
        .expect("spawn shred prefilter");

    ShredPrefilter { downstream, thread }
}

fn run(
    inbox: Receiver<PacketBatch>,
    recv_stats: Arc<StreamerReceiveStats>,
    downstream: Sender<PacketBatch>,
    state: ShredFilterState,
    exit: Arc<AtomicBool>,
) {
    let mut last_log = Instant::now();

    // Hoist metric handles once (the registry lookup happens here, not per
    // packet); per-event pushes are then a single uncontended atomic — this
    // thread is the only writer. Counters are pushed AT the event; gauges (which
    // sample current state) are set at the cadence tick below, which runs even on
    // a starved iteration.
    let hb = counter!(PREFILTER_HEARTBEAT);
    let m_packets = counter!(PREFILTER_PACKETS);
    let m_discarded = counter!(PREFILTER_DISCARDED);
    let m_above_window = counter!(PREFILTER_SLOT_ABOVE_WINDOW);
    let m_forward_dropped = counter!(PREFILTER_FORWARD_DROPPED);
    let m_receive_dropped = counter!(RECEIVE_DROPPED);
    let g_recv_depth = gauge!(RECV_CHANNEL_DEPTH);
    let g_downstream_depth = gauge!(PREFILTER_DOWNSTREAM_DEPTH);
    let g_live_tip = gauge!(INGEST_LIVE_TIP_SLOT);

    // Monotone highest shred slot seen = the live mainnet tip under Jito. Kept
    // across iterations and published to its gauge at the cadence.
    let mut max_seen_slot: u64 = 0;

    while !exit.load(Ordering::Relaxed) {
        hb.increment(1);

        // Sample gauges every cadence from a guaranteed tick (runs even when the
        // receive times out, so the live-tip + depth gauges never go stale).
        if last_log.elapsed() >= Duration::from_secs(5) {
            g_recv_depth.set(inbox.len() as f64);
            g_downstream_depth.set(downstream.len() as f64);
            if max_seen_slot > 0 {
                g_live_tip.set(max_seen_slot as f64);
            }
            m_receive_dropped
                .absolute(recv_stats.num_packets_dropped.load(Ordering::Relaxed) as u64);
            let (root, max_slot, shred_version) = state.snapshot();
            tracing::info!(
                admission_root = root,
                max_slot,
                shred_version,
                live_tip_slot = max_seen_slot,
                "shred prefilter window"
            );
            last_log = Instant::now();
        }

        let mut batch = match inbox.recv_timeout(RECV_TIMEOUT) {
            Ok(b) => b,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        };

        let (_, max_slot, shred_version) = state.snapshot();

        let mut batch_kept = 0usize;
        for mut pkt in batch.iter_mut() {
            m_packets.increment(1);
            // Cheapest possible live-tip capture: read the version (agave
            // shred::wire layout, fixed offset 77..79 — `get_version` is
            // pub(super), so the bytes are inlined) and slot (`layout::get_slot`,
            // offset 65..73) straight off the raw datagram — no shred-variant
            // parse, no allocation. The version gate drops foreign/garbage packets
            // so they can't poison the monotone live-tip max. We must read even
            // soon-to-be-discarded packets: during catch-up the live tip runs far
            // above [root, max_slot], so the ABOVE-window discards ARE the tip.
            let data = pkt.as_ref().data(..);
            if let Some(data) = data {
                let version = data.get(77..79).map(|b| u16::from_le_bytes([b[0], b[1]]));
                if version == Some(shred_version)
                    && let Some(slot) = layout::get_slot(data)
                {
                    max_seen_slot = max_seen_slot.max(slot);
                    if slot > max_slot {
                        m_above_window.increment(1);
                    }
                }
            }
            let discard = data.is_none_or(|d| state.validate(d).is_err());
            if discard {
                m_discarded.increment(1);
                pkt.meta_mut().set_discard(true);
            } else {
                batch_kept += 1;
            }
        }

        // Skip batches with nothing in-window: every packet was discarded (during
        // catch-up the live tip runs thousands of slots ahead of the replay window,
        // so whole turbine batches fall outside [root, max_slot]). Both sigverify
        // and decode skip discarded packets, so forwarding such a batch does no
        // downstream work — it only burns a channel slot and, when the channel is
        // full, inflates the forward-drop counter into a scary-but-benign number.
        // Dropping it here also frees the sigverify/decode threads (and the CPU the
        // replay exec pool wants) from iterating empty batches. No in-window shred
        // is ever lost: a mixed batch (batch_kept > 0) is still forwarded intact.
        if batch_kept == 0 {
            continue;
        }
        // Best-effort forward — drop on full so a slow sigverify can't apply
        // backpressure to the kernel receive buffer. A dropped batch that DID carry
        // in-window shreds is a real bottleneck signal, so count it.
        if downstream.try_send(batch).is_err() {
            m_forward_dropped.increment(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_entry::entry::Entry;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};

    #[test]
    fn pinned_admission_checks_erasure_parent_flags_and_layout() {
        let (data, coding) = Shredder::new(20, 19, 0, 7)
            .unwrap()
            .entries_to_merkle_shreds_for_tests(
                &Keypair::new(),
                &[Entry::new(&Hash::default(), 1, Vec::new())],
                true,
                Hash::new_unique(),
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
        let filter = ShredFilterState::new(7);
        filter.set_root(19);
        filter.set_max_slot(20);
        assert!(
            data.iter()
                .chain(&coding)
                .all(|s| filter.validate(s.payload()).is_ok())
        );
        let template = data[0].payload().to_vec();
        for (range, bytes) in [
            (77..79, 8u16.to_le_bytes().to_vec()),
            (83..85, 2u16.to_le_bytes().to_vec()),
            (83..85, 0u16.to_le_bytes().to_vec()),
            (79..83, 1u32.to_le_bytes().to_vec()),
            (85..86, vec![ShredFlags::LAST_SHRED_IN_SLOT.bits()]),
        ] {
            let mut payload = template.clone();
            payload[range].copy_from_slice(&bytes);
            assert!(filter.validate(&payload).is_err());
        }
        for count in [0u16, 1, 31, 33, u16::MAX] {
            for range in [83..85, 85..87] {
                let mut payload = coding[0].payload().to_vec();
                payload[range].copy_from_slice(&count.to_le_bytes());
                assert!(filter.validate(&payload).is_err());
            }
        }
        let mut unexpected_complete = template;
        unexpected_complete[85] = ShredFlags::DATA_COMPLETE_SHRED.bits();
        assert!(filter.validate(&unexpected_complete).is_ok());
        filter.set_admission_rules(
            20,
            ShredAdmissionRules {
                discard_unexpected_data_complete: true,
                ..Default::default()
            },
        );
        assert!(filter.validate(&unexpected_complete).is_err());
        for length in 0..100 {
            assert!(filter.validate(&unexpected_complete[..length]).is_err());
        }
    }

    #[test]
    fn admission_uses_shred_slot_historical_limits_not_latest_rules() {
        let filter = ShredFilterState::new(0);
        // Pinned runtime/src/slot_params.rs, legacy through 200ms.
        let caps = [32_768, 28_672, 24_576, 20_480, 16_384];
        for (era, &cap) in caps.iter().enumerate() {
            filter.set_admission_rules(
                20 + era as Slot,
                ShredAdmissionRules {
                    max_data_shreds: cap,
                    max_code_shreds: cap,
                    discard_unexpected_data_complete: false,
                },
            );
        }
        for (era, &cap) in caps.iter().enumerate() {
            let slot = 20 + era as Slot;
            let base = cap - DATA_SHREDS_PER_FEC_BLOCK as u32;
            let (data, coding) = Shredder::new(slot, slot - 1, 0, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &Keypair::new(),
                    &[Entry::new(&Hash::default(), 1, Vec::new())],
                    true,
                    Hash::new_unique(),
                    base,
                    base,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            for shred in data.iter().chain(&coding) {
                assert!(filter.validate(shred.payload()).is_ok());
                let mut over = shred.payload().to_vec();
                over[73..77].copy_from_slice(&cap.to_le_bytes());
                assert!(
                    matches!(filter.validate(&over), Err(crate::window::WindowError::ShredIndexOutOfBounds { max_exclusive, .. }) if max_exclusive == cap)
                );
            }
        }
    }
}
