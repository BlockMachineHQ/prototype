//! Experimental confirmation-first admission. Certificates bind a signed block
//! identity to a bank-hash quorum; they authorize execution, never durability.
use std::collections::{BTreeMap, HashMap};

use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_vote::vote_transaction::VoteTransaction;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IdentifiedVote {
    pub voter: Pubkey,
    pub slot: Slot,
    pub bank_hash: Hash,
    pub block_id: Option<Hash>,
}

impl IdentifiedVote {
    pub fn from_parsed(voter: Pubkey, vote: &VoteTransaction) -> Option<Self> {
        let (slot, bank_hash) = vote.last_voted_slot_hash()?;
        let block_id = match vote {
            VoteTransaction::TowerSync(sync) => {
                Some(sync.block_id).filter(|id| *id != Hash::default())
            }
            _ => None,
        };
        Some(Self {
            voter,
            slot,
            bank_hash,
            block_id,
        })
    }

    pub fn bank_vote(&self) -> (Pubkey, Slot, Hash) {
        (self.voter, self.slot, self.bank_hash)
    }
}

#[derive(Clone, Copy, Debug)]
pub enum VoteSource {
    Gossip = 1,
    Replay = 2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Certificate {
    pub slot: Slot,
    pub bank_hash: Hash,
    pub block_id: Hash,
}

#[derive(Default)]
struct IdentityTally {
    // One binding per admitted native (voter, bank hash). None means equivocation.
    voters: HashMap<(Pubkey, Hash), (Option<Hash>, u8)>,
    weights: HashMap<(Hash, Hash), u64>,
    certificate: Option<Certificate>,
}

pub(crate) struct AdmissionEvidence {
    pub speculative: bool,
    slots: BTreeMap<Slot, IdentityTally>,
    // Bounded by the existing frozen-bank registry; no account pins.
    computed: BTreeMap<(Slot, Hash), Hash>,
    pub failure: Option<&'static str>,
}

impl AdmissionEvidence {
    pub fn new(speculative: bool) -> Self {
        Self {
            speculative,
            slots: BTreeMap::new(),
            computed: BTreeMap::new(),
            failure: None,
        }
    }

    /// Caller must first admit the bank-hash vote through the native tally.
    /// Its per-voter hash bound, slot bound and reservation cover this metadata.
    pub fn observe(&mut self, vote: IdentifiedVote, source: VoteSource, stake: u64, cutoff: u64) {
        let Some(id) = vote.block_id else { return };
        let tally = self.slots.entry(vote.slot).or_default();
        let key = (vote.voter, vote.bank_hash);
        if let Some((binding, sources)) = tally.voters.get_mut(&key) {
            *sources |= source as u8;
            if *binding == Some(id) || binding.is_none() {
                return;
            }
            let old = binding.take().unwrap();
            let weight = tally.weights.get_mut(&(vote.bank_hash, old)).unwrap();
            *weight = weight.checked_sub(stake).expect("fixed epoch stake");
            if tally
                .certificate
                .is_some_and(|c| c.bank_hash == vote.bank_hash && c.block_id == old)
                && *weight <= cutoff
            {
                self.failure = Some("block identity certificate lost equivocated stake");
            }
            return;
        }
        tally.voters.insert(key, (Some(id), source as u8));
        let weight = tally.weights.entry((vote.bank_hash, id)).or_default();
        *weight = weight.checked_add(stake).expect("epoch stake overflow");
        if *weight > cutoff {
            let certificate = Certificate {
                slot: vote.slot,
                bank_hash: vote.bank_hash,
                block_id: id,
            };
            if tally.certificate.is_some_and(|old| old != certificate) {
                self.failure = Some("conflicting exact block certificates");
            } else {
                tally.certificate = Some(certificate);
                if self
                    .computed
                    .get(&(vote.slot, id))
                    .is_some_and(|hash| *hash != vote.bank_hash)
                {
                    self.failure = Some("certified block bank hash mismatch");
                }
            }
        }
    }

    pub fn note_computed(&mut self, slot: Slot, id: Hash, hash: Hash) {
        if !self.computed.contains_key(&(slot, id))
            && self.computed.len() > crate::observer::MAX_OBSERVER_BANKS
        {
            self.failure = Some("computed admission identity capacity");
            return;
        }
        if self
            .certificate(slot)
            .is_some_and(|c| c.block_id == id && c.bank_hash != hash)
        {
            self.failure = Some("certified block bank hash mismatch");
        }
        self.computed.insert((slot, id), hash);
    }

    pub fn certificate(&self, slot: Slot) -> Option<Certificate> {
        self.slots.get(&slot).and_then(|t| t.certificate)
    }

    pub fn next_target(&self, root: Slot) -> Option<Certificate> {
        self.slots
            .range(root.saturating_add(1)..)
            .filter_map(|(_, t)| t.certificate)
            .find(|c| self.computed.get(&(c.slot, c.block_id)) != Some(&c.bank_hash))
    }

    /// A satisfied certificate remains a branch constraint until root retirement.
    /// Otherwise fallback would immediately execute the siblings just avoided.
    pub fn executed_tip(&self, root: Slot) -> Option<(Slot, Hash)> {
        self.slots
            .range(root..)
            .rev()
            .filter_map(|(_, t)| t.certificate)
            .find(|c| self.computed.get(&(c.slot, c.block_id)) == Some(&c.bank_hash))
            .map(|c| (c.slot, c.bank_hash))
    }

    pub fn has_hash(&self, slot: Slot, hash: Hash) -> bool {
        self.computed
            .range((slot, Hash::default())..)
            .take_while(|((s, _), _)| *s == slot)
            .any(|(_, computed)| *computed == hash)
    }

    pub fn prune(&mut self, root: Slot) {
        self.slots.retain(|slot, _| *slot >= root);
        self.computed.retain(|(slot, _), _| *slot >= root);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vote(voter: u8, id: u8) -> IdentifiedVote {
        IdentifiedVote {
            voter: Pubkey::new_from_array([voter; 32]),
            slot: 10,
            bank_hash: Hash::new_from_array([42; 32]),
            block_id: Some(Hash::new_from_array([id; 32])),
        }
    }

    #[test]
    fn exact_quorum_deduplicates_sources_and_does_not_borrow_other_ids() {
        let mut evidence = AdmissionEvidence::new(true);
        for i in 0..6 {
            evidence.observe(vote(i, 1), VoteSource::Gossip, 10, 66);
            evidence.observe(vote(i, 1), VoteSource::Replay, 10, 66);
        }
        assert!(evidence.next_target(0).is_none());
        evidence.observe(vote(6, 2), VoteSource::Replay, 10, 66);
        assert!(
            evidence.next_target(0).is_none(),
            "bank-hash quorum is not an ID quorum"
        );
        evidence.observe(vote(7, 1), VoteSource::Gossip, 10, 66);
        let target = evidence.next_target(0).unwrap();
        assert_eq!(target.block_id, vote(0, 1).block_id.unwrap());
        evidence.note_computed(10, target.block_id, target.bank_hash);
        assert!(evidence.next_target(0).is_none());
        assert!(evidence.has_hash(10, target.bank_hash));
        evidence.prune(11);
        assert!(evidence.slots.is_empty() && evidence.computed.is_empty());
    }

    #[test]
    fn equivocation_cannot_create_an_identity_quorum() {
        let mut evidence = AdmissionEvidence::new(false);
        for i in 0..6 {
            evidence.observe(vote(i, 1), VoteSource::Gossip, 10, 66);
        }
        evidence.observe(vote(0, 2), VoteSource::Replay, 10, 66);
        evidence.observe(vote(0, 1), VoteSource::Gossip, 10, 66);
        evidence.observe(vote(6, 1), VoteSource::Gossip, 10, 66);
        assert!(evidence.next_target(0).is_none());
        evidence.observe(vote(7, 1), VoteSource::Gossip, 10, 66);
        assert!(evidence.next_target(0).is_some());
        evidence.observe(vote(1, 2), VoteSource::Replay, 10, 66);
        assert_eq!(
            evidence.failure,
            Some("block identity certificate lost equivocated stake")
        );
    }

    #[test]
    fn exact_hash_mismatch_is_terminal_in_both_arrival_orders() {
        for before in [true, false] {
            let mut evidence = AdmissionEvidence::new(false);
            let v = vote(0, 1);
            let wrong = Hash::new_unique();
            if before {
                evidence.note_computed(v.slot, v.block_id.unwrap(), wrong);
            }
            for i in 0..7 {
                evidence.observe(vote(i, 1), VoteSource::Gossip, 10, 66);
            }
            if !before {
                evidence.note_computed(v.slot, v.block_id.unwrap(), wrong);
            }
            assert_eq!(evidence.failure, Some("certified block bank hash mismatch"));
        }
    }
}
