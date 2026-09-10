//! Identity-qualified replay evidence, separate from the shipped slot Oracle.
//! Only successful replay attestations enter this ledger; gossip is never an
//! oracle source. Root writers call `root_projection(root, evidence_tip, store)`
//! after selecting/adjudicating that exact lineage, then `verify_root` against
//! the actual FrozenBank before sealing. A proof is a backstop, NOT root authority.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bm_shred::{
    EpochStakeContext,
    vote_tally::{SlotConfirm, supermajority_stake, threshold_stake},
};
use solana_clock::{Epoch, Slot};
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use thiserror::Error;

use crate::overlay::{OverlayError, OverlayStore, RetainedCharge};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct BankIdentity {
    pub slot: Slot,
    pub bank_hash: Hash,
    pub block_id: Hash,
}

impl BankIdentity {
    pub fn of(bank: &crate::driver::FrozenBank) -> Self {
        Self {
            slot: bank.id.slot,
            bank_hash: bank.hash,
            block_id: bank.id.block_id,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Disposition {
    Frozen,
    DuplicateConfirmed,
    // Confirmation can precede repair; the winner's protocol block ID is not yet known.
    DuplicateRejected { winner: (Slot, Hash) },
    Rooted,
    Orphaned,
    OverCost,
}

struct ReplayVote {
    voter: Pubkey,
    slot: Slot,
    hash: Hash,
    context: Option<(Epoch, u64, u64, [u8; 32])>,
}

pub(crate) struct BankEvidence {
    pub parent: Option<BankIdentity>,
    pub disposition: Disposition,
    canonical_seen: bool,
    votes: Vec<ReplayVote>,
    _charge: RetainedCharge,
}

#[derive(Default, Debug, Clone, Copy)]
pub(crate) struct EvidenceStats {
    pub computed: u64,
    pub canonical: u64,
    pub rooted: u64,
    pub duplicate_dumped: u64,
    pub orphaned: u64,
    pub overcost: u64,
}

#[derive(Debug, Error)]
pub(crate) enum EvidenceError {
    #[error(transparent)]
    Capacity(#[from] OverlayError),
    #[error("bank evidence invariant: {0}")]
    Invalid(&'static str),
    #[error("selected-root oracle mismatch: bank {bank:?}, replay-attested {attested}")]
    Mismatch { bank: BankIdentity, attested: Hash },
}

#[derive(Default)]
pub(crate) struct BankEvidenceLedger {
    base: Option<BankIdentity>,
    records: BTreeMap<BankIdentity, BankEvidence>,
    stats: EvidenceStats,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BankVerdict {
    pub identity: BankIdentity,
    pub attested: Option<Hash>,
}

/// Not constructible from bytes or watermarks. Captures one verified lineage and
/// its successfully replayed, stake-weighted attestations using the pinned kernel.
pub(crate) struct RootOracleProof {
    root: BankIdentity,
    evidence_tip: BankIdentity,
    banks: Vec<BankVerdict>,
    _charge: RetainedCharge,
}

impl RootOracleProof {
    pub fn verify_root(&self, bank: &crate::driver::FrozenBank) -> Result<(), EvidenceError> {
        if self.root != BankIdentity::of(bank) {
            return Err(EvidenceError::Invalid(
                "root proof identity differs from the bank being sealed",
            ));
        }
        Ok(())
    }
    pub fn root(&self) -> BankIdentity {
        self.root
    }
    pub fn evidence_tip(&self) -> BankIdentity {
        self.evidence_tip
    }
    pub fn banks(&self) -> &[BankVerdict] {
        &self.banks
    }
}

impl BankEvidenceLedger {
    pub fn seed(&mut self, base: BankIdentity, store: &OverlayStore) -> Result<(), EvidenceError> {
        if let Some(prior) = self.base {
            return if prior == base {
                Ok(())
            } else {
                Err(EvidenceError::Invalid("evidence seed changed"))
            };
        }
        if self.records.contains_key(&base) {
            return Err(EvidenceError::Invalid(
                "seed would replace computed evidence",
            ));
        }
        self.records.insert(
            base,
            BankEvidence {
                parent: None,
                disposition: Disposition::Rooted,
                canonical_seen: true,
                votes: Vec::new(),
                _charge: store
                    .reserve_retained_as(crate::overlay::RetainedOwner::Evidence, 1024)?,
            },
        );
        self.base = Some(base);
        self.stats.computed += 1;
        self.stats.canonical += 1;
        self.stats.rooted += 1;
        Ok(())
    }

    pub fn record(
        &mut self,
        bank: BankIdentity,
        parent: BankIdentity,
        canonical: bool,
        votes: &[(Pubkey, Slot, Hash)],
        context: impl Fn(Slot) -> Option<Arc<EpochStakeContext>>,
        store: &OverlayStore,
    ) -> Result<bool, EvidenceError> {
        if let Some(record) = self.records.get_mut(&bank) {
            if record.parent != Some(parent) {
                return Err(EvidenceError::Invalid("same bank identity changed parent"));
            }
            if !matches!(
                record.disposition,
                Disposition::Frozen | Disposition::DuplicateConfirmed | Disposition::Rooted
            ) {
                return Err(EvidenceError::Invalid(
                    "retired bank identity was reexecuted",
                ));
            }
            if canonical && !record.canonical_seen {
                record.canonical_seen = true;
                self.stats.canonical += 1;
            }
            return Ok(false); // Do not feed the same bank's successful votes twice.
        }
        if self.base.is_some_and(|base| bank.slot <= base.slot) || parent.slot >= bank.slot {
            return Err(EvidenceError::Invalid(
                "invalid frozen evidence parent/floor",
            ));
        }
        let slot_start = BankIdentity {
            slot: bank.slot,
            bank_hash: Hash::default(),
            block_id: Hash::default(),
        };
        if self
            .records
            .range(slot_start..)
            .take_while(|(id, _)| id.slot == bank.slot)
            .any(|(id, _)| id.block_id == bank.block_id && id.bank_hash != bank.bank_hash)
        {
            return Err(EvidenceError::Invalid(
                "one protocol bank recomputed a different bank hash",
            ));
        }
        if self.records.len() >= crate::observer::MAX_OBSERVER_BANKS {
            return Err(EvidenceError::Invalid(
                "identity evidence capacity exhausted",
            ));
        }
        let charge = store.reserve_retained_as(
            crate::overlay::RetainedOwner::Evidence,
            1024 + votes.len() as u64 * 256,
        )?;
        let votes = votes
            .iter()
            .filter(|(_, slot, _)| self.base.is_none_or(|base| *slot >= base.slot))
            .map(|&(voter, slot, hash)| {
                let context = context(slot).map(|ctx| {
                    (
                        ctx.epoch(),
                        ctx.stakes().get(&voter).copied().unwrap_or(0),
                        ctx.total_stake().get(),
                        ctx.fingerprint().to_bytes(),
                    )
                });
                ReplayVote {
                    voter,
                    slot,
                    hash,
                    context,
                }
            })
            .collect();
        self.records.insert(
            bank,
            BankEvidence {
                parent: Some(parent),
                disposition: Disposition::Frozen,
                canonical_seen: canonical,
                votes,
                _charge: charge,
            },
        );
        self.stats.computed += 1;
        self.stats.canonical += u64::from(canonical);
        Ok(true)
    }

    pub fn get(&self, bank: BankIdentity) -> Option<&BankEvidence> {
        self.records.get(&bank)
    }
    pub fn initialized(&self) -> bool {
        self.base.is_some()
    }
    pub fn stats(&self) -> EvidenceStats {
        self.stats
    }
    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn duplicate_confirmed(&mut self, bank: BankIdentity) -> Result<(), EvidenceError> {
        let record = self
            .records
            .get_mut(&bank)
            .ok_or(EvidenceError::Invalid("confirming unknown bank evidence"))?;
        match record.disposition {
            Disposition::Frozen => record.disposition = Disposition::DuplicateConfirmed,
            Disposition::DuplicateConfirmed | Disposition::Rooted => {}
            _ => return Err(EvidenceError::Invalid("confirming retired bank evidence")),
        }
        Ok(())
    }

    pub fn overcost(&mut self, bank: BankIdentity) -> Result<(), EvidenceError> {
        let record = self
            .records
            .get_mut(&bank)
            .ok_or(EvidenceError::Invalid("unknown overcost bank"))?;
        if record.disposition == Disposition::Frozen {
            record.disposition = Disposition::OverCost;
            self.stats.overcost += 1;
        } else if record.disposition != Disposition::OverCost {
            return Err(EvidenceError::Invalid(
                "overcost changed an adjudicated bank",
            ));
        }
        Ok(())
    }

    pub fn duplicate_dumped(
        &mut self,
        bank: BankIdentity,
        winner: (Slot, Hash),
    ) -> Result<(), EvidenceError> {
        let record = self
            .records
            .get_mut(&bank)
            .ok_or(EvidenceError::Invalid("dumping unknown bank evidence"))?;
        match record.disposition {
            Disposition::Frozen => {
                record.disposition = Disposition::DuplicateRejected { winner };
                self.stats.duplicate_dumped += 1;
            }
            Disposition::DuplicateRejected { winner: prior } if prior == winner => {}
            _ => {
                return Err(EvidenceError::Invalid(
                    "dumping confirmed/rooted or inconsistently retired evidence",
                ));
            }
        }
        Ok(())
    }

    fn path(&self, mut tip: BankIdentity) -> Result<Vec<BankIdentity>, EvidenceError> {
        let base = self
            .base
            .ok_or(EvidenceError::Invalid("missing evidence base"))?;
        let mut path = Vec::new();
        loop {
            let record = self
                .records
                .get(&tip)
                .ok_or(EvidenceError::Invalid("missing bank in evidence lineage"))?;
            if !matches!(
                record.disposition,
                Disposition::Frozen | Disposition::DuplicateConfirmed | Disposition::Rooted
            ) {
                return Err(EvidenceError::Invalid(
                    "selected lineage contains a retired bank",
                ));
            }
            path.push(tip);
            if tip == base {
                break;
            }
            tip = record
                .parent
                .ok_or(EvidenceError::Invalid("disconnected evidence lineage"))?;
        }
        path.reverse();
        Ok(path)
    }

    pub fn root_projection(
        &self,
        root: BankIdentity,
        evidence_tip: BankIdentity,
        store: &OverlayStore,
    ) -> Result<RootOracleProof, EvidenceError> {
        let path = self.path(evidence_tip)?;
        let end = path
            .iter()
            .position(|id| *id == root)
            .ok_or(EvidenceError::Invalid(
                "root is not on the selected evidence lineage",
            ))?;
        let vote_count: usize = path.iter().map(|id| self.records[id].votes.len()).sum();
        let charge = store.reserve_retained_as(
            crate::overlay::RetainedOwner::Evidence,
            path.len() as u64 * 1024 + vote_count as u64 * 512,
        )?;
        let mut tallies = BTreeMap::<Slot, SlotConfirm>::new();
        let mut contexts = BTreeMap::new();
        let mut slot_epochs = BTreeMap::new();
        for id in &path {
            for vote in &self.records[id].votes {
                if vote.slot < path[0].slot || vote.slot > root.slot {
                    continue;
                }
                let (epoch, stake, total, fingerprint) = vote.context.ok_or(
                    EvidenceError::Invalid("selected lineage vote lacks epoch stake context"),
                )?;
                if let Some(prior) = slot_epochs.insert(vote.slot, epoch)
                    && prior != epoch
                {
                    return Err(EvidenceError::Invalid(
                        "selected lineage changed a voted slot's epoch",
                    ));
                }
                if let Some(prior) = contexts.insert(epoch, (total, fingerprint))
                    && prior != (total, fingerprint)
                {
                    return Err(EvidenceError::Invalid(
                        "selected lineage uses conflicting vote stake contexts",
                    ));
                }
                tallies.entry(vote.slot).or_default().add(
                    vote.voter,
                    vote.hash,
                    stake,
                    threshold_stake(total),
                    supermajority_stake(total),
                );
            }
        }
        let mut banks = Vec::with_capacity(end + 1);
        for &identity in &path[..=end] {
            let attested = tallies.get(&identity.slot).and_then(SlotConfirm::confirmed);
            if let Some(hash) = attested
                && hash != identity.bank_hash
            {
                return Err(EvidenceError::Mismatch {
                    bank: identity,
                    attested: hash,
                });
            }
            banks.push(BankVerdict { identity, attested });
        }
        Ok(RootOracleProof {
            root,
            evidence_tip,
            banks,
            _charge: charge,
        })
    }

    pub fn advance_root(&mut self, root: BankIdentity) -> Result<(), EvidenceError> {
        let ancestors = self.path(root)?;
        let descendants: BTreeSet<_> = self
            .records
            .keys()
            .copied()
            .filter(|id| {
                let mut cursor = *id;
                loop {
                    let Some(record) = self.records.get(&cursor) else {
                        return false;
                    };
                    if !matches!(
                        record.disposition,
                        Disposition::Frozen | Disposition::DuplicateConfirmed | Disposition::Rooted
                    ) {
                        return false;
                    }
                    if cursor == root {
                        return true;
                    }
                    let Some(parent) = record.parent else {
                        return false;
                    };
                    cursor = parent;
                }
            })
            .collect();
        for id in ancestors {
            let record = self.records.get_mut(&id).unwrap();
            if record.disposition != Disposition::Rooted {
                self.stats.rooted += 1;
                record.disposition = Disposition::Rooted;
            }
        }
        for (id, record) in &mut self.records {
            if !descendants.contains(id)
                && matches!(
                    record.disposition,
                    Disposition::Frozen | Disposition::DuplicateConfirmed
                )
            {
                record.disposition = Disposition::Orphaned;
                self.stats.orphaned += 1;
            }
        }
        self.records.retain(|id, _| id.slot >= root.slot);
        self.records.get_mut(&root).unwrap().parent = None;
        self.base = Some(root);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(slot: Slot, tag: u8) -> BankIdentity {
        BankIdentity {
            slot,
            bank_hash: Hash::new_from_array([tag; 32]),
            block_id: Hash::new_from_array([tag + 40; 32]),
        }
    }

    #[test]
    fn selected_projection_requires_consistent_epoch_contexts() {
        let dir = std::env::temp_dir().join(format!(
            "bm-bank-evidence-epochs-{}-{}",
            std::process::id(),
            Hash::new_unique()
        ));
        let (store, worker) = OverlayStore::spawn(
            Arc::new(bm_store::AccountsStore::open(&dir, &[]).unwrap()),
            0,
        );
        let voter = Pubkey::new_unique();
        let other = Pubkey::new_unique();
        let schedule = solana_epoch_schedule::EpochSchedule::custom(32, 32, false);
        let base = id(30, 1);
        let first = id(31, 2);
        let root = id(32, 3);
        let context = Arc::new(
            EpochStakeContext::new(
                schedule.get_epoch(first.slot),
                vec![bm_shred::EpochStakeRecord {
                    vote_pubkey: voter,
                    stake: 100,
                    authorized_voter: voter,
                }],
            )
            .unwrap(),
        );
        let changed = Arc::new(
            EpochStakeContext::new(
                context.epoch(),
                vec![
                    bm_shred::EpochStakeRecord {
                        vote_pubkey: voter,
                        stake: 60,
                        authorized_voter: voter,
                    },
                    bm_shred::EpochStakeRecord {
                        vote_pubkey: other,
                        stake: 40,
                        authorized_voter: other,
                    },
                ],
            )
            .unwrap(),
        );
        let next_epoch = Arc::new(
            EpochStakeContext::new(schedule.get_epoch(root.slot), changed.records().to_vec())
                .unwrap(),
        );
        assert_ne!(context.epoch(), next_epoch.epoch());
        assert_eq!(context.total_stake(), changed.total_stake());
        let mut ledger = BankEvidenceLedger::default();
        ledger.seed(base, &store).unwrap();
        ledger
            .record(first, base, false, &[], |_| None, &store)
            .unwrap();
        ledger
            .record(
                root,
                first,
                false,
                &[(voter, first.slot, first.bank_hash)],
                |_| Some(context.clone()),
                &store,
            )
            .unwrap();
        for (index, (voted, context, expected_error)) in [
            (first, Some(context.clone()), None),
            (root, Some(next_epoch.clone()), None),
            (
                base,
                Some(changed.clone()),
                Some("selected lineage uses conflicting vote stake contexts"),
            ),
            (
                first,
                Some(next_epoch.clone()),
                Some("selected lineage changed a voted slot's epoch"),
            ),
            (
                first,
                None,
                Some("selected lineage vote lacks epoch stake context"),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let source = id(33, 4 + index as u8);
            ledger
                .record(
                    source,
                    root,
                    false,
                    &[(voter, voted.slot, voted.bank_hash)],
                    |_| context.clone(),
                    &store,
                )
                .unwrap();
            let proof = ledger.root_projection(root, source, &store);
            if let Some(expected) = expected_error {
                assert!(matches!(proof, Err(EvidenceError::Invalid(actual)) if actual == expected));
            } else {
                assert!(proof.unwrap().banks().iter().any(|bank| {
                    bank.identity == voted && bank.attested == Some(voted.bank_hash)
                }));
            }
        }
        drop((ledger, store));
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn selected_projection_excludes_other_forks_dedups_voters_and_rejects_real_mismatch() {
        let dir = std::env::temp_dir().join(format!(
            "bm-bank-evidence-{}-{}",
            std::process::id(),
            Hash::new_unique()
        ));
        let (store, worker) = OverlayStore::spawn(
            Arc::new(bm_store::AccountsStore::open(&dir, &[]).unwrap()),
            0,
        );
        let voters: Vec<_> = (1..=10)
            .map(|value| Pubkey::new_from_array([value; 32]))
            .collect();
        let context = Arc::new(
            EpochStakeContext::new(
                0,
                voters
                    .iter()
                    .map(|&voter| bm_shred::EpochStakeRecord {
                        vote_pubkey: voter,
                        stake: 10,
                        authorized_voter: voter,
                    })
                    .collect(),
            )
            .unwrap(),
        );
        let base = id(1, 1);
        let a = id(2, 2);
        let b = id(2, 3);
        let a3 = id(3, 4);
        let b3 = id(3, 5);
        let b4 = id(4, 6);
        let b5 = id(5, 7);
        let mut ledger = BankEvidenceLedger::default();
        ledger.seed(base, &store).unwrap();
        for bank in [a, b] {
            ledger
                .record(bank, base, false, &[], |_| Some(context.clone()), &store)
                .unwrap();
        }
        let other_fork: Vec<_> = voters
            .iter()
            .map(|&voter| (voter, 2, a.bank_hash))
            .collect();
        ledger
            .record(a3, a, false, &other_fork, |_| Some(context.clone()), &store)
            .unwrap();
        let fifty: Vec<_> = voters[..5]
            .iter()
            .map(|&voter| (voter, 2, b.bank_hash))
            .collect();
        ledger
            .record(b3, b, false, &fifty, |_| Some(context.clone()), &store)
            .unwrap();
        ledger
            .record(b4, b3, false, &fifty, |_| Some(context.clone()), &store)
            .unwrap();
        let pending = ledger.root_projection(b, b4, &store).unwrap();
        assert_eq!(
            pending.banks().last().unwrap().attested,
            None,
            "same five voters in two banks are still only 50%"
        );
        ledger
            .record(
                b5,
                b4,
                false,
                &[(voters[5], 2, b.bank_hash)],
                |_| Some(context.clone()),
                &store,
            )
            .unwrap();
        let proof = ledger.root_projection(b, b5, &store).unwrap();
        assert_eq!(
            proof.banks().last().unwrap().attested,
            Some(b.bank_hash),
            "the losing fork's 100% tally is not mixed in"
        );
        assert!(ledger.root_projection(a, b5, &store).is_err());
        assert!(
            !ledger
                .record(
                    b,
                    base,
                    true,
                    &[],
                    |_| panic!("repeat must not rescan vote stake input"),
                    &store
                )
                .unwrap()
        );
        assert!(!ledger.record(b, base, true, &[], |_| None, &store).unwrap());
        assert_eq!((ledger.stats().computed, ledger.stats().canonical), (7, 2));
        let bad = id(6, 8);
        ledger
            .record(
                bad,
                b,
                false,
                &other_fork[..6],
                |_| Some(context.clone()),
                &store,
            )
            .unwrap();
        assert!(
            matches!(ledger.root_projection(b, bad, &store), Err(EvidenceError::Mismatch { bank, attested })
            if bank == b && attested == a.bank_hash)
        );
        let alias = BankIdentity {
            block_id: Hash::new_unique(),
            ..b
        };
        ledger
            .record(alias, base, false, &[], |_| Some(context.clone()), &store)
            .unwrap();
        assert!(
            ledger.root_projection(alias, b5, &store).is_err(),
            "no same-bankhash protocol-ID substitution"
        );
        let changed_hash = BankIdentity {
            bank_hash: Hash::new_unique(),
            ..b
        };
        assert!(
            ledger
                .record(changed_hash, base, false, &[], |_| None, &store)
                .is_err()
        );
        ledger.advance_root(b).unwrap();
        assert_eq!(ledger.get(a).unwrap().disposition, Disposition::Orphaned);
        assert_eq!(ledger.get(b).unwrap().disposition, Disposition::Rooted);
        assert!(ledger.root_projection(b, b5, &store).is_ok());
        ledger.advance_root(b5).unwrap();
        assert!(ledger.get(a).is_none());
        assert!(
            ledger
                .record(a, base, false, &[], |_| None, &store)
                .is_err(),
            "applied floor prevents recounting retired identities"
        );
        drop((pending, proof, ledger, store));
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }
}
