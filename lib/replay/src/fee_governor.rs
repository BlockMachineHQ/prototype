//! Bank-local governor state. Ordinary transaction pricing still uses FeeStructure.
use serde::{Deserialize, Serialize};
use solana_fee_calculator::FeeRateGovernor;

pub const CHECKPOINT_SECTION: &str = "fee_governor_v1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeeGovernorState {
    #[serde(with = "governor_codec")]
    pub governor: FeeRateGovernor,
    /// Frozen bank's count, captured from the driver's live signature counter.
    pub signature_count: u64,
    /// Fee attached to the last registered blockhash, used by SVM nonce writes.
    pub last_blockhash_fee: u64,
}

impl FeeGovernorState {
    pub fn from_checkpoint(bytes: &[u8]) -> Result<Self, bincode::Error> {
        use bincode::Options;
        bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .reject_trailing_bytes()
            .deserialize(bytes)
    }

    pub fn derive_child(&mut self, parent_signature_count: u64) {
        self.governor = FeeRateGovernor::new_derived(&self.governor, parent_signature_count);
        self.signature_count = 0;
    }
}

// FeeRateGovernor's native serde deliberately skips the current fee. Checkpoints
// must carry it explicitly, just as Agave snapshot ExtraFields does.
mod governor_codec {
    use super::*;

    pub fn serialize<S: serde::Serializer>(
        value: &FeeRateGovernor,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        (value, value.lamports_per_signature).serialize(serializer)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<FeeRateGovernor, D::Error> {
        let (governor, current) = <(FeeRateGovernor, u64)>::deserialize(deserializer)?;
        Ok(governor.clone_with_lamports_per_signature(current))
    }
}

#[cfg(test)]
impl Default for FeeGovernorState {
    fn default() -> Self {
        Self {
            governor: FeeRateGovernor::new(5000, 0),
            signature_count: 0,
            last_blockhash_fee: 5000,
        }
    }
}
