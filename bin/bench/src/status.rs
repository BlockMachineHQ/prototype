//! Comparable Yellowstone slot statuses for head-to-head benching.

use bm_stream::proto::geyser::SlotStatus;

/// The statuses the bench compares. bm emits processed/confirmed/completed/
/// finalized; Agave Yellowstone additionally emits first_shred/created_bank
/// (dead exists on both). Unknown wire values are dropped at collection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum StatusKey {
    Processed,
    Confirmed,
    Completed,
    Finalized,
    FirstShred,
    CreatedBank,
    Dead,
}

impl StatusKey {
    /// Report row order: the head-to-head statuses first, coverage-only
    /// Agave-side statuses last.
    pub const DISPLAY_ORDER: [StatusKey; 7] = [
        StatusKey::Processed,
        StatusKey::Confirmed,
        StatusKey::Completed,
        StatusKey::Finalized,
        StatusKey::FirstShred,
        StatusKey::CreatedBank,
        StatusKey::Dead,
    ];

    /// Statuses selectable as the winner-deciding primary. All four are
    /// emitted by bm; first_shred/created_bank/dead are coverage-only.
    pub const PRIMARY_CHOICES: [&'static str; 4] =
        ["processed", "confirmed", "completed", "finalized"];

    pub fn from_wire(raw: i32) -> Option<Self> {
        let status = SlotStatus::try_from(raw).ok()?;
        Some(match status {
            SlotStatus::SlotProcessed => Self::Processed,
            SlotStatus::SlotConfirmed => Self::Confirmed,
            SlotStatus::SlotCompleted => Self::Completed,
            SlotStatus::SlotFinalized => Self::Finalized,
            SlotStatus::SlotFirstShredReceived => Self::FirstShred,
            SlotStatus::SlotCreatedBank => Self::CreatedBank,
            SlotStatus::SlotDead => Self::Dead,
        })
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Processed => "processed",
            Self::Confirmed => "confirmed",
            Self::Completed => "completed",
            Self::Finalized => "finalized",
            Self::FirstShred => "first_shred",
            Self::CreatedBank => "created_bank",
            Self::Dead => "dead",
        }
    }

    /// Stable index into the capacity bench's per-status counter arrays.
    pub fn idx(self) -> usize {
        match self {
            Self::Processed => 0,
            Self::Confirmed => 1,
            Self::Completed => 2,
            Self::Finalized => 3,
            Self::FirstShred => 4,
            Self::CreatedBank => 5,
            Self::Dead => 6,
        }
    }

    /// Parse a `--primary-status` value (see [`Self::PRIMARY_CHOICES`]).
    pub fn parse_primary(raw: &str) -> Result<Self, String> {
        for choice in Self::PRIMARY_CHOICES {
            if raw == choice {
                return Ok(match choice {
                    "processed" => Self::Processed,
                    "confirmed" => Self::Confirmed,
                    "completed" => Self::Completed,
                    _ => Self::Finalized,
                });
            }
        }
        Err(format!(
            "unknown primary status {raw:?}: expected one of {}",
            Self::PRIMARY_CHOICES.join("|")
        ))
    }
}

impl std::fmt::Display for StatusKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}

impl std::str::FromStr for StatusKey {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Self::parse_primary(raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn wire_values_map_to_comparable_statuses() {
        assert_eq!(StatusKey::from_wire(0), Some(StatusKey::Processed));
        assert_eq!(StatusKey::from_wire(1), Some(StatusKey::Confirmed));
        assert_eq!(StatusKey::from_wire(2), Some(StatusKey::Finalized));
        assert_eq!(StatusKey::from_wire(3), Some(StatusKey::FirstShred));
        assert_eq!(StatusKey::from_wire(4), Some(StatusKey::Completed));
        assert_eq!(StatusKey::from_wire(5), Some(StatusKey::CreatedBank));
        assert_eq!(StatusKey::from_wire(6), Some(StatusKey::Dead));
        assert_eq!(StatusKey::from_wire(7), None);
        assert_eq!(StatusKey::from_wire(-1), None);
    }

    #[test]
    fn primary_parsing_accepts_choices_and_rejects_coverage_only() {
        for choice in StatusKey::PRIMARY_CHOICES {
            assert!(StatusKey::from_str(choice).is_ok(), "{choice}");
        }
        for rejected in ["first_shred", "created_bank", "dead", "Processed", ""] {
            assert!(StatusKey::from_str(rejected).is_err(), "{rejected}");
        }
    }
}
