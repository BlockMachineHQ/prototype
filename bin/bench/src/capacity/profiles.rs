//! Capacity profiles: the sellable user personas the bench models, each
//! mapping a fleet level to a concrete mix of virtual users.

use bm_stream::proto::geyser::SubscribeRequest;
use bm_stream::proto::geyser::SubscribeRequestFilterAccounts;
use bm_stream::proto::geyser::SubscribeRequestFilterAccountsFilter;
use bm_stream::proto::geyser::SubscribeRequestFilterAccountsFilterMemcmp;
use bm_stream::proto::geyser::SubscribeRequestFilterSlots;
use bm_stream::proto::geyser::subscribe_request_filter_accounts_filter::Filter as FilterOneof;
use bm_stream::proto::geyser::subscribe_request_filter_accounts_filter_memcmp::Data as MemcmpData;

use crate::status::StatusKey;

/// The SPL Token program owner — the heaviest realistic owner filter (every
/// token-account write on mainnet). Overridable with `--owner`.
pub const DEFAULT_OWNER: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";

/// A hot, always-changing account for single-account watches and RPC reads:
/// the USDC mint. Overridable with `--account`.
pub const DEFAULT_ACCOUNT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

/// One profile's decomposition of a level into virtual-user kinds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetMix {
    /// Slot-stream subscribers (gate+root only).
    pub slots: usize,
    /// Slot-stream subscribers with `interslot_updates` (every phase).
    pub slots_interslot: usize,
    /// Owner-filter account subscribers (heavy fan-out).
    pub accounts_owner: usize,
    /// memcmp-filter account subscribers (filter-cost probe).
    pub accounts_memcmp: usize,
    /// Single-account watchers (light).
    pub accounts_one: usize,
    /// Unary gRPC pollers.
    pub grpc_pollers: usize,
    /// JSON-RPC pollers.
    pub rpc_pollers: usize,
}

impl FleetMix {
    fn total_subscribers(&self) -> usize {
        self.slots
            + self.slots_interslot
            + self.accounts_owner
            + self.accounts_memcmp
            + self.accounts_one
    }

    pub fn subscriber_count(&self) -> usize {
        self.total_subscribers()
    }
}

/// The profiles, ordered as documented in the runbook.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Profile {
    Slots,
    SlotsInterslot,
    AccountsOwner,
    AccountsMemcmp,
    AccountsOne,
    GrpcPoll,
    RpcPoll,
    Mixed,
}

impl Profile {
    pub const NAMES: [&'static str; 8] = [
        "slots",
        "slots-interslot",
        "accounts-owner",
        "accounts-memcmp",
        "accounts-one",
        "grpc-poll",
        "rpc-poll",
        "mixed",
    ];

    pub fn parse(raw: &str) -> Result<Self, String> {
        for name in Self::NAMES {
            if raw == name {
                return Ok(match name {
                    "slots" => Self::Slots,
                    "slots-interslot" => Self::SlotsInterslot,
                    "accounts-owner" => Self::AccountsOwner,
                    "accounts-memcmp" => Self::AccountsMemcmp,
                    "accounts-one" => Self::AccountsOne,
                    "grpc-poll" => Self::GrpcPoll,
                    "rpc-poll" => Self::RpcPoll,
                    _ => Self::Mixed,
                });
            }
        }
        Err(format!(
            "unknown profile {raw:?}: expected one of {}",
            Self::NAMES.join("|")
        ))
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Slots => "slots",
            Self::SlotsInterslot => "slots-interslot",
            Self::AccountsOwner => "accounts-owner",
            Self::AccountsMemcmp => "accounts-memcmp",
            Self::AccountsOne => "accounts-one",
            Self::GrpcPoll => "grpc-poll",
            Self::RpcPoll => "rpc-poll",
            Self::Mixed => "mixed",
        }
    }

    /// Whether the profile needs the gRPC endpoint at all.
    pub fn wants_grpc(self) -> bool {
        !matches!(self, Self::RpcPoll)
    }

    /// Whether the profile needs the JSON-RPC endpoint.
    pub fn wants_rpc(self) -> bool {
        matches!(self, Self::RpcPoll | Self::Mixed)
    }

    /// The status whose slot-gap distribution the SLO evaluates: processed
    /// when the profile subscribes interslot (processed only arrives then),
    /// confirmed otherwise.
    pub fn primary_status(self) -> StatusKey {
        if matches!(self, Self::SlotsInterslot | Self::Mixed) {
            StatusKey::Processed
        } else {
            StatusKey::Confirmed
        }
    }

    /// Decompose one level's client count into a VU mix. Fixed ratios for
    /// `mixed` (40/20/20/20) approximate a plausible paying-customer blend;
    /// single-kind profiles are all-one-kind.
    pub fn mix(self, level: usize) -> FleetMix {
        let n = level;
        match self {
            Self::Slots => FleetMix {
                slots: n,
                ..FleetMix::ZERO
            },
            Self::SlotsInterslot => FleetMix {
                slots_interslot: n,
                ..FleetMix::ZERO
            },
            Self::AccountsOwner => FleetMix {
                accounts_owner: n,
                ..FleetMix::ZERO
            },
            Self::AccountsMemcmp => FleetMix {
                accounts_memcmp: n,
                ..FleetMix::ZERO
            },
            Self::AccountsOne => FleetMix {
                accounts_one: n,
                ..FleetMix::ZERO
            },
            Self::GrpcPoll => FleetMix {
                grpc_pollers: n,
                ..FleetMix::ZERO
            },
            Self::RpcPoll => FleetMix {
                rpc_pollers: n,
                ..FleetMix::ZERO
            },
            Self::Mixed => FleetMix {
                slots: n * 40 / 100,
                slots_interslot: n * 10 / 100,
                accounts_owner: n * 10 / 100,
                accounts_one: n * 10 / 100,
                grpc_pollers: n * 15 / 100,
                rpc_pollers: n * 15 / 100,
                ..FleetMix::ZERO
            },
        }
    }
}

impl FleetMix {
    pub const ZERO: FleetMix = FleetMix {
        slots: 0,
        slots_interslot: 0,
        accounts_owner: 0,
        accounts_memcmp: 0,
        accounts_one: 0,
        grpc_pollers: 0,
        rpc_pollers: 0,
    };
}

/// What one subscriber VU subscribes to.
#[derive(Clone, Debug)]
pub enum SubscriptionKind {
    Slots { interslot: bool },
    AccountsOwner { owner: String },
    AccountsMemcmp { owner: String },
    AccountsOne { pubkey: String },
}

impl SubscriptionKind {
    /// Build the wire request for this subscriber.
    pub fn request(&self) -> SubscribeRequest {
        match self {
            Self::Slots { interslot } => SubscribeRequest {
                slots: std::collections::HashMap::from([(
                    "capacity".to_owned(),
                    SubscribeRequestFilterSlots {
                        filter_by_commitment: None,
                        interslot_updates: Some(*interslot),
                    },
                )]),
                ..Default::default()
            },
            Self::AccountsOwner { owner } => SubscribeRequest {
                accounts: std::collections::HashMap::from([(
                    "owner".to_owned(),
                    SubscribeRequestFilterAccounts {
                        owner: vec![owner.clone()],
                        ..Default::default()
                    },
                )]),
                ..Default::default()
            },
            Self::AccountsMemcmp { owner } => SubscribeRequest {
                accounts: std::collections::HashMap::from([(
                    "memcmp".to_owned(),
                    SubscribeRequestFilterAccounts {
                        owner: vec![owner.clone()],
                        filters: vec![SubscribeRequestFilterAccountsFilter {
                            filter: Some(FilterOneof::Memcmp(
                                SubscribeRequestFilterAccountsFilterMemcmp {
                                    offset: 0,
                                    data: Some(MemcmpData::Base64("AAAAAA==".to_owned())),
                                },
                            )),
                        }],
                        ..Default::default()
                    },
                )]),
                ..Default::default()
            },
            Self::AccountsOne { pubkey } => SubscribeRequest {
                accounts: std::collections::HashMap::from([(
                    "one".to_owned(),
                    SubscribeRequestFilterAccounts {
                        account: vec![pubkey.clone()],
                        ..Default::default()
                    },
                )]),
                ..Default::default()
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profiles_parse_and_reject() {
        for name in Profile::NAMES {
            assert_eq!(Profile::parse(name).unwrap().name(), name);
        }
        for bad in ["", "slot", "accounts", "MIXED"] {
            assert!(Profile::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn single_kind_profiles_fill_the_level() {
        let mix = Profile::Slots.mix(50);
        assert_eq!(mix.slots, 50);
        assert_eq!(mix.subscriber_count(), 50);
        let mix = Profile::AccountsOwner.mix(50);
        assert_eq!(mix.accounts_owner, 50);
        let mix = Profile::RpcPoll.mix(50);
        assert_eq!(mix.rpc_pollers, 50);
        assert_eq!(mix.subscriber_count(), 0);
    }

    #[test]
    fn mixed_splits_and_sums_close_to_level() {
        let mix = Profile::Mixed.mix(100);
        assert_eq!(mix.slots, 40);
        assert!(mix.slots_interslot + mix.accounts_owner + mix.accounts_one > 0);
        assert_eq!(
            mix.slots
                + mix.slots_interslot
                + mix.accounts_owner
                + mix.accounts_one
                + mix.grpc_pollers
                + mix.rpc_pollers,
            100
        );
    }

    #[test]
    fn primary_status_follows_interslot_availability() {
        assert_eq!(Profile::Slots.primary_status(), StatusKey::Confirmed);
        assert_eq!(
            Profile::SlotsInterslot.primary_status(),
            StatusKey::Processed
        );
        assert_eq!(Profile::Mixed.primary_status(), StatusKey::Processed);
    }

    #[test]
    fn account_requests_carry_their_filters() {
        let req = SubscriptionKind::AccountsOwner {
            owner: DEFAULT_OWNER.to_owned(),
        }
        .request();
        assert_eq!(req.accounts.len(), 1);
        assert_eq!(
            req.accounts.get("owner").map(|f| f.owner.clone()),
            Some(vec![DEFAULT_OWNER.to_owned()])
        );

        let req = SubscriptionKind::AccountsMemcmp {
            owner: DEFAULT_OWNER.to_owned(),
        }
        .request();
        let filter = req.accounts.get("memcmp").unwrap();
        assert_eq!(filter.filters.len(), 1);
        assert!(matches!(
            filter.filters[0].filter,
            Some(
                bm_stream::proto::geyser::subscribe_request_filter_accounts_filter::Filter::Memcmp(
                    _
                )
            )
        ));

        let req = SubscriptionKind::AccountsOne {
            pubkey: DEFAULT_ACCOUNT.to_owned(),
        }
        .request();
        assert_eq!(
            req.accounts.get("one").map(|f| f.account.clone()),
            Some(vec![DEFAULT_ACCOUNT.to_owned()])
        );
    }

    #[test]
    fn slots_request_sets_interslot() {
        let req = SubscriptionKind::Slots { interslot: true }.request();
        assert_eq!(
            req.slots.get("capacity").and_then(|f| f.interslot_updates),
            Some(true)
        );
        let req = SubscriptionKind::Slots { interslot: false }.request();
        assert_eq!(
            req.slots.get("capacity").and_then(|f| f.interslot_updates),
            Some(false)
        );
    }
}
