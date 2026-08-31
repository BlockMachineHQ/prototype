//! Server-side account-subscription filters.
//!
//! Each Yellowstone `SubscribeRequestFilterAccounts` in a `SubscribeRequest`
//! is compiled ONCE at subscription start into an [`AccountFilter`]; the
//! forwarder then evaluates the compiled matchers against every
//! [`AccountUpdate`] in each bridge batch. Yellowstone matching semantics:
//! within one named filter, pubkey-list, owner-list, and every data condition
//! must ALL match (AND); an update is delivered once, tagged with the names
//! of every filter that matched it. A filter with no conditions matches
//! everything (the firehose — allowed; bridge eviction bounds a too-slow
//! firehose consumer).
//!
//! bm's documented deviations (see `service.rs`): updates are net per-slot
//! state with no transaction attribution, so `nonempty_txn_signature == true`
//! matches nothing rather than being refused — refusing would break clients
//! that legitimately combine it with other conditions.

use std::collections::HashSet;

use bm_bridge::AccountUpdate;
use tonic::Status;

use crate::proto::geyser::SubscribeRequestFilterAccounts;
use crate::proto::geyser::subscribe_request_filter_accounts_filter::Filter as FilterOneof;
use crate::proto::geyser::subscribe_request_filter_accounts_filter_lamports::Cmp as LamportsCmp;
use crate::proto::geyser::subscribe_request_filter_accounts_filter_memcmp::Data as MemcmpData;

/// One compiled named accounts filter.
#[derive(Debug, Clone)]
pub struct AccountFilter {
    name: String,
    /// `account`: base58 pubkey allowlist. `None` = unconstrained.
    accounts: Option<HashSet<[u8; 32]>>,
    /// `owner`: base58 owner allowlist. `None` = unconstrained.
    owners: Option<HashSet<[u8; 32]>>,
    /// Data/lamports conditions — every one must match.
    conditions: Vec<Condition>,
    /// `nonempty_txn_signature`: bm updates never carry a signature, so a
    /// filter requiring one can never match.
    requires_txn_signature: bool,
}

/// A single compiled data/lamports condition.
#[derive(Debug, Clone)]
enum Condition {
    /// `memcmp`: byte slice at `offset` must equal `bytes` (no match when
    /// `offset + bytes.len()` exceeds the data length).
    Memcmp {
        offset: usize,
        bytes: Vec<u8>,
    },
    /// `datasize`: exact data length.
    Datasize(u64),
    LamportsEq(u64),
    LamportsNe(u64),
    LamportsLt(u64),
    LamportsGt(u64),
}

impl Condition {
    fn matches(&self, update: &AccountUpdate) -> bool {
        match self {
            Condition::Memcmp { offset, bytes } => update
                .data
                .len()
                .checked_sub(*offset)
                .is_some_and(|available| {
                    available >= bytes.len()
                        && &update.data[*offset..*offset + bytes.len()] == bytes.as_slice()
                }),
            Condition::Datasize(size) => update.data.len() as u64 == *size,
            Condition::LamportsEq(v) => update.lamports == *v,
            Condition::LamportsNe(v) => update.lamports != *v,
            Condition::LamportsLt(v) => update.lamports < *v,
            Condition::LamportsGt(v) => update.lamports > *v,
        }
    }
}

impl AccountFilter {
    /// Compile one named filter. Every decode failure or unsupported
    /// condition is a loud `InvalidArgument` at subscription start — never a
    /// silently-ignored condition.
    pub fn compile(name: &str, filter: &SubscribeRequestFilterAccounts) -> Result<Self, Status> {
        if filter.cuckoo_accounts_filter.is_some() {
            return Err(Status::invalid_argument(format!(
                "accounts filter '{name}': cuckoo_accounts_filter is not supported"
            )));
        }
        let accounts = decode_pubkey_set(name, "account", &filter.account)?;
        let owners = decode_pubkey_set(name, "owner", &filter.owner)?;
        let mut conditions = Vec::with_capacity(filter.filters.len());
        for sub in &filter.filters {
            conditions.push(compile_condition(name, sub)?);
        }
        Ok(Self {
            name: name.to_owned(),
            accounts,
            owners,
            conditions,
            requires_txn_signature: filter.nonempty_txn_signature == Some(true),
        })
    }

    /// The client-supplied filter name (reported back on each match).
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Whether `update` matches this filter (AND of all conditions).
    pub fn matches(&self, update: &AccountUpdate) -> bool {
        if self.requires_txn_signature {
            return false;
        }
        if let Some(accounts) = &self.accounts
            && !accounts.contains(&update.pubkey)
        {
            return false;
        }
        if let Some(owners) = &self.owners
            && !owners.contains(&update.owner)
        {
            return false;
        }
        self.conditions
            .iter()
            .all(|condition| condition.matches(update))
    }
}

fn compile_condition(
    name: &str,
    sub: &crate::proto::geyser::SubscribeRequestFilterAccountsFilter,
) -> Result<Condition, Status> {
    match &sub.filter {
        Some(FilterOneof::Memcmp(memcmp)) => compile_memcmp(name, memcmp),
        Some(FilterOneof::Datasize(size)) => Ok(Condition::Datasize(*size)),
        Some(FilterOneof::TokenAccountState(_)) => Err(Status::invalid_argument(format!(
            "accounts filter '{name}': token_account_state is not supported"
        ))),
        Some(FilterOneof::Lamports(lamports)) => compile_lamports(name, lamports),
        None => Err(Status::invalid_argument(format!(
            "accounts filter '{name}': an accounts sub-filter without a condition is invalid"
        ))),
    }
}

fn compile_memcmp(
    name: &str,
    memcmp: &crate::proto::geyser::SubscribeRequestFilterAccountsFilterMemcmp,
) -> Result<Condition, Status> {
    let bytes = match &memcmp.data {
        Some(MemcmpData::Bytes(bytes)) => bytes.clone(),
        Some(MemcmpData::Base58(text)) => bs58::decode(text).into_vec().map_err(|error| {
            Status::invalid_argument(format!(
                "accounts filter '{name}': memcmp base58 is not valid base58: {error}"
            ))
        })?,
        Some(MemcmpData::Base64(text)) => {
            use base64::Engine as _;
            base64::engine::general_purpose::STANDARD
                .decode(text.as_bytes())
                .map_err(|error| {
                    Status::invalid_argument(format!(
                        "accounts filter '{name}': memcmp base64 is not valid base64: {error}"
                    ))
                })?
        }
        None => {
            return Err(Status::invalid_argument(format!(
                "accounts filter '{name}': memcmp without a data variant is invalid"
            )));
        }
    };
    usize::try_from(memcmp.offset)
        .map(|offset| Condition::Memcmp { offset, bytes })
        .map_err(|_| {
            Status::invalid_argument(format!(
                "accounts filter '{name}': memcmp offset {} does not fit the platform",
                memcmp.offset
            ))
        })
}

fn compile_lamports(
    name: &str,
    lamports: &crate::proto::geyser::SubscribeRequestFilterAccountsFilterLamports,
) -> Result<Condition, Status> {
    match &lamports.cmp {
        Some(LamportsCmp::Eq(v)) => Ok(Condition::LamportsEq(*v)),
        Some(LamportsCmp::Ne(v)) => Ok(Condition::LamportsNe(*v)),
        Some(LamportsCmp::Lt(v)) => Ok(Condition::LamportsLt(*v)),
        Some(LamportsCmp::Gt(v)) => Ok(Condition::LamportsGt(*v)),
        None => Err(Status::invalid_argument(format!(
            "accounts filter '{name}': lamports condition without a comparison is invalid"
        ))),
    }
}

fn decode_pubkey_set(
    name: &str,
    field: &str,
    values: &[String],
) -> Result<Option<HashSet<[u8; 32]>>, Status> {
    if values.is_empty() {
        return Ok(None);
    }
    let set = values
        .iter()
        .map(|value| {
            let bytes = bs58::decode(value).into_vec().map_err(|error| {
                Status::invalid_argument(format!(
                    "accounts filter '{name}': {field} entry is not valid base58: {error}"
                ))
            })?;
            let pubkey: [u8; 32] = bytes.try_into().map_err(|_| {
                Status::invalid_argument(format!(
                    "accounts filter '{name}': {field} entry must decode to 32 bytes"
                ))
            })?;
            Ok(pubkey)
        })
        .collect::<Result<HashSet<[u8; 32]>, Status>>()?;
    Ok(Some(set))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::geyser::SubscribeRequestFilterAccountsFilter;
    use crate::proto::geyser::SubscribeRequestFilterAccountsFilterLamports;
    use crate::proto::geyser::SubscribeRequestFilterAccountsFilterMemcmp;
    use crate::proto::geyser::subscribe_request_filter_accounts_filter_memcmp;

    fn update(owner: [u8; 32], lamports: u64, data: &[u8]) -> AccountUpdate {
        AccountUpdate {
            pubkey: [1; 32],
            lamports,
            owner,
            executable: false,
            rent_epoch: 0,
            data: std::sync::Arc::from(data.to_vec().into_boxed_slice()),
            write_version: 0,
        }
    }

    fn filter() -> SubscribeRequestFilterAccounts {
        SubscribeRequestFilterAccounts::default()
    }

    #[test]
    fn empty_filter_matches_everything() {
        let compiled = AccountFilter::compile("all", &filter()).expect("compiles");
        assert!(compiled.matches(&update([7; 32], 0, &[])));
        assert!(compiled.matches(&update([9; 32], 1_000, &[1, 2, 3])));
    }

    #[test]
    fn owner_and_pubkey_lists_are_allowlists() {
        let owner = bs58::encode([7; 32]).into_string();
        let mut f = filter();
        f.owner = vec![owner];
        let compiled = AccountFilter::compile("owners", &f).expect("compiles");
        assert!(compiled.matches(&update([7; 32], 1, &[])));
        assert!(!compiled.matches(&update([8; 32], 1, &[])));

        let pubkey = bs58::encode([1; 32]).into_string();
        let mut f = filter();
        f.account = vec![pubkey, "not-a-pubkey!".to_string()];
        assert!(
            AccountFilter::compile("bad", &f).is_err(),
            "invalid base58 fails loud"
        );
    }

    #[test]
    fn memcmp_matches_slice_and_rejects_out_of_range() {
        let mut f = filter();
        f.filters = vec![
            SubscribeRequestFilterAccountsFilter {
                filter: Some(FilterOneof::Memcmp(
                    SubscribeRequestFilterAccountsFilterMemcmp {
                        offset: 2,
                        data: Some(
                            subscribe_request_filter_accounts_filter_memcmp::Data::Bytes(vec![
                                9, 9,
                            ]),
                        ),
                    },
                )),
            },
            SubscribeRequestFilterAccountsFilter {
                filter: Some(FilterOneof::Datasize(4)),
            },
        ];
        let compiled = AccountFilter::compile("data", &f).expect("compiles");
        assert!(compiled.matches(&update([7; 32], 0, &[0, 0, 9, 9])));
        assert!(
            !compiled.matches(&update([7; 32], 0, &[0, 0, 9, 8])),
            "bytes"
        );
        assert!(
            !compiled.matches(&update([7; 32], 0, &[0, 9, 9])),
            "datasize"
        );
        assert!(
            !compiled.matches(&update([7; 32], 0, &[0, 0, 9])),
            "short data"
        );
    }

    #[test]
    fn memcmp_base58_and_base64_decode_at_compile_time() {
        let payload = vec![1, 2, 3];
        let b58 = bs58::encode(&payload).into_string();
        let b64 = {
            use base64::Engine as _;
            base64::engine::general_purpose::STANDARD.encode(&payload)
        };
        for data in [
            subscribe_request_filter_accounts_filter_memcmp::Data::Base58(b58),
            subscribe_request_filter_accounts_filter_memcmp::Data::Base64(b64),
        ] {
            let mut f = filter();
            f.filters = vec![SubscribeRequestFilterAccountsFilter {
                filter: Some(FilterOneof::Memcmp(
                    SubscribeRequestFilterAccountsFilterMemcmp {
                        offset: 0,
                        data: Some(data),
                    },
                )),
            }];
            let compiled = AccountFilter::compile("enc", &f).expect("compiles");
            assert!(compiled.matches(&update([7; 32], 0, &[1, 2, 3])));
            assert!(!compiled.matches(&update([7; 32], 0, &[1, 2, 4])));
        }

        let mut f = filter();
        f.filters = vec![SubscribeRequestFilterAccountsFilter {
            filter: Some(FilterOneof::Memcmp(
                SubscribeRequestFilterAccountsFilterMemcmp {
                    offset: 0,
                    data: Some(
                        subscribe_request_filter_accounts_filter_memcmp::Data::Base64(
                            "!!".to_string(),
                        ),
                    ),
                },
            )),
        }];
        assert!(AccountFilter::compile("bad64", &f).is_err());
    }

    #[test]
    fn lamports_comparisons() {
        let lamports = |v: u64| SubscribeRequestFilterAccountsFilterLamports {
            cmp: Some(
                crate::proto::geyser::subscribe_request_filter_accounts_filter_lamports::Cmp::Gt(v),
            ),
        };
        let mut f = filter();
        f.filters = vec![SubscribeRequestFilterAccountsFilter {
            filter: Some(FilterOneof::Lamports(lamports(10))),
        }];
        let compiled = AccountFilter::compile("gt", &f).expect("compiles");
        assert!(compiled.matches(&update([7; 32], 11, &[])));
        assert!(!compiled.matches(&update([7; 32], 10, &[])));

        let empty = SubscribeRequestFilterAccountsFilterLamports { cmp: None };
        let mut f = filter();
        f.filters = vec![SubscribeRequestFilterAccountsFilter {
            filter: Some(FilterOneof::Lamports(empty)),
        }];
        assert!(AccountFilter::compile("nocmp", &f).is_err());
    }

    #[test]
    fn nonempty_txn_signature_matches_nothing() {
        let mut f = filter();
        f.nonempty_txn_signature = Some(true);
        let compiled = AccountFilter::compile("sig", &f).expect("compiles");
        assert!(!compiled.matches(&update([7; 32], 1, &[])));
    }

    #[test]
    fn token_account_state_and_cuckoo_are_refused() {
        let mut f = filter();
        f.filters = vec![SubscribeRequestFilterAccountsFilter {
            filter: Some(FilterOneof::TokenAccountState(true)),
        }];
        assert!(AccountFilter::compile("token", &f).is_err());

        let mut f = filter();
        f.cuckoo_accounts_filter = Some(crate::proto::geyser::CuckooFilter::default());
        assert!(AccountFilter::compile("cuckoo", &f).is_err());
    }
}
