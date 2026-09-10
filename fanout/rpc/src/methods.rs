//! JSON-RPC 2.0 envelope types and the bridge-backed method table.
//!
//! Served methods and their sources (see `lib/bridge`):
//!
//! | method | source |
//! |---|---|
//! | `getHealth` / `getVersion` | plugin liveness |
//! | `getSlot` / `getBlockHeight` | pinned commitment bank |
//! | `getLatestBlockhash` / `isBlockhashValid` | pinned bank's recency window |
//! | `getAccountInfo` / `getBalance` | same pin for account AND context |
//! | `getProgramAccounts` | configured durable owner index + committed store |
//!
//! Every other method is method-not-found: bm serves only what it has a
//! source for. `params` accepts the positional array form (`[ {...} ]`) or
//! the named object form; an absent `params` means defaults. Methods whose
//! first parameter is an address or hash (`getAccountInfo`, `getBalance`,
//! `isBlockhashValid`) also accept Agave's positional wire form
//! `["<base58>", { ...config }]` — what solana-cli and Agave clients send.
//! `getAccountInfo` serves `base64` and `base64+zstd` (Agave's level-0
//! stream, plain-base64 fallback on compression failure); every other
//! encoding is invalid params. An absent encoding means base64 — a
//! documented deviation, as Agave defaults to the legacy base58 `Binary`.
//! GPA is a weakly-live durable-tail scan, so `withContext` is refused rather
//! than claiming a bank snapshot. It admits one request at a time, fails stale
//! stores at 32 slots/30 seconds, and caps accumulated projected results at
//! 64 MiB before base64/JSON expansion.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bm_bridge::{
    BankSnapshot, Bridge, BridgeAccount, BridgeProgramAccount, Commitment, ProgramAccountDataSlice,
    ProgramAccountFilter, ProgramAccountReadError,
};
use std::sync::Arc;

use crate::error::RpcError;

const GPA_MAX_RESULT_BYTES: usize = 64 * 1024 * 1024;
const GPA_MAX_STORE_LAG_SLOTS: u64 = 32;
const GPA_MAX_COMMIT_AGE: Duration = Duration::from_secs(30);

#[derive(Debug, Deserialize)]
pub(crate) struct Request {
    #[allow(dead_code)]
    jsonrpc: Option<String>,
    method: String,
    params: Option<Value>,
    id: Value,
}

impl Request {
    pub(crate) fn is_program_accounts(&self) -> bool {
        self.method == "getProgramAccounts"
    }

    pub(crate) fn id(&self) -> Value {
        self.id.clone()
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct Response {
    jsonrpc: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<RpcError>,
    id: Value,
}

impl Response {
    pub(crate) fn ok(id: Value, result: Value) -> Self {
        Self {
            jsonrpc: "2.0",
            result: Some(result),
            error: None,
            id,
        }
    }

    pub(crate) fn error(id: Value, error: RpcError) -> Self {
        Self {
            jsonrpc: "2.0",
            result: None,
            error: Some(error),
            id,
        }
    }
}

/// Preserve the shipped processed default. Unlike Agave's finalized default,
/// it is a wire compatibility choice, not a guessed bank fallback.
fn pin_bank(bridge: &Bridge, config: &Value) -> Result<Arc<BankSnapshot>, RpcError> {
    let level = match config.get("commitment") {
        None | Some(Value::Null) => Commitment::Processed,
        Some(value) => match value.as_str() {
            Some("processed") => Commitment::Processed,
            Some("confirmed") => Commitment::Confirmed,
            Some("finalized") => Commitment::Finalized,
            other => {
                return Err(RpcError::invalid_params(format!(
                    "unsupported commitment {other:?}: expected processed/confirmed/finalized"
                )));
            }
        },
    };
    let minimum = match config.get("minContextSlot") {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.as_u64().ok_or_else(|| {
            RpcError::invalid_params("minContextSlot must be a nonnegative integer")
        })?),
    };
    let bank = bridge
        .pin_bank(level)
        .map_err(|error| RpcError::internal(error.to_string()))?
        .bank;
    if minimum.is_some_and(|minimum| bank.slot() < minimum) {
        let mut error = RpcError::new(-32016, "Minimum context slot has not been reached");
        error.data = Some(json!({ "contextSlot": bank.slot() }));
        return Err(error);
    }
    Ok(bank)
}

/// Positional-or-named params: pull the params object whether the client sent
/// `[ {...} ]` or `{...}` (or nothing).
fn params_object(params: &Option<Value>) -> &Value {
    match params {
        None => &Value::Null,
        Some(Value::Array(items)) => items.first().unwrap_or(&Value::Null),
        Some(other) => other,
    }
}

/// Positional-or-named extraction for a method whose first parameter is a
/// base58 address/hash string (Agave wire form `["<base58>", { ...config }]`):
/// returns the param text (if present) and the config object. The named forms
/// `{ "field": ..., ...config }` and `[{ ... }]` keep the config in the same
/// object that carries the field.
fn value_and_config<'a>(params: &'a Option<Value>, field: &str) -> (Option<&'a str>, &'a Value) {
    match params {
        None => (None, &Value::Null),
        Some(Value::Array(items)) => match items.first() {
            Some(Value::String(text)) => (Some(text), items.get(1).unwrap_or(&Value::Null)),
            first => (
                first
                    .and_then(Value::as_object)
                    .and_then(|object| object.get(field))
                    .and_then(Value::as_str),
                first.unwrap_or(&Value::Null),
            ),
        },
        Some(other) => (other.get(field).and_then(Value::as_str), other),
    }
}

fn pubkey_field(params: &Option<Value>, field: &str) -> Result<[u8; 32], RpcError> {
    let (text, _) = value_and_config(params, field);
    let text =
        text.ok_or_else(|| RpcError::invalid_params(format!("missing required param `{field}`")))?;
    let decoded = bs58::decode(text)
        .into_vec()
        .map_err(|error| RpcError::invalid_params(format!("`{field}` is not base58: {error}")))?;
    decoded
        .try_into()
        .map_err(|_| RpcError::invalid_params(format!("`{field}` must decode to 32 bytes")))
}

/// Account-data encoding for `getAccountInfo`, restricted to the Agave
/// `UiAccountEncoding` surface bm actually serves. Absent means base64 — a
/// documented deviation: Agave defaults to the legacy base58 `Binary`
/// encoding with a 128-byte cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Encoding {
    Base64,
    Base64Zstd,
}

impl Encoding {
    fn parse(value: &Value) -> Result<Self, RpcError> {
        match value.as_str() {
            Some("base64") => Ok(Encoding::Base64),
            Some("base64+zstd") => Ok(Encoding::Base64Zstd),
            other => Err(RpcError::invalid_params(format!(
                "unsupported encoding {other:?}: only base64 and base64+zstd are served"
            ))),
        }
    }

    /// Encode `data` per Agave's `encode_ui_account`: `base64+zstd` uses the
    /// same level-0 stream and falls back to plain base64 on compression
    /// failure, keeping the tag the client should decode with.
    fn encode(self, data: &[u8]) -> (String, &'static str) {
        match self {
            Encoding::Base64 => (BASE64.encode(data), "base64"),
            Encoding::Base64Zstd => match zstd::stream::encode_all(data, 0) {
                Ok(compressed) => (BASE64.encode(compressed), "base64+zstd"),
                Err(_) => (BASE64.encode(data), "base64"),
            },
        }
    }
}

fn encoding_of(config: &Value) -> Result<Encoding, RpcError> {
    match config.get("encoding") {
        None | Some(Value::Null) => Ok(Encoding::Base64),
        Some(value) => Encoding::parse(value),
    }
}

fn account_value(account: &BridgeAccount, encoding: Encoding) -> Value {
    account_value_with_space(account, account.data.len() as u64, encoding)
}

fn account_value_with_space(account: &BridgeAccount, space: u64, encoding: Encoding) -> Value {
    let (data, tag) = encoding.encode(&account.data);
    json!({
        "lamports": account.lamports,
        "owner": bs58::encode(account.owner).into_string(),
        "data": [data, tag],
        "executable": account.executable,
        "rentEpoch": account.rent_epoch,
        "space": space,
    })
}

fn parse_u64_field(value: &Value, field: &str) -> Result<u64, RpcError> {
    value
        .as_u64()
        .ok_or_else(|| RpcError::invalid_params(format!("`{field}` must be an unsigned integer")))
}

fn optional_bool(config: &Value, field: &str, default: bool) -> Result<bool, RpcError> {
    match config.get(field) {
        None | Some(Value::Null) => Ok(default),
        Some(value) => value
            .as_bool()
            .ok_or_else(|| RpcError::invalid_params(format!("`{field}` must be a boolean"))),
    }
}

fn program_filters(config: &Value) -> Result<Vec<ProgramAccountFilter>, RpcError> {
    let Some(values) = config.get("filters").filter(|value| !value.is_null()) else {
        return Ok(Vec::new());
    };
    let values = values
        .as_array()
        .ok_or_else(|| RpcError::invalid_params("`filters` must be an array"))?;
    if values.len() > 4 {
        return Err(RpcError::invalid_params(
            "getProgramAccounts accepts at most 4 filters",
        ));
    }
    values
        .iter()
        .map(|filter| {
            let object = filter
                .as_object()
                .ok_or_else(|| RpcError::invalid_params("each filter must be an object"))?;
            if object.len() != 1 {
                return Err(RpcError::invalid_params(
                    "each filter must contain exactly one filter kind",
                ));
            }
            if let Some(size) = filter.get("dataSize") {
                return Ok(ProgramAccountFilter::DataSize(parse_u64_field(
                    size, "dataSize",
                )?));
            }
            let memcmp = filter
                .get("memcmp")
                .ok_or_else(|| RpcError::invalid_params("unsupported program-account filter"))?;
            let offset = parse_u64_field(
                memcmp
                    .get("offset")
                    .ok_or_else(|| RpcError::invalid_params("memcmp is missing `offset`"))?,
                "memcmp.offset",
            )?;
            let bytes_value = memcmp
                .get("bytes")
                .ok_or_else(|| RpcError::invalid_params("memcmp is missing `bytes`"))?;
            let bytes = match bytes_value {
                Value::String(text) => match memcmp.get("encoding") {
                    None | Some(Value::Null) => bs58::decode(text).into_vec().map_err(|error| {
                        RpcError::invalid_params(format!("memcmp bytes are not base58: {error}"))
                    })?,
                    Some(Value::String(encoding)) if encoding == "base58" => {
                        bs58::decode(text).into_vec().map_err(|error| {
                            RpcError::invalid_params(format!(
                                "memcmp bytes are not base58: {error}"
                            ))
                        })?
                    }
                    Some(Value::String(encoding)) if encoding == "base64" => {
                        BASE64.decode(text).map_err(|error| {
                            RpcError::invalid_params(format!(
                                "memcmp bytes are not base64: {error}"
                            ))
                        })?
                    }
                    other => {
                        return Err(RpcError::invalid_params(format!(
                            "unsupported memcmp encoding {other:?}"
                        )));
                    }
                },
                Value::Array(values) => values
                    .iter()
                    .map(|value| {
                        value
                            .as_u64()
                            .and_then(|byte| u8::try_from(byte).ok())
                            .ok_or_else(|| {
                                RpcError::invalid_params(
                                    "memcmp byte arrays must contain integers from 0 through 255",
                                )
                            })
                    })
                    .collect::<Result<Vec<_>, _>>()?,
                _ => {
                    return Err(RpcError::invalid_params(
                        "memcmp `bytes` must be a string or byte array",
                    ));
                }
            };
            if bytes.len() > 128 {
                return Err(RpcError::invalid_params("memcmp decoded bytes exceed 128"));
            }
            offset.checked_add(bytes.len() as u64).ok_or_else(|| {
                RpcError::invalid_params("memcmp offset plus byte length overflows u64")
            })?;
            Ok(ProgramAccountFilter::Memcmp { offset, bytes })
        })
        .collect()
}

fn program_data_slice(config: &Value) -> Result<Option<ProgramAccountDataSlice>, RpcError> {
    let Some(slice) = config.get("dataSlice").filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    Ok(Some(ProgramAccountDataSlice {
        offset: parse_u64_field(
            slice
                .get("offset")
                .ok_or_else(|| RpcError::invalid_params("dataSlice is missing `offset`"))?,
            "dataSlice.offset",
        )?,
        length: parse_u64_field(
            slice
                .get("length")
                .ok_or_else(|| RpcError::invalid_params("dataSlice is missing `length`"))?,
            "dataSlice.length",
        )?,
    }))
}

fn keyed_account_value(account: BridgeProgramAccount, encoding: Encoding) -> Value {
    json!({
        "pubkey": bs58::encode(account.pubkey).into_string(),
        "account": account_value_with_space(&account.account, account.space, encoding),
    })
}

fn gpa_store_is_fresh(bridge: &Bridge) -> bool {
    let Some(freshness) = bridge.program_account_freshness() else {
        return false;
    };
    bridge
        .view
        .processed_slot()
        .saturating_sub(freshness.completed_store_slot)
        <= GPA_MAX_STORE_LAG_SLOTS
        && freshness.last_commit_age <= GPA_MAX_COMMIT_AGE
}

fn get_program_accounts(
    params: &Option<Value>,
    bridge: &Bridge,
    cancelled: &dyn Fn() -> bool,
) -> Result<Value, RpcError> {
    let (owner_text, config) = value_and_config(params, "programId");
    let owner_text =
        owner_text.ok_or_else(|| RpcError::invalid_params("missing required param `programId`"))?;
    let decoded = bs58::decode(owner_text)
        .into_vec()
        .map_err(|error| RpcError::invalid_params(format!("`programId` is not base58: {error}")))?;
    let owner: [u8; 32] = decoded
        .try_into()
        .map_err(|_| RpcError::invalid_params("`programId` must decode to 32 bytes"))?;
    let encoding = encoding_of(config)?;
    if let Some(commitment) = config.get("commitment").filter(|value| !value.is_null())
        && !matches!(
            commitment.as_str(),
            Some("processed" | "confirmed" | "finalized")
        )
    {
        return Err(RpcError::invalid_params(
            "unsupported commitment: expected processed/confirmed/finalized",
        ));
    }
    let filters = program_filters(config)?;
    let data_slice = program_data_slice(config)?;
    let with_context = optional_bool(config, "withContext", false)?;
    if with_context {
        return Err(RpcError::invalid_params(
            "withContext is unavailable: bm GPA is a weakly-live durable-tail scan, not a bank snapshot",
        ));
    }
    let sort_results = optional_bool(config, "sortResults", true)?;
    let freshness = bridge
        .program_account_freshness()
        .ok_or_else(|| RpcError::scan("program-account reader is not installed"))?;
    if !gpa_store_is_fresh(bridge) {
        return Err(RpcError::scan(
            "program-account store is stale: maximum lag is 32 slots and maximum commit age is 30 seconds",
        ));
    }
    if let Some(minimum) = config
        .get("minContextSlot")
        .filter(|value| !value.is_null())
    {
        let minimum = parse_u64_field(minimum, "minContextSlot")?;
        if freshness.completed_store_slot < minimum {
            return Err(RpcError::min_context_slot(freshness.completed_store_slot));
        }
    }

    let mut accounts = Vec::new();
    let stale = AtomicBool::new(false);
    let result = bridge.visit_program_accounts(
        &owner,
        &filters,
        data_slice,
        Some(GPA_MAX_RESULT_BYTES),
        &mut || {
            let fresh = gpa_store_is_fresh(bridge);
            stale.fetch_or(!fresh, Ordering::Relaxed);
            fresh && !cancelled()
        },
        &mut |account| {
            accounts.push(account);
            !cancelled()
        },
    );
    let result = match result {
        Ok(result) => result,
        Err(ProgramAccountReadError::UnindexedOwner { .. }) => {
            return Err(RpcError::key_excluded(format!(
                "program owner {owner_text} is not indexed; add --gpa-index and restart"
            )));
        }
        Err(ProgramAccountReadError::InvalidFilter(reason)) => {
            return Err(RpcError::invalid_params(reason));
        }
        Err(error) => return Err(RpcError::scan(error.reason())),
    };
    if !result.completed {
        if stale.load(Ordering::Relaxed) {
            return Err(RpcError::scan(
                "program-account store became stale during the scan",
            ));
        }
        return Err(RpcError::scan("program-account scan cancelled"));
    }
    if sort_results {
        if cancelled() {
            return Err(RpcError::scan("program-account scan cancelled"));
        }
        if !gpa_store_is_fresh(bridge) {
            return Err(RpcError::scan(
                "program-account store became stale during response construction",
            ));
        }
        accounts.sort_unstable_by_key(|account| account.pubkey);
    }
    if !gpa_store_is_fresh(bridge) {
        return Err(RpcError::scan(
            "program-account store became stale during response construction",
        ));
    }
    let mut encoded_accounts = Vec::with_capacity(accounts.len());
    for account in accounts {
        if cancelled() {
            return Err(RpcError::scan("program-account scan cancelled"));
        }
        if !gpa_store_is_fresh(bridge) {
            return Err(RpcError::scan(
                "program-account store became stale during response construction",
            ));
        }
        encoded_accounts.push(keyed_account_value(account, encoding));
    }
    if !gpa_store_is_fresh(bridge) {
        return Err(RpcError::scan(
            "program-account store became stale during response construction",
        ));
    }
    Ok(json!(encoded_accounts))
}

pub(crate) fn dispatch(request: Request, bridge: &Bridge) -> Response {
    dispatch_cancellable(request, bridge, &|| false)
}

pub(crate) fn dispatch_cancellable(
    request: Request,
    bridge: &Bridge,
    cancelled: &dyn Fn() -> bool,
) -> Response {
    let id = request.id;
    let method = request.method.as_str();
    let params = &request.params;
    match method {
        "getHealth" => Response::ok(id, json!("ok")),
        "getVersion" => Response::ok(id, json!({ "bm-plugin-rpc": env!("CARGO_PKG_VERSION") })),
        "getSlot" => match pin_bank(bridge, params_object(params)) {
            Ok(bank) => Response::ok(id, json!(bank.slot())),
            Err(error) => Response::error(id, error),
        },
        "getBlockHeight" => match pin_bank(bridge, params_object(params)) {
            Ok(bank) => Response::ok(id, json!(bank.block_height())),
            Err(error) => Response::error(id, error),
        },
        "getLatestBlockhash" => match pin_bank(bridge, params_object(params)) {
            Ok(bank) => {
                let entry = bank.latest_blockhash();
                Response::ok(
                    id,
                    json!({
                        "context": { "slot": bank.slot() },
                        "value": {
                            "slot": bank.slot(),
                            "blockhash": bs58::encode(entry.hash).into_string(),
                            "lastValidBlockHeight": entry.last_valid_block_height,
                        }
                    }),
                )
            }
            Err(error) => Response::error(id, error),
        },
        "isBlockhashValid" => {
            let (text, config) = value_and_config(params, "blockhash");
            let text = match text {
                Some(text) => text,
                None => {
                    return Response::error(
                        id,
                        RpcError::invalid_params("missing required param `blockhash`"),
                    );
                }
            };
            let decoded = match bs58::decode(text).into_vec() {
                Ok(decoded) => decoded,
                Err(error) => {
                    return Response::error(
                        id,
                        RpcError::invalid_params(format!("blockhash is not base58: {error}")),
                    );
                }
            };
            let hash: [u8; 32] = match decoded.try_into() {
                Ok(hash) => hash,
                Err(_) => {
                    return Response::error(
                        id,
                        RpcError::invalid_params("blockhash must decode to 32 bytes"),
                    );
                }
            };
            let bank = match pin_bank(bridge, config) {
                Ok(bank) => bank,
                Err(error) => return Response::error(id, error),
            };
            let valid = bank.is_blockhash_valid(&hash);
            Response::ok(
                id,
                json!({
                    "context": { "slot": bank.slot() },
                    "value": valid,
                }),
            )
        }
        "getAccountInfo" => {
            let (_, config) = value_and_config(params, "pubkey");
            let encoding = match encoding_of(config) {
                Ok(encoding) => encoding,
                Err(error) => return Response::error(id, error),
            };
            let bank = match pin_bank(bridge, config) {
                Ok(bank) => bank,
                Err(error) => return Response::error(id, error),
            };
            match pubkey_field(params, "pubkey") {
                Ok(pubkey) => match bank.account(&pubkey) {
                    Ok(account) => Response::ok(
                        id,
                        json!({
                            "context": { "slot": bank.slot() },
                            "value": account.as_ref().map(|account| account_value(account, encoding)),
                        }),
                    ),
                    Err(error) => Response::error(
                        id,
                        RpcError::internal(format!(
                            "account store read failed: {}",
                            error.reason()
                        )),
                    ),
                },
                Err(error) => Response::error(id, error),
            }
        }
        "getBalance" => {
            let (_, config) = value_and_config(params, "pubkey");
            let bank = match pin_bank(bridge, config) {
                Ok(bank) => bank,
                Err(error) => return Response::error(id, error),
            };
            match pubkey_field(params, "pubkey") {
                Ok(pubkey) => match bank.account(&pubkey) {
                    Ok(account) => Response::ok(
                        id,
                        json!({
                            "context": { "slot": bank.slot() },
                            "value": account.map(|account| account.lamports).unwrap_or(0),
                        }),
                    ),
                    Err(error) => Response::error(
                        id,
                        RpcError::internal(format!(
                            "account store read failed: {}",
                            error.reason()
                        )),
                    ),
                },
                Err(error) => Response::error(id, error),
            }
        }
        "getProgramAccounts" => match get_program_accounts(params, bridge, cancelled) {
            Ok(value) => Response::ok(id, value),
            Err(error) => Response::error(id, error),
        },
        _ => Response::error(id, RpcError::method_not_found()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use bm_bridge::{AccountReadError, BankAccountReader, BankBlockhash, BankIdentity};
    use bm_bridge::{ProgramAccountFreshness, ProgramAccountReader, ProgramAccountVisitResult};

    struct Fixed {
        account: Option<BridgeAccount>,
    }

    impl BankAccountReader for Fixed {
        fn get(&self, _pubkey: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
            Ok(self.account.clone())
        }
    }

    struct FixedProgram;

    impl ProgramAccountReader for FixedProgram {
        fn freshness(&self) -> ProgramAccountFreshness {
            ProgramAccountFreshness {
                completed_store_slot: 39,
                last_commit_age: std::time::Duration::from_millis(5),
            }
        }

        fn visit(
            &self,
            owner: &[u8; 32],
            filters: &[ProgramAccountFilter],
            data_slice: Option<ProgramAccountDataSlice>,
            _max_result_bytes: Option<usize>,
            should_continue: &mut dyn FnMut() -> bool,
            visitor: &mut dyn FnMut(BridgeProgramAccount) -> bool,
        ) -> Result<ProgramAccountVisitResult, ProgramAccountReadError> {
            if owner[0] == 0 {
                return Err(ProgramAccountReadError::UnindexedOwner { owner: *owner });
            }
            let mut visited = 0;
            let mut completed = true;
            for (pubkey, full_data) in [([2; 32], b"abcxyz".as_slice()), ([1; 32], b"abcdef")] {
                if !should_continue() {
                    completed = false;
                    break;
                }
                let matches = filters.iter().all(|filter| match filter {
                    ProgramAccountFilter::DataSize(size) => *size == full_data.len() as u64,
                    ProgramAccountFilter::Memcmp { offset, bytes } => {
                        usize::try_from(*offset).ok().and_then(|start| {
                            full_data.get(start..start.saturating_add(bytes.len()))
                        }) == Some(bytes.as_slice())
                    }
                });
                if !matches {
                    continue;
                }
                let data = match data_slice {
                    None => full_data.to_vec(),
                    Some(slice) => usize::try_from(slice.offset)
                        .ok()
                        .and_then(|start| full_data.get(start..))
                        .map(|tail| {
                            let length = usize::try_from(slice.length).unwrap_or(usize::MAX);
                            tail[..tail.len().min(length)].to_vec()
                        })
                        .unwrap_or_default(),
                };
                visited += 1;
                if !visitor(BridgeProgramAccount {
                    pubkey,
                    modification_slot: 38,
                    account: BridgeAccount {
                        lamports: 7,
                        rent_epoch: 3,
                        owner: *owner,
                        executable: false,
                        data,
                    },
                    space: full_data.len() as u64,
                }) {
                    completed = false;
                    break;
                }
            }
            Ok(ProgramAccountVisitResult {
                accounts_visited: visited,
                completed,
                completed_store_slot: 39,
                last_commit_age: std::time::Duration::from_millis(5),
            })
        }
    }

    struct Failing;

    impl BankAccountReader for Failing {
        fn get(&self, _pubkey: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
            Err(AccountReadError::Store("corrupt slab".to_owned()))
        }
    }

    fn request(method: &str, params: Option<Value>) -> Request {
        serde_json::from_str(
            &serde_json::to_string(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": method,
                "params": params,
            }))
            .unwrap(),
        )
        .unwrap()
    }

    fn result(request: Request, bridge: &Bridge) -> Value {
        match dispatch(request, bridge) {
            Response {
                result: Some(value),
                error: None,
                ..
            } => value,
            other => panic!("expected ok result, got {other:?}"),
        }
    }

    fn error_code(request: Request, bridge: &Bridge) -> i64 {
        match dispatch(request, bridge) {
            Response {
                error: Some(error), ..
            } => error.code,
            other => panic!("expected error, got {other:?}"),
        }
    }

    fn publish(bridge: &Bridge, level: Commitment, slot: u64, reader: Arc<dyn BankAccountReader>) {
        bridge
            .publish_bank(
                level,
                Arc::new(
                    BankSnapshot::new(
                        BankIdentity {
                            slot,
                            bank_hash: [slot as u8; 32],
                        },
                        Some(slot - 1),
                        1000 + slot - 42,
                        1_000_000,
                        vec![BankBlockhash {
                            hash: if slot == 42 {
                                [0xAB; 32]
                            } else {
                                [slot as u8; 32]
                            },
                            last_valid_block_height: 1150 + slot - 42,
                        }],
                        reader,
                    )
                    .unwrap(),
                ),
                None,
            )
            .unwrap();
    }

    fn populated_bridge() -> Arc<Bridge> {
        let bridge = Bridge::new();
        for (level, slot) in [
            (Commitment::Processed, 42),
            (Commitment::Confirmed, 41),
            (Commitment::Finalized, 40),
        ] {
            publish(
                &bridge,
                level,
                slot,
                Arc::new(Fixed {
                    account: Some(BridgeAccount {
                        lamports: slot - 35,
                        rent_epoch: 3,
                        owner: [9; 32],
                        executable: false,
                        data: vec![1, 2, 3, 4],
                    }),
                }),
            );
        }
        assert!(
            bridge
                .install_program_accounts(Arc::new(FixedProgram))
                .is_ok()
        );
        bridge
    }

    #[test]
    fn get_slot_maps_commitment_levels_to_published_banks() {
        let bridge = populated_bridge();
        assert_eq!(result(request("getSlot", None), &bridge), json!(42));
        assert_eq!(
            result(
                request("getSlot", Some(json!([{ "commitment": "confirmed" }]))),
                &bridge
            ),
            json!(41)
        );
        assert_eq!(
            result(
                request("getSlot", Some(json!({ "commitment": "finalized" }))),
                &bridge
            ),
            json!(40)
        );
        assert_eq!(
            error_code(
                request("getSlot", Some(json!([{ "commitment": "weird" }]))),
                &bridge
            ),
            -32602
        );
    }

    #[test]
    fn blockhash_methods_serve_the_ring() {
        let bridge = populated_bridge();
        let latest = result(request("getLatestBlockhash", None), &bridge);
        assert_eq!(latest["value"]["slot"], json!(42));
        assert_eq!(latest["value"]["lastValidBlockHeight"], json!(1150));
        assert_eq!(
            latest["value"]["blockhash"],
            json!(bs58::encode([0xAB; 32]).into_string())
        );

        let hash = bs58::encode([0xAB; 32]).into_string();
        let valid = result(
            request("isBlockhashValid", Some(json!([{ "blockhash": hash }]))),
            &bridge,
        );
        assert_eq!(valid["value"], json!(true));
        let other = bs58::encode([0xCD; 32]).into_string();
        let invalid = result(
            request("isBlockhashValid", Some(json!([{ "blockhash": other }]))),
            &bridge,
        );
        assert_eq!(invalid["value"], json!(false));
    }

    #[test]
    fn account_methods_serve_pinned_reads() {
        let bridge = populated_bridge();
        let pubkey = bs58::encode([1; 32]).into_string();
        let info = result(
            request(
                "getAccountInfo",
                Some(json!([{ "pubkey": pubkey, "encoding": "base64" }])),
            ),
            &bridge,
        );
        assert_eq!(info["value"]["lamports"], json!(7));
        assert_eq!(info["value"]["space"], json!(4));
        assert_eq!(
            info["value"]["data"],
            json!([BASE64.encode([1, 2, 3, 4]), "base64"])
        );

        let balance = result(
            request("getBalance", Some(json!([{ "pubkey": pubkey }]))),
            &bridge,
        );
        assert_eq!(balance["value"], json!(7));

        // A missing bank is unavailable, NOT account absence or a zero balance.
        let bare = Bridge::new();
        let info = error_code(
            request("getAccountInfo", Some(json!([{ "pubkey": pubkey }]))),
            &bare,
        );
        assert_eq!(info, -32603);
        let balance = error_code(
            request("getBalance", Some(json!([{ "pubkey": pubkey }]))),
            &bare,
        );
        assert_eq!(balance, -32603);
    }

    #[test]
    fn store_read_failures_answer_internal_error_not_absence() {
        // A failing reader must surface as an error for both account
        // methods — never conflated with a nonexistent account.
        let bridge = Bridge::new();
        publish(&bridge, Commitment::Processed, 42, Arc::new(Failing));
        let pubkey = bs58::encode([1; 32]).into_string();
        assert_eq!(
            error_code(
                request("getAccountInfo", Some(json!([{ "pubkey": pubkey }]))),
                &bridge
            ),
            -32603
        );
        assert_eq!(
            error_code(
                request("getBalance", Some(json!([{ "pubkey": pubkey.clone() }]))),
                &bridge
            ),
            -32603
        );

        // Absence stays a plain result: null info, zero balance.
        let absent = Bridge::new();
        publish(
            &absent,
            Commitment::Processed,
            42,
            Arc::new(Fixed { account: None }),
        );
        let info = result(
            request("getAccountInfo", Some(json!([{ "pubkey": pubkey }]))),
            &absent,
        );
        assert_eq!(info["value"], Value::Null);
        let balance = result(
            request("getBalance", Some(json!([{ "pubkey": pubkey }]))),
            &absent,
        );
        assert_eq!(balance["value"], json!(0));
    }

    #[test]
    fn positional_params_match_the_agave_wire_form() {
        // solana-cli and Agave clients send `["<base58>", { ...config }]`, not
        // the named form. All three address/hash methods must parse it.
        let bridge = populated_bridge();
        let pubkey = bs58::encode([1; 32]).into_string();

        let info = result(
            request(
                "getAccountInfo",
                Some(json!([pubkey, { "encoding": "base64" }])),
            ),
            &bridge,
        );
        assert_eq!(info["value"]["lamports"], json!(7));
        assert_eq!(info["value"]["space"], json!(4));

        // Config omitted entirely.
        let balance = result(request("getBalance", Some(json!([pubkey]))), &bridge);
        assert_eq!(balance["value"], json!(7));

        let hash = bs58::encode([0xAB; 32]).into_string();
        let valid = result(
            request(
                "isBlockhashValid",
                Some(json!([hash, { "commitment": "processed" }])),
            ),
            &bridge,
        );
        assert_eq!(valid["value"], json!(true));

        // The encoding guard still applies inside a positional config object.
        assert_eq!(
            error_code(
                request(
                    "getAccountInfo",
                    Some(json!([pubkey, { "encoding": "jsonParsed" }])),
                ),
                &bridge,
            ),
            -32602
        );

        // Missing/invalid positional values stay invalid-params, never a panic
        // or a wrong-method answer.
        assert_eq!(
            error_code(request("getAccountInfo", Some(json!([{}]))), &bridge),
            -32602
        );
        assert_eq!(
            error_code(request("getBalance", Some(json!([]))), &bridge),
            -32602
        );
        assert_eq!(
            error_code(request("isBlockhashValid", Some(json!(["!!!"]))), &bridge,),
            -32602
        );
    }

    #[test]
    fn account_info_serves_base64_zstd() {
        // solana-cli 4.x clients request `base64+zstd` by default: the payload
        // must be a zstd frame of the account data, tagged exactly as Agave
        // tags it, with `space` still the uncompressed length.
        let bridge = populated_bridge();
        let pubkey = bs58::encode([1; 32]).into_string();

        let positional = result(
            request(
                "getAccountInfo",
                Some(json!([pubkey, { "encoding": "base64+zstd" }])),
            ),
            &bridge,
        );
        let named = result(
            request(
                "getAccountInfo",
                Some(json!([{ "pubkey": pubkey, "encoding": "base64+zstd" }])),
            ),
            &bridge,
        );
        for info in [positional, named] {
            assert_eq!(info["value"]["data"][1], json!("base64+zstd"));
            assert_eq!(info["value"]["space"], json!(4));
            let decoded = BASE64
                .decode(info["value"]["data"][0].as_str().unwrap())
                .unwrap();
            let data = zstd::stream::decode_all(decoded.as_slice()).unwrap();
            assert_eq!(data, vec![1, 2, 3, 4]);
        }

        // Other Agave encodings stay rejected: bm has no base58/json parsers.
        for encoding in ["base58", "jsonParsed", "binary"] {
            assert_eq!(
                error_code(
                    request(
                        "getAccountInfo",
                        Some(json!([pubkey, { "encoding": encoding }])),
                    ),
                    &bridge,
                ),
                -32602
            );
        }
    }

    #[test]
    fn every_state_query_uses_commitment_and_checks_minimum_context() {
        let bridge = populated_bridge();
        // Mutating legacy watermarks must not influence any query.
        bridge.view.advance_processed_slot(999);
        bridge.view.set_block_height(999);
        let pubkey = bs58::encode([1; 32]).into_string();
        for (commitment, slot) in [("processed", 42), ("confirmed", 41), ("finalized", 40)] {
            let config = json!({ "commitment": commitment, "minContextSlot": slot });
            assert_eq!(
                result(request("getSlot", Some(json!([config]))), &bridge),
                slot
            );
            assert_eq!(
                result(request("getBlockHeight", Some(json!([config]))), &bridge),
                1000 + slot - 42
            );
            let latest = result(request("getLatestBlockhash", Some(config.clone())), &bridge);
            assert_eq!(latest["context"]["slot"], slot);
            assert_eq!(latest["value"]["lastValidBlockHeight"], 1150 + slot - 42);
            let hash = latest["value"]["blockhash"].clone();
            let valid = result(
                request("isBlockhashValid", Some(json!([hash, config]))),
                &bridge,
            );
            assert_eq!(valid["context"]["slot"], slot);
            assert_eq!(valid["value"], true);
            let other = bs58::encode([0xAB; 32]).into_string();
            let valid = result(
                request("isBlockhashValid", Some(json!([other, config]))),
                &bridge,
            );
            assert_eq!(valid["value"], commitment == "processed");
            for method in ["getAccountInfo", "getBalance"] {
                let value = result(request(method, Some(json!([pubkey, config]))), &bridge);
                assert_eq!(value["context"]["slot"], slot);
                let balance = if method == "getBalance" {
                    &value["value"]
                } else {
                    &value["value"]["lamports"]
                };
                assert_eq!(*balance, slot - 35);
                let named = result(
                    request(
                        method,
                        Some(json!({ "pubkey": pubkey, "commitment": commitment })),
                    ),
                    &bridge,
                );
                assert_eq!(named, value);
            }
        }

        for method in [
            "getSlot",
            "getBlockHeight",
            "getLatestBlockhash",
            "isBlockhashValid",
            "getAccountInfo",
            "getBalance",
        ] {
            let argument = bs58::encode([1; 32]).into_string();
            for (config, expected) in [
                (json!({ "commitment": "invalid" }), -32602),
                (
                    json!({ "commitment": "confirmed", "minContextSlot": 42 }),
                    -32016,
                ),
                (json!({ "minContextSlot": -1 }), -32602),
            ] {
                let params =
                    if matches!(method, "getSlot" | "getBlockHeight" | "getLatestBlockhash") {
                        json!([config])
                    } else {
                        json!([argument, config])
                    };
                assert_eq!(
                    error_code(request(method, Some(params)), &bridge),
                    expected,
                    "{method}"
                );
            }
        }
        let error = dispatch(
            request("getSlot", Some(json!({ "minContextSlot": 43 }))),
            &bridge,
        )
        .error
        .unwrap();
        assert_eq!(error.data, Some(json!({ "contextSlot": 42 })));
    }

    #[test]
    fn account_and_context_keep_one_pin_while_selection_changes() {
        use std::sync::Barrier;
        struct Blocking {
            entered: Arc<Barrier>,
            resume: Arc<Barrier>,
        }
        impl BankAccountReader for Blocking {
            fn get(&self, _: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
                self.entered.wait();
                self.resume.wait();
                Ok(Some(BridgeAccount {
                    lamports: 7,
                    rent_epoch: 0,
                    owner: [1; 32],
                    executable: false,
                    data: vec![7],
                }))
            }
        }
        for method in ["getAccountInfo", "getBalance"] {
            for level in [
                Commitment::Processed,
                Commitment::Confirmed,
                Commitment::Finalized,
            ] {
                let bridge = Bridge::new();
                let entered = Arc::new(Barrier::new(2));
                let resume = Arc::new(Barrier::new(2));
                publish(
                    &bridge,
                    level,
                    42,
                    Arc::new(Blocking {
                        entered: entered.clone(),
                        resume: resume.clone(),
                    }),
                );
                let query = std::thread::spawn({
                    let bridge = bridge.clone();
                    move || {
                        result(
                            request(
                                method,
                                Some(
                                    json!([bs58::encode([1; 32]).into_string(), { "commitment": level.key() }]),
                                ),
                            ),
                            &bridge,
                        )
                    }
                });
                entered.wait();
                publish(&bridge, level, 50, Arc::new(Fixed { account: None }));
                bridge.view.advance_processed_slot(100);
                resume.wait();
                let response = query.join().unwrap();
                assert_eq!(response["context"]["slot"], 42);
                assert_eq!(
                    if method == "getBalance" {
                        &response["value"]
                    } else {
                        &response["value"]["lamports"]
                    },
                    &json!(7)
                );
                assert_eq!(bridge.pin_bank(level).unwrap().bank.slot(), 50);
            }
        }
    }

    #[test]
    fn program_accounts_filters_projects_and_preserves_space() {
        let bridge = populated_bridge();
        let owner = bs58::encode([8; 32]).into_string();
        let memcmp = bs58::encode(b"def").into_string();
        let value = result(
            request(
                "getProgramAccounts",
                Some(json!([owner.clone(), {
                    "encoding": "base64",
                    "filters": [
                        { "dataSize": 6 },
                        { "memcmp": { "offset": 3, "bytes": memcmp } }
                    ],
                    "dataSlice": { "offset": 4, "length": 99 }
                }])),
            ),
            &bridge,
        );
        assert_eq!(value.as_array().unwrap().len(), 1);
        assert_eq!(value[0]["account"]["space"], json!(6));
        assert_eq!(
            value[0]["account"]["data"],
            json!([BASE64.encode(b"ef"), "base64"])
        );
        let null_options = result(
            request(
                "getProgramAccounts",
                Some(json!([owner, {
                    "encoding": "base64",
                    "filters": null,
                    "dataSlice": null,
                    "minContextSlot": null
                }])),
            ),
            &bridge,
        );
        assert_eq!(null_options.as_array().unwrap().len(), 2);
    }

    #[test]
    fn program_accounts_refuses_bad_admission_and_filters() {
        let bridge = populated_bridge();
        let owner = bs58::encode([8; 32]).into_string();
        assert_eq!(
            error_code(
                request(
                    "getProgramAccounts",
                    Some(json!([owner, { "minContextSlot": 40 }])),
                ),
                &bridge,
            ),
            -32016
        );
        assert_eq!(
            error_code(
                request(
                    "getProgramAccounts",
                    Some(json!([owner, { "withContext": true }])),
                ),
                &bridge,
            ),
            -32602
        );
        assert_eq!(
            error_code(
                request(
                    "getProgramAccounts",
                    Some(json!([owner, { "filters": [
                        { "dataSize": 1 }, { "dataSize": 2 }, { "dataSize": 3 },
                        { "dataSize": 4 }, { "dataSize": 5 }
                    ] }])),
                ),
                &bridge,
            ),
            -32602
        );
        for config in [
            json!({ "withContext": "yes" }),
            json!({ "sortResults": 1 }),
            json!({ "filters": [{ "dataSize": 6, "memcmp": { "offset": 0, "bytes": "" } }] }),
            json!({ "filters": [{ "memcmp": { "offset": 0, "bytes": "", "encoding": 1 } }] }),
        ] {
            assert_eq!(
                error_code(
                    request("getProgramAccounts", Some(json!([owner.clone(), config]))),
                    &bridge,
                ),
                -32602
            );
        }
        let oversized = bs58::encode(vec![1; 129]).into_string();
        assert_eq!(
            error_code(
                request(
                    "getProgramAccounts",
                    Some(json!([owner, { "filters": [{ "memcmp": {
                        "offset": 0, "bytes": oversized
                    }}] }])),
                ),
                &bridge,
            ),
            -32602
        );
        let unindexed = bs58::encode([0; 32]).into_string();
        assert_eq!(
            error_code(
                request("getProgramAccounts", Some(json!([unindexed]))),
                &bridge,
            ),
            -32010
        );
    }

    #[test]
    fn unknown_methods_stay_not_found() {
        let bridge = populated_bridge();
        assert_eq!(error_code(request("getBlock", None), &bridge), -32601);
        assert_eq!(
            error_code(
                request("getAccountInfo", Some(json!([{ "pubkey": "!!!" }]))),
                &bridge
            ),
            -32602
        );
    }
}
