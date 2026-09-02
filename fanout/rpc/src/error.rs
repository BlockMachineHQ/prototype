//! JSON-RPC 2.0 error object (pre-defined codes only).

use serde::Serialize;
use serde_json::Value;

pub(crate) const PARSE_ERROR: i64 = -32700;
pub(crate) const INVALID_PARAMS: i64 = -32602;
pub(crate) const METHOD_NOT_FOUND: i64 = -32601;
pub(crate) const INTERNAL_ERROR: i64 = -32603;
pub(crate) const KEY_EXCLUDED_FROM_SECONDARY_INDEX: i64 = -32010;
pub(crate) const SCAN_ERROR: i64 = -32012;
pub(crate) const MIN_CONTEXT_SLOT_NOT_REACHED: i64 = -32016;

#[derive(Debug, Serialize)]
pub(crate) struct RpcError {
    pub(crate) code: i64,
    pub(crate) message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) data: Option<Value>,
}

impl RpcError {
    pub(crate) fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }

    pub(crate) fn parse_error() -> Self {
        Self::new(PARSE_ERROR, "Parse error")
    }

    pub(crate) fn invalid_params(message: impl Into<String>) -> Self {
        Self::new(INVALID_PARAMS, message)
    }

    pub(crate) fn method_not_found() -> Self {
        Self::new(METHOD_NOT_FOUND, "Method not found")
    }

    pub(crate) fn internal(message: impl Into<String>) -> Self {
        Self::new(INTERNAL_ERROR, message)
    }

    pub(crate) fn key_excluded(message: impl Into<String>) -> Self {
        Self::new(KEY_EXCLUDED_FROM_SECONDARY_INDEX, message)
    }

    pub(crate) fn scan(message: impl Into<String>) -> Self {
        Self::new(SCAN_ERROR, message)
    }

    pub(crate) fn min_context_slot(current: u64) -> Self {
        let mut error = Self::new(
            MIN_CONTEXT_SLOT_NOT_REACHED,
            "Minimum context slot has not been reached",
        );
        error.data = Some(serde_json::json!({ "contextSlot": current }));
        error
    }
}
