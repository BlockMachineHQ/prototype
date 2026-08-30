//! JSON-RPC 2.0 envelope types and the scaffold method table.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::RpcError;

#[derive(Debug, Deserialize)]
pub(crate) struct Request {
    #[allow(dead_code)]
    jsonrpc: Option<String>,
    method: String,
    #[allow(dead_code)]
    params: Option<Value>,
    id: Value,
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

/// Scaffold dispatch: two liveness methods; every bridge-backed method
/// (`getSlot`, `getAccountInfo`, …) lands with `lib/bridge`.
pub(crate) fn dispatch(request: Request) -> Response {
    let id = request.id;
    match request.method.as_str() {
        "getHealth" => Response::ok(id, json!("ok")),
        "getVersion" => Response::ok(
            id,
            json!({ "bm-plugin-rpc": env!("CARGO_PKG_VERSION"), "scaffold": true }),
        ),
        _ => Response::error(id, RpcError::method_not_found()),
    }
}
