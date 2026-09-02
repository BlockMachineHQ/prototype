//! Axum HTTP server: a single `POST /` endpoint carrying JSON-RPC 2.0.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::extract::rejection::StringRejection;
use axum::response::IntoResponse;
use axum::routing::post;
use serde_json::Value;

use bm_bridge::Bridge;

use crate::error::RpcError;
use crate::methods;

/// Grace period for in-flight requests after a shutdown signal before the
/// serve future is dropped and connections are hard-closed. Graceful drain
/// alone waits for peer connection close, so a stuck client must not be able
/// to block plugin shutdown indefinitely.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

struct ServerState {
    bridge: Arc<Bridge>,
    exit: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
    gpa_active: Arc<AtomicBool>,
}

struct GpaPermit(Arc<AtomicBool>);

struct QueryCancellation(Arc<AtomicBool>);

impl Drop for GpaPermit {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl Drop for QueryCancellation {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

pub(crate) async fn serve(
    listener: tokio::net::TcpListener,
    exit: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
    bridge: Arc<Bridge>,
) {
    let app = Router::new()
        .route("/", post(handle))
        .with_state(Arc::new(ServerState {
            bridge,
            exit: Arc::clone(&exit),
            shutdown: Arc::clone(&shutdown),
            gpa_active: Arc::new(AtomicBool::new(false)),
        }));
    let server = axum::serve(listener, app);
    tokio::select! {
        result = server => {
            if let Err(error) = result {
                tracing::error!(%error, "bm-plugin-rpc server failed");
            }
        }
        () = signal_then_grace(exit, shutdown) => {
            tracing::debug!("bm-plugin-rpc shutdown grace elapsed; forcing close");
        }
    }
}

/// Wait for either the caller's `exit` flag or the private `PluginHandle`
/// shutdown flag (poll cadence mirrors the metrics server's accept poll,
/// `lib/metrics/src/server.rs`), then hold the grace period open for in-flight
/// requests before returning to force the serve future closed.
async fn signal_then_grace(exit: Arc<AtomicBool>, shutdown: Arc<AtomicBool>) {
    loop {
        if exit.load(Ordering::Relaxed) || shutdown.load(Ordering::Relaxed) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    tokio::time::sleep(SHUTDOWN_GRACE).await;
}

/// Parse the request body as a single JSON-RPC 2.0 request (no batch support)
/// and dispatch it. Malformed bodies answer with the JSON-RPC parse error
/// rather than axum's extractor error shape. The body is serialized with
/// serde_json directly (axum runs without its `json` feature to keep
/// Cargo.lock free of new nodes).
async fn handle(
    State(state): State<Arc<ServerState>>,
    body: Result<String, StringRejection>,
) -> impl IntoResponse {
    let response = match body {
        Ok(body) => match serde_json::from_str::<methods::Request>(&body) {
            Ok(request) if request.is_program_accounts() => {
                let id = request.id();
                if state
                    .gpa_active
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                    .is_err()
                {
                    serialize(methods::Response::error(
                        id,
                        RpcError::scan("another getProgramAccounts request is already active"),
                    ))
                } else {
                    let permit = GpaPermit(Arc::clone(&state.gpa_active));
                    let blocking_state = Arc::clone(&state);
                    let cancellation = Arc::new(AtomicBool::new(false));
                    let _cancel_on_drop = QueryCancellation(Arc::clone(&cancellation));
                    match tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        let response =
                            methods::dispatch_cancellable(request, &blocking_state.bridge, &|| {
                                blocking_state.exit.load(Ordering::Relaxed)
                                    || blocking_state.shutdown.load(Ordering::Relaxed)
                                    || cancellation.load(Ordering::Relaxed)
                            });
                        serialize(response)
                    })
                    .await
                    {
                        Ok(body) => body,
                        Err(error) => serialize(methods::Response::error(
                            id,
                            RpcError::internal(format!(
                                "program-account query worker failed: {error}"
                            )),
                        )),
                    }
                }
            }
            Ok(request) => serialize(methods::dispatch(request, &state.bridge)),
            Err(_) => serialize(methods::Response::error(
                Value::Null,
                RpcError::parse_error(),
            )),
        },
        Err(_) => serialize(methods::Response::error(
            Value::Null,
            RpcError::parse_error(),
        )),
    };
    (
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        response,
    )
}

fn serialize(response: methods::Response) -> String {
    serde_json::to_string(&response).unwrap_or_else(|_| {
        r#"{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":null}"#
            .to_string()
    })
}
