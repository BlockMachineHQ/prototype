//! End-to-end smoke test over a real socket: spawn, JSON-RPC round trip,
//! unknown-method error path, and clean Drop shutdown.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::Value;

fn post(addr: SocketAddr, body: &str) -> String {
    ureq::post(&format!("http://{addr}/"))
        .set("Content-Type", "application/json")
        .send_string(body)
        .expect("http round trip")
        .into_string()
        .expect("response body")
}

#[test]
fn get_health_and_version_round_trip() {
    let exit = Arc::new(AtomicBool::new(false));
    let handle = bm_plugin_rpc::spawn(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        Arc::clone(&exit),
    )
    .expect("spawn rpc plugin");
    let addr = handle.local_addr();
    assert!(addr.port() != 0);

    let response: Value = serde_json::from_str(&post(
        addr,
        r#"{"jsonrpc":"2.0","id":1,"method":"getHealth"}"#,
    ))
    .unwrap();
    assert_eq!(response["result"], "ok");
    assert_eq!(response["id"], 1);
    assert!(response.get("error").is_none());

    let response: Value = serde_json::from_str(&post(
        addr,
        r#"{"jsonrpc":"2.0","id":2,"method":"getVersion"}"#,
    ))
    .unwrap();
    assert_eq!(response["result"]["bm-plugin-rpc"], "0.1.0");

    let response: Value = serde_json::from_str(&post(
        addr,
        r#"{"jsonrpc":"2.0","id":3,"method":"getSlot"}"#,
    ))
    .unwrap();
    assert_eq!(response["error"]["code"], -32601);

    let response: Value = serde_json::from_str(&post(addr, "not json")).unwrap();
    assert_eq!(response["error"]["code"], -32700);
    assert_eq!(response["id"], Value::Null);

    drop(handle);
    assert!(!exit.load(Ordering::Relaxed));
}
