//! End-to-end smoke test over a real socket: spawn, JSON-RPC round trip,
//! bridge-backed queries, error paths, and clean Drop shutdown.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};

use bm_bridge::{
    AccountReadError, BankAccountReader, BankBlockhash, BankIdentity, BankSnapshot, Bridge,
    BridgeAccount, BridgeProgramAccount, Commitment, ProgramAccountDataSlice, ProgramAccountFilter,
    ProgramAccountFreshness, ProgramAccountReadError, ProgramAccountReader,
    ProgramAccountVisitResult,
};
use serde_json::Value;

fn post(addr: SocketAddr, body: &str) -> String {
    ureq::post(&format!("http://{addr}/"))
        .set("Content-Type", "application/json")
        .send_string(body)
        .expect("http round trip")
        .into_string()
        .expect("response body")
}

/// Odd-first-byte pubkeys exist; `0x02`-prefixed keys simulate a store
/// read failure.
struct Fixed;

impl BankAccountReader for Fixed {
    fn get(&self, pubkey: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
        if pubkey[0] == 2 {
            return Err(AccountReadError::Store("corrupt slab".to_owned()));
        }
        Ok((pubkey[0] & 1 == 1).then(|| BridgeAccount {
            lamports: 5,
            rent_epoch: 0,
            owner: [2; 32],
            executable: false,
            data: vec![9, 9],
        }))
    }
}

impl ProgramAccountReader for Fixed {
    fn freshness(&self) -> ProgramAccountFreshness {
        ProgramAccountFreshness {
            completed_store_slot: 76,
            last_commit_age: std::time::Duration::from_millis(1),
        }
    }

    fn visit(
        &self,
        owner: &[u8; 32],
        _filters: &[ProgramAccountFilter],
        _data_slice: Option<ProgramAccountDataSlice>,
        _max_result_bytes: Option<usize>,
        should_continue: &mut dyn FnMut() -> bool,
        visitor: &mut dyn FnMut(BridgeProgramAccount) -> bool,
    ) -> Result<ProgramAccountVisitResult, ProgramAccountReadError> {
        let completed = should_continue()
            && visitor(BridgeProgramAccount {
                pubkey: [3; 32],
                modification_slot: 76,
                account: BridgeAccount {
                    lamports: 9,
                    rent_epoch: 0,
                    owner: *owner,
                    executable: false,
                    data: vec![1, 2],
                },
                space: 2,
            });
        Ok(ProgramAccountVisitResult {
            accounts_visited: u64::from(completed),
            completed,
            completed_store_slot: 76,
            last_commit_age: std::time::Duration::from_millis(1),
        })
    }
}

struct BlockingProgram {
    entered: SyncSender<()>,
    release: Mutex<Receiver<()>>,
}

impl ProgramAccountReader for BlockingProgram {
    fn freshness(&self) -> ProgramAccountFreshness {
        ProgramAccountFreshness {
            completed_store_slot: 1,
            last_commit_age: std::time::Duration::ZERO,
        }
    }

    fn visit(
        &self,
        _owner: &[u8; 32],
        _filters: &[ProgramAccountFilter],
        _data_slice: Option<ProgramAccountDataSlice>,
        _max_result_bytes: Option<usize>,
        should_continue: &mut dyn FnMut() -> bool,
        _visitor: &mut dyn FnMut(BridgeProgramAccount) -> bool,
    ) -> Result<ProgramAccountVisitResult, ProgramAccountReadError> {
        self.entered.send(()).unwrap();
        self.release.lock().unwrap().recv().unwrap();
        Ok(ProgramAccountVisitResult {
            accounts_visited: 0,
            completed: should_continue(),
            completed_store_slot: 1,
            last_commit_age: std::time::Duration::ZERO,
        })
    }
}

#[test]
fn health_version_and_bridge_queries_round_trip() {
    let exit = Arc::new(AtomicBool::new(false));
    let bridge = Bridge::new();
    bridge
        .publish_bank(
            Commitment::Processed,
            Arc::new(
                BankSnapshot::new(
                    BankIdentity {
                        slot: 77,
                        bank_hash: [7; 32],
                    },
                    Some(75),
                    300,
                    1_000,
                    vec![BankBlockhash {
                        hash: [9; 32],
                        last_valid_block_height: 450,
                    }],
                    Arc::new(Fixed),
                )
                .unwrap(),
            ),
            None,
        )
        .unwrap();
    bridge.view.advance_processed_slot(77);
    bridge.view.set_root_slot(77);
    bridge.view.set_block_height(300);
    let reader = Arc::new(Fixed);
    assert!(bridge.install_program_accounts(reader).is_ok());
    let handle = bm_plugin_rpc::spawn(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        Arc::clone(&exit),
        bridge,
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

    // Bridge-backed view query.
    let response: Value = serde_json::from_str(&post(
        addr,
        r#"{"jsonrpc":"2.0","id":3,"method":"getSlot"}"#,
    ))
    .unwrap();
    assert_eq!(response["result"], 77);

    let response: Value = serde_json::from_str(&post(
        addr,
        r#"{"jsonrpc":"2.0","id":4,"method":"getBlockHeight"}"#,
    ))
    .unwrap();
    assert_eq!(response["result"], 300);

    // Pinned-bank account read: odd-first-byte pubkeys exist in the fake reader.
    let pubkey = bs58::encode([1; 32]).into_string();
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":5,"method":"getBalance","params":[{{"pubkey":"{pubkey}"}}]}}"#
    );
    let response: Value = serde_json::from_str(&post(addr, &body)).unwrap();
    assert_eq!(response["result"]["value"], 5);
    assert_eq!(response["result"]["context"]["slot"], 77);

    // A store read failure answers an internal error, not absence.
    let failing = bs58::encode([2; 32]).into_string();
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":7,"method":"getAccountInfo","params":[{{"pubkey":"{failing}"}}]}}"#
    );
    let response: Value = serde_json::from_str(&post(addr, &body)).unwrap();
    assert_eq!(response["error"]["code"], -32603);

    let owner = bs58::encode([8; 32]).into_string();
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":8,"method":"getProgramAccounts","params":["{owner}",{{"encoding":"base64"}}]}}"#
    );
    let response: Value = serde_json::from_str(&post(addr, &body)).unwrap();
    assert_eq!(response["result"].as_array().unwrap().len(), 1);
    assert_eq!(response["result"][0]["account"]["lamports"], 9);
    assert_eq!(response["result"][0]["account"]["space"], 2);

    // Unknown method stays method-not-found.
    let response: Value = serde_json::from_str(&post(
        addr,
        r#"{"jsonrpc":"2.0","id":6,"method":"getBlock"}"#,
    ))
    .unwrap();
    assert_eq!(response["error"]["code"], -32601);

    let response: Value = serde_json::from_str(&post(addr, "not json")).unwrap();
    assert_eq!(response["error"]["code"], -32700);
    assert_eq!(response["id"], Value::Null);

    drop(handle);
    assert!(!exit.load(Ordering::Relaxed));
}

#[test]
fn program_account_lane_is_fail_fast_and_does_not_block_health() {
    let exit = Arc::new(AtomicBool::new(false));
    let bridge = Bridge::new();
    let (entered_tx, entered_rx) = sync_channel(0);
    let (release_tx, release_rx) = sync_channel(0);
    assert!(
        bridge
            .install_program_accounts(Arc::new(BlockingProgram {
                entered: entered_tx,
                release: Mutex::new(release_rx),
            }))
            .is_ok()
    );
    let handle = bm_plugin_rpc::spawn(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        Arc::clone(&exit),
        bridge,
    )
    .unwrap();
    let addr = handle.local_addr();
    let owner = bs58::encode([8; 32]).into_string();
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"getProgramAccounts","params":["{owner}",{{"encoding":"base64"}}]}}"#
    );
    let first_body = body.clone();
    let first = std::thread::spawn(move || post(addr, &first_body));
    entered_rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap();

    let health: Value = serde_json::from_str(&post(
        addr,
        r#"{"jsonrpc":"2.0","id":2,"method":"getHealth"}"#,
    ))
    .unwrap();
    assert_eq!(health["result"], "ok");
    let overloaded: Value = serde_json::from_str(&post(addr, &body)).unwrap();
    assert_eq!(overloaded["error"]["code"], -32012);

    release_tx.send(()).unwrap();
    let completed: Value = serde_json::from_str(&first.join().unwrap()).unwrap();
    assert_eq!(completed["result"], serde_json::json!([]));
    drop(handle);
    assert!(!exit.load(Ordering::Relaxed));
}
