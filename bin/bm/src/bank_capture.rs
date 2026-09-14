//! Strict bm commitment-bank transition producer. No RPC polls or lifecycle
//! notifications are evidence here; only `Bridge::publish_bank` changes enter.
//!
//! Main flattens `Config`, calls `start(&bridge, &config)` after bank seeding,
//! monitors `Handle::check`, and consumes `Handle::finish(clean)` after replay
//! has stopped publishing and the complete shutdown outcome is known. Keep the
//! bridge alive through finish. Any early return/Drop aborts without `end`.

use std::fs::{File, OpenOptions};
use std::io::{self, Seek, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bm_bridge::{BankCapture, BankIdentity, BankTransition, Bridge, Commitment};
use solana_hash::Hash;

const CAPACITY: usize = 8_192;
const POLL: Duration = Duration::from_millis(20);

#[derive(clap::Args, Debug, Clone, Default)]
pub struct Config {
    /// Strict bank-transition NDJSON output. Must not exist; parent must exist.
    #[arg(long = "bank-capture", id = "bank_capture", help_heading = "Observability",
        requires_all = ["bank_capture_revision", "bank_capture_window"])]
    pub path: Option<PathBuf>,
    /// Full lowercase Git revision of this bm binary, explicitly supplied.
    #[arg(long = "bank-capture-revision", id = "bank_capture_revision",
        help_heading = "Observability", requires = "bank_capture", value_parser = revision)]
    pub revision: Option<String>,
    /// Shared logical input-window identity, coordinated with the reference.
    #[arg(long = "bank-capture-window", id = "bank_capture_window",
        help_heading = "Observability", requires = "bank_capture", value_parser = nonempty)]
    pub window_id: Option<String>,
}

fn revision(value: &str) -> Result<String, String> {
    if value.len() == 40
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        Ok(value.to_owned())
    } else {
        Err("capture revision must be a full 40-character lowercase Git SHA".into())
    }
}

fn nonempty(value: &str) -> Result<String, String> {
    if value.trim().is_empty() {
        Err("capture window must be nonempty".into())
    } else {
        Ok(value.to_owned())
    }
}

/// Disabled configuration allocates no channel/thread and touches no file.
/// Explicit capture startup failures are returned, never silently disabled.
pub fn start(bridge: &Arc<Bridge>, config: &Config) -> io::Result<Option<Handle>> {
    let (path, revision, window) = match (&config.path, &config.revision, &config.window_id) {
        (None, None, None) => return Ok(None),
        (Some(path), Some(rev), Some(window)) => (
            path,
            revision(rev).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?,
            nonempty(window).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?,
        ),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "bank capture requires path, revision and window together",
            ));
        }
    };
    // Reserve the exact output before attaching source collection. Never append,
    // truncate an existing file, follow an existing symlink, or create parents.
    let mut output = OpenOptions::new().write(true).create_new(true).open(path)?;
    let capture = bridge
        .start_bank_capture(CAPACITY)
        .map_err(io::Error::other)?;
    let run_id = format!(
        "bm-{}-{}",
        timestamp(SystemTime::now())?,
        std::process::id()
    );
    write_begin(&mut output, &capture, &revision, &run_id, &window)?;
    let handle = spawn(output, capture, run_id.clone())?;
    tracing::info!(path = %path.display(), %revision, %run_id, window_id = %window,
        "strict bank capture started; completion requires clean drain");
    Ok(Some(handle))
}

pub struct Handle {
    stop: Option<mpsc::SyncSender<bool>>,
    worker: Option<JoinHandle<io::Result<()>>>,
    failure: Arc<Mutex<Option<String>>>,
}

impl Handle {
    /// Sticky capture failure for main's supervision loop. Evidence failure is
    /// separate from serving/replay health; this module never sets their flags.
    pub fn check(&self) -> io::Result<()> {
        match &*self.failure.lock().unwrap() {
            Some(reason) => Err(io::Error::other(reason.clone())),
            None => Ok(()),
        }
    }

    /// Call exactly once. `clean` authorizes ending this logical window only
    /// after ALL replay/shutdown checks succeeded. False always leaves no end.
    pub fn finish(mut self, clean: bool) -> io::Result<()> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(clean);
        }
        self.worker
            .take()
            .unwrap()
            .join()
            .map_err(|_| io::Error::other("bank capture writer panicked"))?
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        // Disconnect is abort, not clean finish. No global exit flag or replay
        // sender is retained; joining cannot wait for a substrate flush sender.
        self.stop.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn spawn(
    output: impl Output + Send + 'static,
    capture: BankCapture,
    run_id: String,
) -> io::Result<Handle> {
    let (stop, control) = mpsc::sync_channel(1);
    let failure = Arc::new(Mutex::new(None));
    let status = failure.clone();
    let worker = thread::Builder::new().name("bmBankCapture".into()).spawn(move || {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(||
            run(output, capture, &run_id, control)))
            .unwrap_or_else(|_| Err(io::Error::other("bank capture writer panicked")));
        if let Err(error) = &result {
            *status.lock().unwrap() = Some(error.to_string());
            tracing::error!(%error, %run_id, "bank capture incomplete; no valid completion claimed");
        }
        result
    })?;
    Ok(Handle {
        stop: Some(stop),
        worker: Some(worker),
        failure,
    })
}

// File output needs revocation if writing/flushing the end record fails.
// The small private seam also permits deterministic I/O-fault tests.
trait Output: Write {
    fn position(&mut self) -> io::Result<u64>;
    fn truncate(&mut self, length: u64) -> io::Result<()>;
}

impl Output for File {
    fn position(&mut self) -> io::Result<u64> {
        self.stream_position()
    }
    fn truncate(&mut self, length: u64) -> io::Result<()> {
        self.set_len(length)
    }
}

fn run(
    mut output: impl Output,
    mut capture: BankCapture,
    run_id: &str,
    control: mpsc::Receiver<bool>,
) -> io::Result<()> {
    let mut observed = [false; 2];
    loop {
        match control.recv_timeout(POLL) {
            Ok(true) => break,
            Ok(false) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                drop(capture);
                output.flush()?;
                return Err(io::Error::other("bank capture aborted; end omitted"));
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                capture.drain_available(|row| {
                    write_transition(&mut output, run_id, row, &mut observed)
                })?;
                output.flush()?;
            }
        }
    }
    let seq = capture.finish(|row| write_transition(&mut output, run_id, row, &mut observed))?;
    output.flush()?;
    if !observed.into_iter().all(|seen| seen) {
        return Err(io::Error::other(
            "bank capture has no transition for each commitment; end omitted",
        ));
    }
    let end_offset = output.position()?;
    let end = format!(
        "{{\"type\":\"end\",\"run_id\":{},\"seq\":{seq}}}\n",
        quoted(run_id)
    );
    if let Err(error) = output
        .write_all(end.as_bytes())
        .and_then(|()| output.flush())
    {
        // Preserve every successfully drained transition, but revoke even a
        // fully written end whose final flush failed. Never ignore rollback I/O.
        if let Err(revoke) = output.truncate(end_offset).and_then(|()| output.flush()) {
            return Err(io::Error::other(format!(
                "end write/flush failed: {error}; end revocation failed: {revoke}; capture unusable"
            )));
        }
        return Err(error);
    }
    Ok(())
}

fn write_begin(
    output: &mut impl Write,
    capture: &BankCapture,
    revision: &str,
    run_id: &str,
    window: &str,
) -> io::Result<()> {
    let [processed, confirmed] = capture.initial();
    let row = format!(
        concat!(
            "{{\"type\":\"begin\",\"schema\":1,\"node\":\"bm\",",
            "\"revision\":{},\"run_id\":{},\"window_id\":{},",
            "\"semantics\":\"commitment_bank_transitions\",",
            "\"initial\":{{\"processed\":{},\"confirmed\":{}}}}}\n"
        ),
        quoted(revision),
        quoted(run_id),
        quoted(window),
        identity(processed),
        identity(confirmed)
    );
    output.write_all(row.as_bytes())?;
    output.flush()
}

fn write_transition(
    output: &mut impl Write,
    run_id: &str,
    row: BankTransition,
    observed: &mut [bool; 2],
) -> io::Result<()> {
    let index = match row.commitment {
        Commitment::Processed => 0,
        Commitment::Confirmed => 1,
        Commitment::Finalized => {
            return Err(io::Error::other("finalized outside strict capture schema"));
        }
    };
    let line = format!(
        concat!(
            "{{\"type\":\"transition\",\"run_id\":{},\"seq\":{},",
            "\"ts\":{},\"commitment\":{},\"slot\":{},\"bank_hash\":{}}}\n"
        ),
        quoted(run_id),
        row.seq,
        quoted(&timestamp(row.observed_at)?),
        quoted(row.commitment.key()),
        row.bank.slot,
        quoted(&Hash::new_from_array(row.bank.bank_hash).to_string())
    );
    output.write_all(line.as_bytes())?;
    observed[index] = true;
    Ok(())
}

fn identity(bank: BankIdentity) -> String {
    format!(
        "{{\"slot\":{},\"bank_hash\":{}}}",
        bank.slot,
        quoted(&Hash::new_from_array(bank.bank_hash).to_string())
    )
}

fn timestamp(time: SystemTime) -> io::Result<String> {
    let elapsed = time.duration_since(UNIX_EPOCH).map_err(io::Error::other)?;
    Ok(format!(
        "{}.{:09}",
        elapsed.as_secs(),
        elapsed.subsec_nanos()
    ))
}

// The production binary has no serde_json dependency. This is JSON string
// escaping only; producer tests below validate field types and publication order.
fn quoted(value: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{0}'..='\u{1f}' => write!(out, "\\u{:04x}", ch as u32).unwrap(),
            _ => out.push(ch),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use bm_bridge::{
        AccountReadError, BankAccountReader, BankBlockhash, BankSnapshot, BridgeAccount,
    };
    use clap::Parser;

    const REV: &str = "3e516432e5d4029c16ee88c59a9bda02e997cb5a";

    struct Empty;
    impl BankAccountReader for Empty {
        fn get(&self, _: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
            Ok(None)
        }
    }

    fn publish(bridge: &Bridge, level: Commitment, slot: u64, byte: u8) {
        bridge
            .publish_bank(
                level,
                Arc::new(
                    BankSnapshot::new(
                        BankIdentity {
                            slot,
                            bank_hash: [byte; 32],
                        },
                        Some(slot - 1),
                        slot,
                        1_000,
                        vec![BankBlockhash {
                            hash: [byte; 32],
                            last_valid_block_height: slot + 150,
                        }],
                        Arc::new(Empty),
                    )
                    .unwrap(),
                ),
                None,
            )
            .unwrap();
    }

    fn seeded() -> Arc<Bridge> {
        let bridge = Bridge::new();
        publish(&bridge, Commitment::Processed, 10, 1);
        publish(&bridge, Commitment::Confirmed, 9, 2);
        bridge
    }

    fn config(path: PathBuf) -> Config {
        Config {
            path: Some(path),
            revision: Some(REV.into()),
            window_id: Some("fixture".into()),
        }
    }

    #[derive(Default)]
    struct Memory {
        bytes: Arc<Mutex<Vec<u8>>>,
        fail_after: Option<usize>,
        fail_flush: Option<usize>,
        flushes: usize,
        panic_write: bool,
    }
    impl Write for Memory {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            assert!(!self.panic_write, "injected writer panic");
            let mut out = self.bytes.lock().unwrap();
            let count = self
                .fail_after
                .map(|limit| limit.saturating_sub(out.len()).min(bytes.len()))
                .unwrap_or(bytes.len());
            if count == 0 {
                return Err(io::Error::other("injected write failure"));
            }
            out.extend_from_slice(&bytes[..count]);
            Ok(count)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.flushes += 1;
            if self.fail_flush == Some(self.flushes) {
                Err(io::Error::other("injected flush failure"))
            } else {
                Ok(())
            }
        }
    }
    impl Output for Memory {
        fn position(&mut self) -> io::Result<u64> {
            Ok(self.bytes.lock().unwrap().len() as u64)
        }
        fn truncate(&mut self, length: u64) -> io::Result<()> {
            self.bytes.lock().unwrap().truncate(length as usize);
            Ok(())
        }
    }

    fn clean_control() -> mpsc::Receiver<bool> {
        let (tx, rx) = mpsc::sync_channel(1);
        tx.send(true).unwrap();
        rx
    }

    #[test]
    fn cli_requires_explicit_complete_provenance() {
        #[derive(Parser)]
        struct Args {
            #[command(flatten)]
            capture: Config,
        }
        assert!(Args::try_parse_from(["bm"]).unwrap().capture.path.is_none());
        assert!(Args::try_parse_from(["bm", "--bank-capture", "out"]).is_err());
        assert!(Args::try_parse_from(["bm", "--bank-capture-revision", REV]).is_err());
        for bad in [
            "abc",
            "ABCDEF0123456789ABCDEF0123456789ABCDEF0123",
            "g234567890abcdef1234567890abcdef1234567890",
        ] {
            assert!(
                Args::try_parse_from([
                    "bm",
                    "--bank-capture",
                    "out",
                    "--bank-capture-revision",
                    bad,
                    "--bank-capture-window",
                    "window"
                ])
                .is_err()
            );
        }
        assert!(
            Args::try_parse_from([
                "bm",
                "--bank-capture",
                "out",
                "--bank-capture-revision",
                REV,
                "--bank-capture-window",
                "  "
            ])
            .is_err()
        );
        let parsed = Args::try_parse_from([
            "bm",
            "--bank-capture",
            "out",
            "--bank-capture-revision",
            REV,
            "--bank-capture-window",
            "window",
        ])
        .unwrap();
        assert_eq!(parsed.capture.revision.as_deref(), Some(REV));
    }

    #[test]
    fn disabled_capture_and_exclusive_path_fail_before_attaching_source() {
        let bridge = seeded();
        assert!(start(&bridge, &Config::default()).unwrap().is_none());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("capture.ndjson");
        std::fs::write(&path, b"preserved").unwrap();
        assert!(start(&bridge, &config(path.clone())).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"preserved");
        let mut invalid = config(dir.path().join("invalid.ndjson"));
        invalid.revision = Some("bad".into());
        assert!(start(&bridge, &invalid).is_err());
        assert!(!invalid.path.unwrap().exists());
        assert!(start(&bridge, &config(dir.path().join("missing-parent/out"))).is_err());
        // A failed path/provenance check did not reserve source collection.
        assert!(bridge.start_bank_capture(1).is_ok());
    }

    #[test]
    fn actual_publications_finish_and_unclean_or_drop_never_end() {
        for mode in [0, 1, 2] {
            let bridge = seeded();
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("capture.ndjson");
            let mut config = config(path.clone());
            let window = "window-\"\\\n\t\0\u{007f}\u{2028}";
            config.window_id = Some(window.into());
            let handle = start(&bridge, &config).unwrap().unwrap();
            handle.check().unwrap();
            publish(&bridge, Commitment::Processed, 10, 3);
            publish(&bridge, Commitment::Processed, 7, 4);
            publish(&bridge, Commitment::Processed, 10, 1);
            publish(&bridge, Commitment::Processed, 10, 1); // unchanged identity
            publish(&bridge, Commitment::Finalized, 6, 6); // outside capture schema
            publish(&bridge, Commitment::Confirmed, 11, 4);
            match mode {
                0 => handle.finish(true).unwrap(),
                1 => assert!(handle.finish(false).is_err()),
                _ => drop(handle),
            }
            let text = std::fs::read_to_string(&path).unwrap();
            assert_eq!(text.contains("\"type\":\"end\""), mode == 0);
            if mode == 0 {
                assert!(text.ends_with("\"seq\":5}\n"));
                let rows: Vec<serde_json::Value> = text
                    .lines()
                    .map(|line| serde_json::from_str(line).unwrap())
                    .collect();
                assert_eq!(rows.len(), 6);
                assert_eq!(rows[0]["window_id"], window);
                assert_eq!(rows[0]["initial"]["processed"]["slot"], 10);
                assert_eq!(rows[0]["initial"]["confirmed"]["slot"], 9);
                for (index, row) in rows[1..].iter().enumerate() {
                    assert_eq!(row["seq"], index as u64 + 1);
                }
                assert_eq!(rows[1]["slot"], 10);
                assert_eq!(rows[2]["slot"], 7);
                assert_eq!(rows[3]["slot"], 10);
                assert_ne!(rows[1]["bank_hash"], rows[3]["bank_hash"]);
            }
            assert!(
                bridge.start_bank_capture(1).is_ok(),
                "worker detached before join returns"
            );
        }
    }

    #[test]
    fn nonvacuous_and_overflow_requirements_forbid_end() {
        for overflow in [false, true] {
            let bridge = seeded();
            let capture = bridge.start_bank_capture(1).unwrap();
            let mut output = Memory::default();
            let bytes = output.bytes.clone();
            write_begin(&mut output, &capture, REV, "run", "window").unwrap();
            publish(&bridge, Commitment::Processed, 12, 3);
            if overflow {
                publish(&bridge, Commitment::Confirmed, 13, 4);
            }
            assert!(run(output, capture, "run", clean_control()).is_err());
            assert!(
                !String::from_utf8(bytes.lock().unwrap().clone())
                    .unwrap()
                    .contains("\"type\":\"end\"")
            );
        }
    }

    #[test]
    fn write_and_flush_failures_revoke_or_omit_end() {
        for fault in [0, 1, 2, 3] {
            let bridge = seeded();
            let capture = bridge.start_bank_capture(8).unwrap();
            let mut output = Memory::default();
            let bytes = output.bytes.clone();
            write_begin(&mut output, &capture, REV, "run", "window").unwrap();
            publish(&bridge, Commitment::Processed, 12, 3);
            publish(&bridge, Commitment::Confirmed, 13, 4);
            match fault {
                0 => output.fail_after = Some(bytes.lock().unwrap().len() + 10),
                1 => output.fail_flush = Some(2), // drain flush, before end
                2 => output.fail_flush = Some(3), // end flush: must truncate end
                _ => {
                    // Force a partial end write, after both transition rows.
                    let mut copy = Vec::new();
                    for (seq, commitment, slot, byte) in [
                        (1, Commitment::Processed, 12, 3),
                        (2, Commitment::Confirmed, 13, 4),
                    ] {
                        write_transition(
                            &mut copy,
                            "run",
                            BankTransition {
                                seq,
                                commitment,
                                observed_at: SystemTime::now(),
                                bank: BankIdentity {
                                    slot,
                                    bank_hash: [byte; 32],
                                },
                            },
                            &mut [false; 2],
                        )
                        .unwrap();
                    }
                    output.fail_after = Some(bytes.lock().unwrap().len() + copy.len() + 10);
                }
            }
            assert!(run(output, capture, "run", clean_control()).is_err());
            let text = String::from_utf8(bytes.lock().unwrap().clone()).unwrap();
            assert!(!text.contains("\"type\":\"end\""));
        }
    }

    #[test]
    fn writer_failure_and_panic_are_sticky_and_supervised() {
        for panic in [false, true] {
            let bridge = seeded();
            let capture = bridge.start_bank_capture(8).unwrap();
            let mut output = Memory::default();
            let bytes = output.bytes.clone();
            write_begin(&mut output, &capture, REV, "run", "window").unwrap();
            output.fail_after = Some(bytes.lock().unwrap().len());
            output.panic_write = panic;
            let handle = spawn(output, capture, "run".into()).unwrap();
            publish(&bridge, Commitment::Processed, 12, 3);
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while handle.check().is_ok() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "writer failure not supervised"
                );
                thread::sleep(Duration::from_millis(1));
            }
            assert!(handle.check().is_err());
            assert!(handle.finish(true).is_err());
            assert!(
                !String::from_utf8(bytes.lock().unwrap().clone())
                    .unwrap()
                    .contains("\"type\":\"end\"")
            );
        }
    }

    #[test]
    fn json_strings_escape_every_control_quote_and_backslash() {
        assert_eq!(quoted("a\n\"\\\t\0"), "\"a\\u000a\\\"\\\\\\u0009\\u0000\"");
    }

    #[test]
    fn begin_write_or_flush_failure_leaves_incomplete_prefix() {
        for fail_write in [false, true] {
            let bridge = seeded();
            let capture = bridge.start_bank_capture(1).unwrap();
            let mut output = Memory {
                fail_after: fail_write.then_some(10),
                fail_flush: Some(1),
                ..Memory::default()
            };
            assert!(write_begin(&mut output, &capture, REV, "run", "window").is_err());
            assert!(
                !String::from_utf8(output.bytes.lock().unwrap().clone())
                    .unwrap()
                    .contains("\"type\":\"end\"")
            );
            drop(capture);
            assert!(bridge.start_bank_capture(1).is_ok());
        }
    }
}
