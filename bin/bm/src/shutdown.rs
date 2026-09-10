//! Interactive confirmation is separate from checkpoint authorization. Signals
//! only request the existing graceful path; none authorize persistence or force
//! termination. Other terminating signals retain their OS disposition.

use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};
use signal_hook::iterator::{Handle, Signals};

const CONFIRM_WINDOW: Duration = Duration::from_secs(2);

#[derive(Debug, PartialEq, Eq)]
enum Action {
    Confirm,
    Stop,
    AlreadyStopping,
}

#[derive(Default)]
struct Policy {
    armed_at: Option<Instant>,
    stopping: bool,
}

impl Policy {
    fn receive(&mut self, signal: i32, now: Instant) -> Action {
        if self.stopping {
            return Action::AlreadyStopping;
        }
        if signal == SIGINT
            && !self
                .armed_at
                .is_some_and(|armed| now.duration_since(armed) <= CONFIRM_WINDOW)
        {
            self.armed_at = Some(now);
            return Action::Confirm;
        }
        self.stopping = true;
        self.armed_at = None;
        Action::Stop
    }
}

pub(crate) struct SignalGuard {
    handle: Handle,
    thread: Option<JoinHandle<()>>,
}

impl Drop for SignalGuard {
    fn drop(&mut self) {
        self.handle.close();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

pub(crate) fn install(exit: Arc<AtomicBool>, shutdown: Sender<()>) -> io::Result<SignalGuard> {
    // Register synchronously so signals are caught even before the worker runs.
    // In particular, do not register SIGQUIT or an emergency escalation handler.
    let mut signals = Signals::new([SIGINT, SIGTERM, SIGHUP])?;
    let handle = signals.handle();
    let thread = thread::Builder::new()
        .name("bm-signals".into())
        .spawn(move || {
            let mut policy = Policy::default();
            for signal in signals.forever() {
                // Fatal/internal stops also suppress interactive re-arming.
                policy.stopping |= exit.load(Ordering::Acquire);
                let message = match policy.receive(signal, Instant::now()) {
                    Action::Confirm => {
                        "Press Ctrl+C again within 2 seconds to shut down gracefully; still running."
                    }
                    Action::Stop => {
                        exit.store(true, Ordering::Release);
                        let _ = shutdown.send(());
                        "Graceful shutdown requested; waiting for cancellation/drain and checkpoint authorization."
                    }
                    Action::AlreadyStopping => {
                        "Shutdown already requested; continuing without escalation."
                    }
                };
                // Visible even with RUST_LOG=off. A lost output sink must not
                // panic this thread or turn a normal stop into a fatal exit.
                let _ = writeln!(io::stderr().lock(), "[bm] {message}");
            }
        })?;
    Ok(SignalGuard {
        handle,
        thread: Some(thread),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupt_requires_two_presses_and_expired_press_rearms() {
        let mut policy = Policy::default();
        let start = Instant::now();
        assert_eq!(policy.receive(SIGINT, start), Action::Confirm);
        let later = start + CONFIRM_WINDOW + Duration::from_millis(1);
        assert_eq!(policy.receive(SIGINT, later), Action::Confirm);
        assert_eq!(policy.receive(SIGINT, later + CONFIRM_WINDOW), Action::Stop);
        assert_eq!(
            policy.receive(SIGINT, later + CONFIRM_WINDOW),
            Action::AlreadyStopping
        );
    }

    #[test]
    fn lifecycle_signals_bypass_confirmation_and_never_escalate() {
        for signal in [SIGTERM, SIGHUP] {
            for armed in [false, true] {
                let mut policy = Policy::default();
                let now = Instant::now();
                if armed {
                    assert_eq!(policy.receive(SIGINT, now), Action::Confirm);
                }
                assert_eq!(policy.receive(signal, now), Action::Stop);
                for repeated in [SIGINT, SIGTERM, SIGHUP] {
                    assert_eq!(policy.receive(repeated, now), Action::AlreadyStopping);
                }
            }
        }
    }

    // Run only in a subprocess: signal dispositions must not affect the harness.
    #[test]
    #[ignore = "subprocess fixture for signal_delivery"]
    fn signal_child() {
        let exit = Arc::new(AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel();
        let _guard = install(exit.clone(), tx).unwrap();
        eprintln!("SIGNAL_READY pid={}", std::process::id());
        rx.recv_timeout(Duration::from_secs(20)).unwrap();
        assert!(exit.load(Ordering::Acquire));
        // Simulate a drain whose lifetime belongs to the worker, not the signal
        // thread. The parent releases it only after testing repeated signals.
        let mut input = String::new();
        io::stdin().read_line(&mut input).unwrap();
        assert!(rx.try_recv().is_err(), "only one shutdown request is sent");
    }

    struct Child {
        process: std::process::Child,
        lines: std::sync::mpsc::Receiver<String>,
    }

    impl Child {
        fn start() -> Self {
            use std::io::BufRead;
            use std::process::{Command, Stdio};
            let mut process = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "shutdown::tests::signal_child",
                    "--ignored",
                    "--nocapture",
                ])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let stderr = process.stderr.take().unwrap();
            let (tx, lines) = std::sync::mpsc::channel();
            thread::spawn(move || {
                for line in io::BufReader::new(stderr).lines() {
                    if tx.send(line.unwrap()).is_err() {
                        break;
                    }
                }
            });
            let child = Self { process, lines };
            child.expect("SIGNAL_READY");
            child
        }

        fn signal(&mut self, name: &str) {
            assert!(
                std::process::Command::new("/bin/kill")
                    .args([name, &self.process.id().to_string()])
                    .status()
                    .unwrap()
                    .success()
            );
        }

        fn expect(&self, text: &str) {
            let line = self.lines.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(line.contains(text), "expected {text:?}, got {line:?}");
        }

        fn finish(&mut self) -> std::process::ExitStatus {
            let until = Instant::now() + Duration::from_secs(5);
            loop {
                if let Some(status) = self.process.try_wait().unwrap() {
                    return status;
                }
                assert!(Instant::now() < until, "child did not exit");
                thread::sleep(Duration::from_millis(10));
            }
        }
    }

    impl Drop for Child {
        fn drop(&mut self) {
            let _ = self.process.kill();
            let _ = self.process.wait();
        }
    }

    #[test]
    fn signal_delivery() {
        use std::os::unix::process::ExitStatusExt;
        for initial in ["-INT", "-TERM", "-HUP"] {
            let mut child = Child::start();
            child.signal(initial);
            if initial == "-INT" {
                child.expect("still running");
                assert!(child.process.try_wait().unwrap().is_none());
                thread::sleep(CONFIRM_WINDOW + Duration::from_millis(100));
                child.signal("-INT");
                child.expect("still running");
                child.signal("-INT");
            }
            child.expect("Graceful shutdown requested");
            for signal in ["-INT", "-TERM", "-HUP"] {
                child.signal(signal);
                child.expect("without escalation");
                assert!(child.process.try_wait().unwrap().is_none());
            }
            writeln!(child.process.stdin.as_mut().unwrap(), "drain complete").unwrap();
            assert!(child.finish().success());
        }
        // A default-terminating signal must remain unhandled (avoid SIGQUIT's
        // potential core dump while testing the same default-termination rule).
        let mut child = Child::start();
        child.signal("-USR1");
        assert_eq!(child.finish().signal(), Some(signal_hook::consts::SIGUSR1));
    }
}
