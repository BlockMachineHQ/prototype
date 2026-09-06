//! Plugin-owned tokio runtime bootstrap, copied per plugin for now.
//!
//! The explicit, contained form of the hidden-runtime bridging the workspace
//! rejected in the ureq design note (root `Cargo.toml`): one dedicated OS
//! thread builds a private multi-thread tokio runtime, `block_on`s the server
//! future, and drops the runtime before the thread exits. The runtime handle
//! never escapes this module, so no substrate code can accidentally run on or
//! await it.

use std::future::Future;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;

/// Handle over a spawned plugin server thread.
///
/// `Drop` sets the private shutdown flag and joins the thread (the
/// [`crate::spawn`] `exit` argument is watched but never set from here, so a
/// shared global exit flag cannot be mutated by dropping a plugin handle).
pub struct PluginHandle {
    addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl PluginHandle {
    pub(super) fn new(addr: SocketAddr, shutdown: Arc<AtomicBool>, thread: JoinHandle<()>) -> Self {
        Self {
            addr,
            shutdown,
            thread: Some(thread),
        }
    }

    /// The bound listener address (accurate for `:0` binds).
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Drop for PluginHandle {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Drive `serve` on a dedicated plugin thread under a private runtime,
/// carrying an extra `state` (the shared bridge handle) into the serve
/// future.
///
/// The std listener is converted to a tokio listener inside the runtime
/// context (`TcpListener::from_std` requires both a nonblocking socket and an
/// active reactor). A failed runtime build or conversion is logged and the
/// thread exits; the server itself is expected to log its own errors.
pub(super) fn spawn_server<S, F, Fut>(
    thread_name: &'static str,
    listener: TcpListener,
    addr: SocketAddr,
    exit: Arc<AtomicBool>,
    state: S,
    serve: F,
) -> std::io::Result<PluginHandle>
where
    S: Send + 'static,
    F: FnOnce(tokio::net::TcpListener, Arc<AtomicBool>, Arc<AtomicBool>, S) -> Fut + Send + 'static,
    Fut: Future<Output = ()>,
{
    let shutdown = Arc::new(AtomicBool::new(false));
    listener.set_nonblocking(true)?;
    let poll_exit = Arc::clone(&exit);
    let poll_shutdown = Arc::clone(&shutdown);
    let thread = std::thread::Builder::new()
        .name(thread_name.to_string())
        .spawn(move || {
            // Workers: was 1, which serialized every gRPC/HTTP connection's
            // I/O and wire pumping. Fan-out wire work now scales with the
            // host; clamped at 8 so very large hosts don't spawn excess
            // plugin threads.
            let workers = std::thread::available_parallelism()
                .map_or(1, std::num::NonZeroUsize::get)
                .clamp(1, 8);
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .worker_threads(workers)
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    tracing::error!(thread_name, %error, "plugin runtime build failed");
                    return;
                }
            };
            runtime.block_on(async move {
                let listener = match tokio::net::TcpListener::from_std(listener) {
                    Ok(listener) => listener,
                    Err(error) => {
                        tracing::error!(thread_name, %error, "plugin listener conversion failed");
                        return;
                    }
                };
                serve(listener, poll_exit, poll_shutdown, state).await;
            });
        })?;
    Ok(PluginHandle::new(addr, shutdown, thread))
}
