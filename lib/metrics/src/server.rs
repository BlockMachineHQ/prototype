//! Blocking HTTP `/metrics` responder. Nonblocking `TcpListener` polled
//! against a shutdown flag, handled inline (Prometheus scrapes one target
//! serially, so no thread-per-connection). HTTP/1.0, `Connection: close`.
//! Read/write timeouts keep a slow scraper from parking the accept thread.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::Collector;

const ACCEPT_POLL: Duration = Duration::from_millis(200);
const IO_TIMEOUT: Duration = Duration::from_secs(5);

pub struct MetricsServer {
    addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MetricsServer {
    pub(crate) fn spawn(addr: SocketAddr, collector: Collector) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let bound = listener.local_addr()?;

        let shutdown = Arc::new(AtomicBool::new(false));
        let flag = shutdown.clone();
        let handle = thread::Builder::new()
            .name("bm-metrics-http".into())
            .spawn(move || run(listener, collector, flag))?;

        tracing::info!(addr = %bound, "metrics endpoint listening on /metrics");
        Ok(Self {
            addr: bound,
            shutdown,
            handle: Some(handle),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Drop for MetricsServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn run(listener: TcpListener, collector: Collector, shutdown: Arc<AtomicBool>) {
    loop {
        if shutdown.load(Ordering::Relaxed) {
            break;
        }
        match listener.accept() {
            Ok((stream, _peer)) => {
                if let Err(e) = handle(stream, &collector) {
                    tracing::debug!(error = %e, "metrics connection ended");
                }
            }
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => thread::sleep(ACCEPT_POLL),
            Err(e) => tracing::warn!(error = %e, "metrics accept error"),
        }
    }
}

fn handle(stream: TcpStream, collector: &Collector) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;

    // Cap total request bytes: this port defaults to 0.0.0.0, and an unbounded
    // read_line would let a client streaming bytes without '\n' (staying under
    // the per-read timeout) grow the String without bound. A real scrape
    // request is <100 bytes; past the cap the connection is dropped.
    let mut reader = BufReader::new(stream.try_clone()?.take(8192));
    let mut request_line = String::new();
    reader.read_line(&mut request_line)?;

    // Drain the rest of the request header block; we don't act on any of it.
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 || line == "\r\n" || line == "\n" {
            break;
        }
    }

    let path = request_line.split_whitespace().nth(1).unwrap_or("");
    let mut stream = stream;
    if path == "/metrics" || path == "/" {
        let body = collector.render();
        write!(
            stream,
            "HTTP/1.0 200 OK\r\n\
             Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\r\n",
            body.len()
        )?;
        stream.write_all(body.as_bytes())?;
    } else {
        let body = "not found\n";
        write!(
            stream,
            "HTTP/1.0 404 Not Found\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\r\n{}",
            body.len(),
            body,
        )?;
    }
    stream.flush()
}
