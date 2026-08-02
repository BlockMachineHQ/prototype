//! Blocking HTTP `/metrics` responder. Nonblocking `TcpListener` polled
//! against a shutdown flag, handled inline (Prometheus scrapes one target
//! serially, so no thread-per-connection). HTTP/1.0, `Connection: close`.
//! Read/write timeouts keep a slow scraper from parking the accept thread.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use crate::Collector;

const ACCEPT_POLL: Duration = Duration::from_millis(200);
const IO_TIMEOUT: Duration = Duration::from_secs(5);

pub struct MetricsServer {
    addr: SocketAddr,
    listener: TcpListener,
    collector: Collector,
}

impl MetricsServer {
    /// Bind the HTTP listener without starting the service loop.
    pub fn bind(addr: SocketAddr, collector: Collector) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let bound = listener.local_addr()?;

        Ok(Self {
            addr: bound,
            listener,
            collector,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Serve requests until the caller-owned shutdown flag is set.
    ///
    /// This method does not spawn. The composition owner chooses where it runs
    /// and is responsible for joining that execution resource.
    pub fn run(self, shutdown: &AtomicBool) -> Result<MetricsServerExit, MetricsServerError> {
        tracing::info!(addr = %self.addr, "metrics endpoint listening on /metrics");
        loop {
            if shutdown.load(Ordering::Relaxed) {
                return Ok(MetricsServerExit::Shutdown);
            }
            match self.listener.accept() {
                Ok((stream, _peer)) => {
                    if let Err(e) = handle(stream, &self.collector) {
                        tracing::debug!(error = %e, "metrics connection ended");
                    }
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => thread::sleep(ACCEPT_POLL),
                Err(e) => return Err(MetricsServerError::Accept(e)),
            }
        }
    }
}

/// Intentional metrics service completion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MetricsServerExit {
    Shutdown,
}

/// Fatal metrics service failure.
#[derive(Debug)]
pub enum MetricsServerError {
    Accept(io::Error),
}

impl std::fmt::Display for MetricsServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Accept(error) => write!(f, "metrics listener accept failed: {error}"),
        }
    }
}

impl std::error::Error for MetricsServerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Accept(error) => Some(error),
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
