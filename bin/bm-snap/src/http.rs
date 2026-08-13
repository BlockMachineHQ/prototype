use crate::generation::{Generation, Publication, Published};
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

const ACCEPT_POLL: Duration = Duration::from_millis(100);
const IO_TIMEOUT: Duration = Duration::from_secs(15);
const COPY_BUFFER: usize = 1024 * 1024;

pub struct HttpServer {
    addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    accept: Option<JoinHandle<()>>,
    workers: Vec<JoinHandle<()>>,
}

impl HttpServer {
    pub fn spawn(
        addr: SocketAddr,
        publication: Publication,
        threads: usize,
        header_bytes: u64,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?;
        let shutdown = Arc::new(AtomicBool::new(false));
        let (tx, rx) = crossbeam_channel::bounded::<TcpStream>(threads * 2);
        let mut workers = Vec::with_capacity(threads);
        for index in 0..threads {
            let rx = rx.clone();
            let publication = publication.clone();
            workers.push(
                thread::Builder::new()
                    .name(format!("bm-snap-http-{index:02}"))
                    .spawn(move || {
                        while let Ok(stream) = rx.recv() {
                            if let Err(error) = handle(stream, &publication, header_bytes) {
                                tracing::debug!(%error, "snapshot HTTP connection ended");
                            }
                        }
                    })?,
            );
        }
        let flag = shutdown.clone();
        let accept = thread::Builder::new()
            .name("bm-snap-accept".into())
            .spawn(move || {
                while !flag.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            if let Err(crossbeam_channel::TrySendError::Full(mut stream)) =
                                tx.try_send(stream)
                            {
                                let _ = write_response(
                                    &mut stream,
                                    503,
                                    "Service Unavailable",
                                    &[],
                                    b"busy\n",
                                    false,
                                );
                            }
                        }
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(ACCEPT_POLL)
                        }
                        Err(error) => tracing::warn!(%error, "snapshot HTTP accept failed"),
                    }
                }
            })?;
        tracing::info!(%addr, threads, "snapshot HTTP server listening");
        Ok(Self {
            addr,
            shutdown,
            accept: Some(accept),
            workers,
        })
    }

    #[allow(dead_code)]
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(handle) = self.accept.take() {
            let _ = handle.join();
        }
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
enum Route {
    Health,
    Ready,
    FullAlias,
    IncrementalAlias,
    Exact,
    Missing,
}

fn route(path: &str, publication: &Published) -> Route {
    match path {
        "/health" => Route::Health,
        "/ready" => Route::Ready,
        "/snapshot.tar.bz2" => Route::FullAlias,
        "/incremental-snapshot.tar.bz2" => Route::IncrementalAlias,
        _ => exact_generation(path, publication).map_or(Route::Missing, |_| Route::Exact),
    }
}

fn exact_generation(path: &str, publication: &Published) -> Option<Arc<Generation>> {
    let name = path.strip_prefix('/')?;
    publication
        .active
        .iter()
        .chain(publication.retired.iter())
        .find(|generation| generation.archive_path(name).is_some())
        .cloned()
}

fn handle(stream: TcpStream, publication: &Publication, header_bytes: u64) -> io::Result<()> {
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    let mut reader = BufReader::new(stream.try_clone()?.take(header_bytes));
    let mut request_line = String::new();
    reader.read_line(&mut request_line)?;
    let mut consumed = request_line.len() as u64;
    let mut line = String::new();
    loop {
        line.clear();
        let read = reader.read_line(&mut line)?;
        consumed += read as u64;
        if read == 0 || line == "\r\n" || line == "\n" {
            break;
        }
    }
    let mut stream = stream;
    if consumed >= header_bytes && line != "\r\n" && line != "\n" {
        return write_response(
            &mut stream,
            431,
            "Request Header Fields Too Large",
            &[],
            b"headers too large\n",
            false,
        );
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");
    let head = method == "HEAD";
    if method != "GET" && !head {
        return write_response(
            &mut stream,
            405,
            "Method Not Allowed",
            &[("Allow", "GET, HEAD")],
            b"method not allowed\n",
            head,
        );
    }

    // The clone is the connection lease. Rotation cannot reuse its directory
    // while this handler is still streaming.
    let (active, exact, route) = {
        let state = publication.read().unwrap();
        let route = route(path, &state);
        let active = state.active.clone();
        let exact = (route == Route::Exact)
            .then(|| exact_generation(path, &state))
            .flatten();
        (active, exact, route)
    };
    match route {
        Route::Health => write_response(&mut stream, 200, "OK", &[], b"live\n", head),
        Route::Ready if active.is_some() => {
            write_response(&mut stream, 200, "OK", &[], b"ready\n", head)
        }
        Route::Ready => write_response(
            &mut stream,
            503,
            "Service Unavailable",
            &[],
            b"not ready\n",
            head,
        ),
        Route::FullAlias => redirect(
            &mut stream,
            active.as_ref().map(|value| value.full_name.as_str()),
            head,
        ),
        Route::IncrementalAlias => redirect(
            &mut stream,
            active.as_ref().map(|value| value.incremental_name.as_str()),
            head,
        ),
        Route::Exact => {
            let generation = exact.expect("exact route requires generation");
            let name = path
                .strip_prefix('/')
                .expect("exact path starts with slash");
            let (archive, length) = generation.archive_path(name).expect("exact known archive");
            let mut file = File::open(archive)?;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {length}\r\nCache-Control: public, max-age=31536000, immutable\r\nConnection: close\r\n\r\n"
            )?;
            if !head {
                let mut buffer = vec![0u8; COPY_BUFFER];
                loop {
                    let read = file.read(&mut buffer)?;
                    if read == 0 {
                        break;
                    }
                    stream.write_all(&buffer[..read])?;
                }
            }
            stream.flush()
        }
        Route::Missing => write_response(&mut stream, 404, "Not Found", &[], b"not found\n", head),
    }
}

fn redirect(stream: &mut TcpStream, name: Option<&str>, head: bool) -> io::Result<()> {
    match name {
        Some(name) => {
            let location = format!("/{name}");
            write_response(
                stream,
                302,
                "Found",
                &[("Location", &location), ("Cache-Control", "no-cache")],
                b"redirect\n",
                head,
            )
        }
        None => write_response(
            stream,
            503,
            "Service Unavailable",
            &[],
            b"not ready\n",
            head,
        ),
    }
}

fn write_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    headers: &[(&str, &str)],
    body: &[u8],
    head: bool,
) -> io::Result<()> {
    write!(
        stream,
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\n",
        body.len()
    )?;
    for (name, value) in headers {
        write!(stream, "{name}: {value}\r\n")?;
    }
    write!(stream, "Connection: close\r\n\r\n")?;
    if !head {
        stream.write_all(body)?;
    }
    stream.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generation::Mount;
    use std::path::PathBuf;

    fn generation() -> Generation {
        Generation {
            mount: Mount::A,
            dir: PathBuf::from("/tmp/g"),
            full_name: "snapshot-1-h.tar.zst".into(),
            full_slot: 1,
            full_len: 1,
            full_digest: [1; 32],
            incremental_name: "incremental-snapshot-1-2-h.tar.zst".into(),
            incremental_slot: 2,
            incremental_len: 1,
            incremental_digest: [2; 32],
        }
    }

    #[test]
    fn aliases_exact_names_and_traversal_are_distinct() {
        let generation = generation();
        let publication = Published {
            active: Some(Arc::new(generation)),
            retired: None,
        };
        assert_eq!(route("/snapshot.tar.bz2", &publication), Route::FullAlias);
        assert_eq!(route("/snapshot-1-h.tar.zst", &publication), Route::Exact);
        assert_eq!(
            route("/../snapshot-1-h.tar.zst", &publication),
            Route::Missing
        );
        assert_eq!(
            route("/snapshot-1-h.tar.zst?x", &publication),
            Route::Missing
        );
        assert_eq!(route("/ready", &Published::default()), Route::Ready);
    }

    #[test]
    fn aliases_use_active_but_exact_names_include_retired() {
        let active = Arc::new(generation());
        let mut retired = generation();
        retired.full_name = "snapshot-0-old.tar.zst".into();
        retired.incremental_name = "incremental-snapshot-0-1-old.tar.zst".into();
        let retired = Arc::new(retired);
        let publication = Published {
            active: Some(active.clone()),
            retired: Some(retired.clone()),
        };
        assert_eq!(
            exact_generation("/snapshot-0-old.tar.zst", &publication)
                .unwrap()
                .full_name,
            retired.full_name
        );
        assert_eq!(
            publication.active.as_ref().unwrap().full_name,
            active.full_name
        );
        let publication = Published {
            active: publication.active,
            retired: None,
        };
        assert!(exact_generation("/snapshot-0-old.tar.zst", &publication).is_none());
    }
}
