//! Minimal async HTTP/1.1 client over tokio TcpStream: keep-alive POST for
//! the JSON-RPC pollers and GET for `/metrics` scrapes. Plaintext only (the
//! bm plugin serves plain HTTP); no TLS, no chunked responses (both bm
//! endpoints answer with Content-Length), reconnect-once on a stale
//! keep-alive connection.

use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Parsed `http://host:port` endpoint (path always `/`).
#[derive(Clone, Debug)]
pub struct HttpEndpoint {
    pub host: String,
    pub port: u16,
    /// Original display string for reports.
    pub display: String,
}

impl HttpEndpoint {
    pub fn parse(uri: &str) -> anyhow::Result<Self> {
        let rest = uri
            .strip_prefix("http://")
            .ok_or_else(|| anyhow!("HTTP endpoint must be http://host:port (no TLS): {uri:?}"))?;
        let (host, port) = rest
            .rsplit_once(':')
            .ok_or_else(|| anyhow!("HTTP endpoint must carry an explicit port: {uri:?}"))?;
        if host.is_empty() || host.contains('/') {
            bail!("malformed HTTP endpoint host in {uri:?}");
        }
        let port: u16 = port
            .parse()
            .with_context(|| format!("HTTP endpoint port in {uri:?}"))?;
        Ok(Self {
            host: host.to_owned(),
            port,
            display: uri.to_owned(),
        })
    }
}

/// One response, fully buffered.
pub struct HttpResponse {
    pub status: u16,
    pub body: String,
}

/// A persistent-connection HTTP/1.1 client. `request` transparently
/// reconnects once when the server (or a firewall idle timeout) closed the
/// pooled socket between requests.
pub struct MiniHttpClient {
    endpoint: HttpEndpoint,
    connect_timeout: Duration,
    stream: Option<TcpStream>,
}

const READ_BUFFER: usize = 64 * 1024;

impl MiniHttpClient {
    pub fn new(endpoint: HttpEndpoint, connect_timeout: Duration) -> Self {
        Self {
            endpoint,
            connect_timeout,
            stream: None,
        }
    }

    async fn connect(&self) -> anyhow::Result<TcpStream> {
        let stream = tokio::time::timeout(
            self.connect_timeout,
            TcpStream::connect((self.endpoint.host.as_str(), self.endpoint.port)),
        )
        .await
        .map_err(|_| anyhow!("connect timeout to {}", self.endpoint.display))?
        .map_err(|error| anyhow!("connect to {} failed: {error}", self.endpoint.display))?;
        Ok(stream)
    }

    /// Issue one request and retry exactly once on a fresh connection (a
    /// pooled socket the peer half-closed surfaces as a reset or an empty
    /// read). Every RPC method the bench sends is a read; a retried POST is
    /// safe.
    pub async fn request(
        &mut self,
        method: &str,
        content_type: Option<&str>,
        body: &str,
    ) -> anyhow::Result<HttpResponse> {
        match self.request_once(method, content_type, body).await {
            Ok(response) => Ok(response),
            Err(first) => {
                self.stream = None;
                self.request_once(method, content_type, body)
                    .await
                    .map_err(|second| {
                        anyhow!("{first}; retry on fresh connection failed: {second}")
                    })
            }
        }
    }

    async fn request_once(
        &mut self,
        method: &str,
        content_type: Option<&str>,
        body: &str,
    ) -> anyhow::Result<HttpResponse> {
        // Take the pooled socket out; it is restored only on a complete
        // request/response exchange. Any failure leaves `self.stream` None
        // so the next call reconnects.
        let mut stream = match self.stream.take() {
            Some(stream) => stream,
            None => self.connect().await?,
        };

        let mut request = format!(
            "{method} / HTTP/1.1\r\nHost: {}:{}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n",
            self.endpoint.host,
            self.endpoint.port,
            body.len()
        );
        if let Some(content_type) = content_type {
            request.push_str("Content-Type: ");
            request.push_str(content_type);
            request.push_str("\r\n");
        }
        request.push_str("\r\n");
        request.push_str(body);
        stream
            .write_all(request.as_bytes())
            .await
            .map_err(|error| anyhow!("write failed: {error}"))?;

        // Read until the full header block is buffered, then exactly
        // Content-Length body bytes (both bm endpoints always set it).
        let mut buffer = Vec::with_capacity(READ_BUFFER);
        let header_end = loop {
            let mut chunk = [0u8; 4096];
            let read = stream
                .read(&mut chunk)
                .await
                .map_err(|error| anyhow!("read failed: {error}"))?;
            if read == 0 {
                bail!("connection closed before response headers");
            }
            buffer.extend_from_slice(&chunk[..read]);
            if let Some(pos) = find_subslice(&buffer, b"\r\n\r\n") {
                break pos + 4;
            }
            if buffer.len() > READ_BUFFER {
                bail!("response headers exceed {READ_BUFFER} bytes");
            }
        };

        let header_text = String::from_utf8_lossy(&buffer[..header_end]).to_string();
        let mut status = 0u16;
        let mut content_length: Option<usize> = None;
        for (index, line) in header_text.lines().enumerate() {
            if index == 0 {
                status = line
                    .split_whitespace()
                    .nth(1)
                    .and_then(|code| code.parse().ok())
                    .ok_or_else(|| anyhow!("malformed status line: {line:?}"))?;
            } else if let Some(value) = line
                .to_ascii_lowercase()
                .strip_prefix("content-length:")
                .map(str::trim)
            {
                content_length = Some(
                    value
                        .parse()
                        .with_context(|| format!("Content-Length {value:?}"))?,
                );
            }
        }
        let content_length = content_length.ok_or_else(|| {
            // Defensive: bm always sets it; anything else is unsupported.
            anyhow!("response without Content-Length is unsupported")
        })?;

        let mut body_bytes = buffer[header_end..].to_vec();
        while body_bytes.len() < content_length {
            let mut chunk = vec![0u8; (content_length - body_bytes.len()).min(READ_BUFFER)];
            let read = stream
                .read(&mut chunk)
                .await
                .map_err(|error| anyhow!("body read failed: {error}"))?;
            if read == 0 {
                bail!("connection closed mid-body");
            }
            body_bytes.extend_from_slice(&chunk[..read]);
        }
        self.stream = Some(stream);
        Ok(HttpResponse {
            status,
            body: String::from_utf8_lossy(&body_bytes).to_string(),
        })
    }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_parses_host_port_and_rejects_tls() {
        let endpoint = HttpEndpoint::parse("http://10.0.0.1:8100").unwrap();
        assert_eq!(endpoint.host, "10.0.0.1");
        assert_eq!(endpoint.port, 8100);
        assert!(HttpEndpoint::parse("https://x:8100").is_err());
        assert!(HttpEndpoint::parse("10.0.0.1:8100").is_err());
        assert!(HttpEndpoint::parse("http://10.0.0.1").is_err());
    }

    #[test]
    fn subslice_finder_locates_headers() {
        assert_eq!(find_subslice(b"abc\r\n\r\nbody", b"\r\n\r\n"), Some(3));
        assert_eq!(find_subslice(b"no headers", b"\r\n\r\n"), None);
    }
}
