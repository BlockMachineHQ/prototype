use chrono::{SecondsFormat, Utc};
use futures::future::join_all;
use serde::Serialize;
use std::{future::Future, time::Duration};
use tokio::{io::AsyncWriteExt, time::Instant};
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient, GeyserGrpcClientError};
use yellowstone_grpc_proto::prelude::CommitmentLevel;

const HOST: &str = "lunar-aurora-8275.mainnet.rpcpool.com";
const METRIC: &str = "bm_replay_published_slot";
const PROCESSED: &str = "bm_replay_published_slot{commitment=\"processed\"}";
const BODY_LIMIT: usize = 4 * 1024 * 1024;
type SafeResult<T> = Result<T, &'static str>;

// Deliberately no Debug for configuration, transport builders or credentials.
struct Config {
    duration: Duration,
    interval: Duration,
    timeout: Duration,
    max_samples: u64,
    bm: Vec<reqwest::Url>,
}

fn bounded(value: &str, min: u64, max: u64) -> SafeResult<u64> {
    let n = value.parse::<u64>().map_err(|_| "invalid_bound")?;
    if !(min..=max).contains(&n) {
        return Err("invalid_bound");
    }
    Ok(n)
}

fn metrics_url(raw: &str) -> SafeResult<reqwest::Url> {
    let url = reqwest::Url::parse(raw).map_err(|_| "invalid_metrics_url")?;
    // Literal loopback only: no DNS, proxy, credentials, redirect or external scrape.
    let local = url
        .host_str()
        .and_then(|host| {
            host.trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .ok()
        })
        .is_some_and(|ip| ip.is_loopback());
    if !local
        || url.scheme() != "http"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/metrics"
        || url.port().is_none()
    {
        return Err("invalid_metrics_url");
    }
    Ok(url)
}

fn parse_args(args: impl IntoIterator<Item = String>) -> SafeResult<Config> {
    let mut config = Config {
        duration: Duration::from_secs(60),
        interval: Duration::from_millis(1000),
        timeout: Duration::from_millis(3000),
        max_samples: 60,
        bm: Vec::new(),
    };
    let mut args = args.into_iter();
    while let Some(key) = args.next() {
        let value = args.next().ok_or("invalid_arguments")?;
        match key.as_str() {
            "--duration-secs" => config.duration = Duration::from_secs(bounded(&value, 1, 43200)?),
            "--interval-ms" => {
                config.interval = Duration::from_millis(bounded(&value, 100, 60000)?)
            }
            "--timeout-ms" => config.timeout = Duration::from_millis(bounded(&value, 1, 30000)?),
            "--max-samples" => config.max_samples = bounded(&value, 1, 432000)?,
            "--bm-metrics-url" if config.bm.len() < 4 => config.bm.push(metrics_url(&value)?),
            _ => return Err("invalid_arguments"),
        }
    }
    Ok(config)
}

#[derive(Clone, Copy, PartialEq, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum Transport {
    Tls,
    PlaintextGrpc,
}

fn endpoint(raw: &str) -> SafeResult<(String, Transport)> {
    let (rest, transport) = if let Some(s) = raw.strip_prefix("grpcs://") {
        (s, Transport::Tls)
    } else if let Some(s) = raw.strip_prefix("https://") {
        (s, Transport::Tls)
    } else if let Some(s) = raw.strip_prefix("grpc://") {
        (s, Transport::PlaintextGrpc)
    } else {
        return Err("invalid_endpoint");
    };
    let scheme = if transport == Transport::Tls {
        "https"
    } else {
        "http"
    };
    let url = reqwest::Url::parse(&format!("{scheme}://{rest}")).map_err(|_| "invalid_endpoint")?;
    if url.host_str() != Some(HOST)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
        || rest.contains(['\\', '%', '@'])
    {
        return Err("invalid_endpoint");
    }
    Ok((url.to_string(), transport))
}

#[derive(Clone, Serialize)]
struct Stamp {
    utc: String,
    mono_us: u64,
}
fn stamp(origin: Instant) -> Stamp {
    Stamp {
        utc: Utc::now().to_rfc3339_opts(SecondsFormat::Micros, true),
        mono_us: origin.elapsed().as_micros() as u64,
    }
}

// Only these fields reach stdout. Never serialize URLs, metadata, response bodies,
// arbitrary errors, command-line arguments or environment values.
#[derive(Serialize)]
struct Record {
    schema: u8,
    kind: &'static str,
    sample: u64,
    source_index: Option<usize>,
    commitment: Option<&'static str>,
    start: Stamp,
    end: Stamp,
    duration_us: u64,
    status: &'static str,
    slot: Option<u64>,
    blockhash: Option<String>,
    last_valid_block_height: Option<u64>,
    transport: Option<Transport>,
    provider_slot: Option<u64>,
    provider_observed: Option<Stamp>,
    provider_minus_bm_slots: Option<i128>,
    limits: Option<Limits>,
}

#[derive(Serialize)]
struct Limits {
    duration_ms: u64,
    interval_ms: u64,
    timeout_ms: u64,
    max_samples: u64,
    bm_sources: usize,
}
impl Record {
    fn new(kind: &'static str, sample: u64, start: Stamp) -> Self {
        Self {
            schema: 1,
            kind,
            sample,
            source_index: None,
            commitment: None,
            end: start.clone(),
            start,
            duration_us: 0,
            status: "ok",
            slot: None,
            blockhash: None,
            last_valid_block_height: None,
            transport: None,
            provider_slot: None,
            provider_observed: None,
            provider_minus_bm_slots: None,
            limits: None,
        }
    }
    fn finish(&mut self, origin: Instant) {
        self.end = stamp(origin);
        self.duration_us = self.end.mono_us.saturating_sub(self.start.mono_us);
    }
}

async fn emit(record: &Record) -> SafeResult<()> {
    let mut bytes = serde_json::to_vec(record).map_err(|_| "output_error")?;
    bytes.push(b'\n');
    // A stalled output consumer must not turn this into an unbounded capture.
    tokio::time::timeout(Duration::from_secs(1), async {
        let mut out = tokio::io::stdout();
        out.write_all(&bytes).await?;
        out.flush().await
    })
    .await
    .map_err(|_| "output_timeout")?
    .map_err(|_| "output_error")
}

async fn limited<T>(
    deadline: Instant,
    timeout: Duration,
    future: impl Future<Output = SafeResult<T>>,
) -> SafeResult<T> {
    if Instant::now() >= deadline {
        return Err("run_deadline");
    }
    tokio::time::timeout_at(deadline.min(Instant::now() + timeout), future)
        .await
        .map_err(|_| "timeout")?
}

fn rpc_error(error: GeyserGrpcClientError) -> &'static str {
    // Even server status messages may echo authentication headers.
    match error {
        GeyserGrpcClientError::TonicStatus(status) => match status.code() {
            tonic::Code::DeadlineExceeded => "rpc_deadline",
            tonic::Code::PermissionDenied => "permission_denied",
            tonic::Code::Unimplemented => "unimplemented",
            tonic::Code::Unavailable => "unavailable",
            tonic::Code::Unauthenticated => "unauthenticated",
            _ => "rpc_error",
        },
        GeyserGrpcClientError::TransportError(_) => "transport_error",
    }
}

fn safe_hash(hash: String, token: &str) -> SafeResult<String> {
    if hash.len() > 44 || hash.contains(token) {
        return Err("invalid_blockhash");
    }
    let mut decoded = [0u8; 32];
    if bs58::decode(&hash).onto(&mut decoded).ok() != Some(32) {
        return Err("invalid_blockhash");
    }
    Ok(hash)
}

async fn poll(
    mut client: GeyserGrpcClient,
    sample: u64,
    commitment: CommitmentLevel,
    hash: bool,
    token: &str,
    origin: Instant,
    config: &Config,
) -> Record {
    let deadline = origin + config.duration;
    let mut row = Record::new(
        if hash { "latest_blockhash" } else { "get_slot" },
        sample,
        stamp(origin),
    );
    row.commitment = Some(if commitment == CommitmentLevel::Processed {
        "processed"
    } else {
        "finalized"
    });
    let result = limited(deadline, config.timeout, async {
        if hash {
            let response = client
                .get_latest_blockhash(Some(commitment))
                .await
                .map_err(rpc_error)?;
            let blockhash = safe_hash(response.blockhash, token)?;
            row.slot = Some(response.slot);
            row.blockhash = Some(blockhash);
            row.last_valid_block_height = Some(response.last_valid_block_height);
        } else {
            row.slot = Some(
                client
                    .get_slot(Some(commitment))
                    .await
                    .map_err(rpc_error)?
                    .slot,
            );
        }
        Ok(())
    })
    .await;
    row.status = result.err().unwrap_or("ok");
    row.finish(origin);
    row
}

fn metric_slot(body: &str) -> SafeResult<u64> {
    let mut found = None;
    for line in body.lines().map(str::trim).filter(|l| !l.starts_with('#')) {
        let name = line.split(['{', ' ', '\t']).next().unwrap_or("");
        if name != METRIC {
            continue;
        }
        let parts: Vec<_> = line.split_whitespace().collect();
        if parts.len() != 2 {
            return Err("invalid_metric");
        }
        // Direct exporter format has one fixed commitment label. Refuse extra
        // labels or malformed selectors rather than choosing a process/series.
        if parts[0] != PROCESSED
            && parts[0] != format!("{METRIC}{{commitment=\"confirmed\"}}")
            && parts[0] != format!("{METRIC}{{commitment=\"finalized\"}}")
        {
            return Err("ambiguous_metric");
        }
        let value = parts[1].parse::<f64>().map_err(|_| "invalid_metric")?;
        if !value.is_finite()
            || value < 0.0
            || value.fract() != 0.0
            || value > 9_007_199_254_740_991.0
        {
            return Err("invalid_metric");
        }
        if parts[0] == PROCESSED {
            if found.replace(value as u64).is_some() {
                return Err("ambiguous_metric");
            }
        }
    }
    found.ok_or("missing_metric")
}

async fn scrape(client: &reqwest::Client, url: &reqwest::Url) -> SafeResult<u64> {
    let mut response = client
        .get(url.clone())
        .send()
        .await
        .map_err(|_| "http_error")?;
    if !response.status().is_success() {
        return Err("http_status_error");
    }
    if response
        .content_length()
        .is_some_and(|n| n > BODY_LIMIT as u64)
    {
        return Err("body_limit");
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| "http_body_error")? {
        if chunk.len() > BODY_LIMIT - body.len() {
            return Err("body_limit");
        }
        body.extend_from_slice(&chunk);
    }
    metric_slot(std::str::from_utf8(&body).map_err(|_| "invalid_metric")?)
}

async fn bm_poll(
    http: &reqwest::Client,
    config: &Config,
    sample: u64,
    origin: Instant,
    deadline: Instant,
) -> Vec<Record> {
    join_all(config.bm.iter().enumerate().map(|(index, url)| async move {
        let mut row = Record::new("bm_processed", sample, stamp(origin));
        row.source_index = Some(index);
        match limited(deadline, config.timeout, scrape(http, url)).await {
            Ok(slot) => row.slot = Some(slot),
            Err(status) => row.status = status,
        }
        row.finish(origin);
        row
    }))
    .await
}

async fn run(config: Config, origin: Instant) -> SafeResult<()> {
    let raw = std::env::var("B_ENDPOINT").map_err(|_| "missing_endpoint")?;
    let (endpoint, transport) = endpoint(&raw)?;
    let token = std::env::var("B_X_TOKEN").map_err(|_| "missing_token")?;
    if token.is_empty() || token.len() > 8192 {
        return Err("invalid_token");
    }
    let deadline = origin + config.duration;
    let mut metadata = Record::new("run_start", 0, stamp(origin));
    metadata.transport = Some(transport);
    metadata.limits = Some(Limits {
        duration_ms: config.duration.as_millis() as u64,
        interval_ms: config.interval.as_millis() as u64,
        timeout_ms: config.timeout.as_millis() as u64,
        max_samples: config.max_samples,
        bm_sources: config.bm.len(),
    });
    emit(&metadata).await?;
    let mut row = Record::new("connect", 0, stamp(origin));
    row.transport = Some(transport);
    let mut builder = GeyserGrpcClient::build_from_shared(endpoint)
        .map_err(|_| "invalid_endpoint")?
        .x_token(Some(token.as_str()))
        .map_err(|_| "invalid_token")?
        .connect_timeout(config.timeout)
        .timeout(config.timeout)
        .max_decoding_message_size(1024 * 1024);
    if let Some(value) = builder.x_token.as_mut() {
        value.set_sensitive(true);
    }
    if transport == Transport::Tls {
        builder = builder
            .tls_config(ClientTlsConfig::new().with_native_roots().domain_name(HOST))
            .map_err(|_| "tls_config_error")?;
    }
    if transport == Transport::PlaintextGrpc {
        let mut warning = Record::new("transport_warning", 0, stamp(origin));
        warning.transport = Some(transport);
        warning.status = "plaintext_sends_credentials_unencrypted";
        emit(&warning).await?;
    }
    let connection = limited(deadline, config.timeout, async {
        builder.connect().await.map_err(|_| "connect_error")
    })
    .await;
    row.finish(origin);
    row.status = connection.as_ref().err().copied().unwrap_or("ok");
    emit(&row).await?;
    let client = connection?;
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(config.timeout)
        .build()
        .map_err(|_| "http_config_error")?;
    for sample in 0..config.max_samples {
        if Instant::now() >= deadline {
            break;
        }
        let round_start = Instant::now();
        let (processed, finalized, hash_p, hash_f, mut bm) = tokio::join!(
            poll(
                client.clone(),
                sample,
                CommitmentLevel::Processed,
                false,
                &token,
                origin,
                &config
            ),
            poll(
                client.clone(),
                sample,
                CommitmentLevel::Finalized,
                false,
                &token,
                origin,
                &config
            ),
            poll(
                client.clone(),
                sample,
                CommitmentLevel::Processed,
                true,
                &token,
                origin,
                &config
            ),
            poll(
                client.clone(),
                sample,
                CommitmentLevel::Finalized,
                true,
                &token,
                origin,
                &config
            ),
            bm_poll(&http, &config, sample, origin, deadline),
        );
        for row in &mut bm {
            row.provider_slot = processed.slot;
            row.provider_observed = processed.slot.map(|_| processed.end.clone());
            row.provider_minus_bm_slots = processed
                .slot
                .zip(row.slot)
                .map(|(p, b)| p as i128 - b as i128);
        }
        for row in [&processed, &finalized, &hash_p, &hash_f]
            .into_iter()
            .chain(bm.iter())
        {
            emit(row).await?;
        }
        // Failures are evidence, but do not trigger reconnect/retry loops.
        if [&processed, &finalized, &hash_p, &hash_f]
            .iter()
            .any(|r| r.status != "ok")
        {
            return Err("provider_poll_failed");
        }
        if sample + 1 < config.max_samples {
            tokio::time::sleep_until((round_start + config.interval).min(deadline)).await;
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    // Never let a panic payload include third-party error/credential internals.
    std::panic::set_hook(Box::new(|_| {
        std::process::exit(2);
    }));
    let origin = Instant::now();
    let result = match parse_args(std::env::args().skip(1)) {
        Ok(config) => run(config, origin).await,
        Err(status) => Err(status),
    };
    let mut end = Record::new("end", 0, stamp(origin));
    end.status = result.err().unwrap_or("complete");
    let emitted = emit(&end).await;
    if result.is_err() || emitted.is_err() {
        std::process::exit(1);
    }
    // Tokio's stdout blocking worker can outlive a cancelled write. Explicit exit
    // prevents runtime teardown waiting indefinitely on a stalled consumer.
    std::process::exit(0);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tls_configuration_has_crypto_provider_without_connecting() {
        let builder = GeyserGrpcClient::build_from_shared(format!("https://{HOST}:443"))
            .unwrap()
            .tls_config(ClientTlsConfig::new().with_native_roots().domain_name(HOST));
        assert!(builder.is_ok());
    }

    #[test]
    fn endpoint_policy_and_transport() {
        for scheme in ["https", "grpcs", "grpc"] {
            let (url, transport) = endpoint(&format!("{scheme}://{HOST}:443")).unwrap();
            assert_eq!(
                transport,
                if scheme == "grpc" {
                    Transport::PlaintextGrpc
                } else {
                    Transport::Tls
                }
            );
            assert!(url.starts_with(if scheme == "grpc" { "http:" } else { "https:" }));
        }
        for raw in [
            format!("http://{HOST}"),
            format!("https://secret@{HOST}"),
            format!("https://{HOST}/?token=secret"),
            format!("https://{HOST}/secret"),
            "https://other.example".into(),
            format!("https://{HOST}.evil"),
        ] {
            assert!(endpoint(&raw).is_err());
        }
    }

    #[test]
    fn strict_loopback_and_bounds() {
        assert!(metrics_url("http://127.0.0.1:9090/metrics").is_ok());
        assert!(metrics_url("http://[::1]:9090/metrics").is_ok());
        for url in [
            "http://localhost:9090/metrics",
            "http://10.0.0.1:9090/metrics",
            "http://127.0.0.1:9090/metrics?secret=x",
            "http://127.0.0.1:9090/other",
        ] {
            assert!(metrics_url(url).is_err());
        }
        for value in ["0", "43201", "-1", "18446744073709551616"] {
            assert!(parse_args(["--duration-secs".into(), value.into()]).is_err());
        }
        assert!(parse_args(["--duration-secs".into(), "43200".into()]).is_ok());
        assert!(parse_args(["--max-samples".into(), "432000".into()]).is_ok());
        assert!(parse_args(["--max-samples".into(), "432001".into()]).is_err());
        assert!(parse_args(["--token".into(), "secret".into()]).is_err());
    }

    #[test]
    fn metric_missing_ambiguous_invalid_and_scientific() {
        assert_eq!(
            metric_slot(&format!("# HELP {METRIC} hi\n{PROCESSED} 4.46e8\n{METRIC}{{commitment=\"confirmed\"}} 445000000\n{METRIC}{{commitment=\"finalized\"}} 444000000\n")),
            Ok(446000000)
        );
        assert_eq!(metric_slot("unrelated 1"), Err("missing_metric"));
        for v in ["NaN", "+Inf", "-1", "1.5", "9007199254740992", "secret"] {
            assert_eq!(
                metric_slot(&format!("{PROCESSED} {v}")),
                Err("invalid_metric")
            );
        }
        assert_eq!(
            metric_slot(&format!("{PROCESSED} 1\n{PROCESSED} 2")),
            Err("ambiguous_metric")
        );
        assert_eq!(
            metric_slot(&format!("{METRIC}{{host=\"x\"}} 1")),
            Err("ambiguous_metric")
        );
        for selector in [
            METRIC.to_string(),
            format!("{METRIC}{{commitment=\"processed\",host=\"x\"}}"),
            format!("{METRIC}{{commitment=\"processed\",commitment=\"processed\"}}"),
            format!("{METRIC}{{commitment=\"processed}}"),
        ] {
            assert!(metric_slot(&format!("{selector} 1")).is_err());
        }
        assert_eq!(
            metric_slot(&format!("{PROCESSED} 1 123")),
            Err("invalid_metric")
        );
        assert_eq!(
            metric_slot(&format!("{METRIC}{{commitment=\"confirmed\"}} 1")),
            Err("missing_metric")
        );
        assert_eq!(
            metric_slot("bm_replay_shadow_processed_slot 123"),
            Err("missing_metric")
        );
    }

    #[test]
    fn secret_cannot_escape_error_or_hash_allowlist() {
        let secret = "SyntheticSecretDoNotPrint";
        let status =
            yellowstone_grpc_proto::tonic::Status::unauthenticated(format!("x-token: {secret}"));
        let mut row = Record::new("get_slot", 0, stamp(Instant::now()));
        row.status = rpc_error(GeyserGrpcClientError::TonicStatus(status));
        let json = serde_json::to_string(&row).unwrap();
        assert!(!json.contains(secret));
        assert!(json.contains("unauthenticated"));
        assert!(safe_hash(secret.into(), secret).is_err());
        let valid = bs58::encode([1u8; 32]).into_string();
        assert!(safe_hash(valid.clone(), &valid).is_err());
        assert_eq!(safe_hash(valid.clone(), secret), Ok(valid));
        assert!(safe_hash("x".repeat(45), secret).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn deadlines_cancel_never_finishing_requests() {
        let start = Instant::now();
        let result: SafeResult<()> = limited(
            start + Duration::from_secs(2),
            Duration::from_secs(30),
            std::future::pending(),
        )
        .await;
        assert_eq!(result, Err("timeout"));
        assert_eq!(start.elapsed(), Duration::from_secs(2));
        assert_eq!(
            limited(Instant::now(), Duration::from_secs(1), async { Ok(()) }).await,
            Err("run_deadline")
        );
        let start = Instant::now();
        let result: SafeResult<()> = limited(
            start + Duration::from_secs(30),
            Duration::from_secs(1),
            std::future::pending(),
        )
        .await;
        assert_eq!(result, Err("timeout"));
        assert_eq!(start.elapsed(), Duration::from_secs(1));
    }
}
