use std::process::Command;

#[test]
fn overnight_effective_configuration_is_emitted_before_connection() {
    // Invalid synthetic metadata stops before TLS setup or any connection, but
    // after the real parser and production run_start configuration emission.
    let output = Command::new(env!("CARGO_BIN_EXE_yellowstone-reference"))
        .env_clear()
        .env(
            "B_ENDPOINT",
            "grpc://lunar-aurora-8275.mainnet.rpcpool.com:443",
        )
        .env("B_X_TOKEN", "SyntheticInvalid\nMetadata")
        .args([
            "--duration-secs",
            "43200",
            "--interval-ms",
            "100",
            "--timeout-ms",
            "5000",
            "--max-samples",
            "432000",
            "--bm-metrics-url",
            "http://127.0.0.1:19091/metrics",
            "--bm-metrics-url",
            "http://127.0.0.1:19092/metrics",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stderr.is_empty());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(!stdout.contains("SyntheticInvalid"));
    let rows: Vec<serde_json::Value> = stdout
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["kind"], "run_start");
    assert_eq!(rows[0]["transport"], "plaintext_grpc");
    assert_eq!(
        rows[0]["limits"],
        serde_json::json!({
            "duration_ms": 43_200_000, "interval_ms": 100,
            "timeout_ms": 5000, "max_samples": 432_000, "bm_sources": 2,
        })
    );
    assert_eq!(rows[1]["kind"], "end");
    assert_eq!(rows[1]["status"], "invalid_token");
}

// Invalid configuration paths must finish before any connection, with no raw
// arguments, token, panic, library error, or unexpected stdout/stderr text.
#[test]
fn invalid_configuration_is_json_only_and_secret_free() {
    let secret = "SyntheticSecretOnly\nInvalidMetadata";
    for (args, token, expected) in [
        (vec!["--max-samples", "0"], Some(secret), "invalid_bound"),
        (vec!["--token", secret], Some(secret), "invalid_arguments"),
        (vec![], None, "missing_token"),
        (vec![], Some(secret), "invalid_token"),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_yellowstone-reference"));
        command.env_clear().args(args).env(
            "B_ENDPOINT",
            "grpcs://lunar-aurora-8275.mainnet.rpcpool.com:443",
        );
        if let Some(token) = token {
            command.env("B_X_TOKEN", token);
        }
        let output = command.output().unwrap();
        assert!(!output.status.success());
        assert!(output.stderr.is_empty());
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(!stdout.contains("SyntheticSecretOnly"));
        let rows: Vec<serde_json::Value> = stdout
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let end = rows.last().unwrap();
        assert_eq!(end["kind"], "end");
        assert_eq!(end["status"], expected);
    }
}
