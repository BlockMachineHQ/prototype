//! Endpoint target parsing: `grpc://host:port` or bare `host:port` to a
//! plaintext tonic endpoint URI. TLS schemes fail loudly — these pins carry
//! no TLS stack, and a silent downgrade would bench the wrong thing.

use std::str::FromStr;

/// A parsed bench endpoint: the operator-facing string (echoed in output)
/// plus the tonic URI it resolves to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EndpointTarget {
    pub display: String,
    pub uri: String,
}

impl FromStr for EndpointTarget {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let raw = raw.trim();
        if raw.is_empty() {
            return Err("endpoint is empty".to_owned());
        }
        if raw.chars().any(char::is_whitespace) {
            return Err(format!("endpoint contains whitespace: {raw:?}"));
        }
        let uri = if let Some(rest) = raw.strip_prefix("grpc://") {
            validate_host_port(rest)?;
            format!("http://{rest}")
        } else if let Some(rest) = raw.strip_prefix("http://") {
            validate_host_port(rest)?;
            raw.to_owned()
        } else if raw.contains("://") {
            return Err(format!(
                "unsupported endpoint scheme (plaintext grpc:// or host:port only; TLS is unsupported): {raw}"
            ));
        } else {
            validate_host_port(raw)?;
            format!("http://{raw}")
        };
        Ok(Self {
            display: raw.to_owned(),
            uri,
        })
    }
}

fn validate_host_port(rest: &str) -> Result<(), String> {
    if rest.is_empty() {
        Err("host part is empty".to_owned())
    } else if rest.contains('/') {
        Err(format!("endpoint must be host:port with no path: {rest:?}"))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(raw: &str) -> EndpointTarget {
        raw.parse().expect("valid endpoint")
    }

    #[test]
    fn grpc_scheme_strips_to_plaintext_uri() {
        let target = parse("grpc://159.195.206.123:8101");
        assert_eq!(target.uri, "http://159.195.206.123:8101");
        assert_eq!(target.display, "grpc://159.195.206.123:8101");
    }

    #[test]
    fn bare_and_http_forms_resolve_to_plain_uri() {
        assert_eq!(parse("example.com:8101").uri, "http://example.com:8101");
        assert_eq!(
            parse("http://example.com:8101").uri,
            "http://example.com:8101"
        );
        assert_eq!(
            parse("http://example.com:8101").display,
            "http://example.com:8101"
        );
    }

    #[test]
    fn tls_and_unknown_schemes_fail_loudly() {
        for raw in [
            "https://x:8101",
            "grpcs://x:8101",
            "wss://x:8101",
            "ftp://x",
        ] {
            let error = raw.parse::<EndpointTarget>().unwrap_err();
            assert!(error.contains("unsupported"), "{raw}: {error}");
        }
    }

    #[test]
    fn malformed_targets_are_rejected() {
        for raw in ["", "   ", "grpc://", "host:port other", "grpc://host/pause"] {
            assert!(raw.parse::<EndpointTarget>().is_err(), "{raw:?}");
        }
    }
}
