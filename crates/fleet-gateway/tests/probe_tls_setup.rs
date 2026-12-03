//! TLS setup runs before the probe timeout starts.
//!
//! This is its own test binary on purpose. The platform roots are cached once
//! per process, so this test must be the first to load them. Then the
//! zero-timeout probe meets the root load still pending, the one step that
//! times out if setup runs inside the timeout. A warm cache would pass either
//! way. Keep this file to this single test.

use std::time::Duration;

use fleet_gateway::{GatewayConfig, ProbeError, probe_get};

#[tokio::test]
async fn tls_setup_runs_before_the_timeout_starts() {
    let config = GatewayConfig {
        extra_root_certs_der: vec![b"not a certificate".to_vec()],
        ..GatewayConfig::default()
    };
    let error = probe_get(&config, "https://127.0.0.1:1/", None, Duration::ZERO, 16).await;
    assert!(matches!(error, Err(ProbeError::Tls(_))), "{error:?}");
}
