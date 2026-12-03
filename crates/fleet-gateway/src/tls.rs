//! Upstream TLS client configuration (rustls, `ring` provider).

use std::sync::Arc;

use rustls::pki_types::CertificateDer;
use rustls::{ClientConfig, RootCertStore};
use tokio::sync::OnceCell;

use crate::config::GatewayConfig;
use crate::error::{GatewayError, Result};

/// The platform's trusted roots, loaded on first use and kept for the process.
/// Loading them takes seconds on a busy macOS machine, so it must not repeat per
/// probe, and a probe must not time out on it.
static NATIVE_ROOTS: OnceCell<RootCertStore> = OnceCell::const_new();

async fn native_roots() -> std::result::Result<&'static RootCertStore, std::io::Error> {
    // Platform stores are read synchronously (keychain / files): off the workers.
    NATIVE_ROOTS
        .get_or_try_init(|| async {
            let result = tokio::task::spawn_blocking(rustls_native_certs::load_native_certs)
                .await
                .map_err(std::io::Error::other)?;
            // Nothing loaded and errors reported is a failed read, not an empty store:
            // return the error so the next probe reads the store again.
            if result.certs.is_empty() && !result.errors.is_empty() {
                return Err(std::io::Error::other(format!(
                    "no platform roots loaded ({} errors)",
                    result.errors.len()
                )));
            }
            let mut roots = RootCertStore::empty();
            let (added, ignored) = roots.add_parsable_certificates(result.certs);
            tracing::debug!(
                added,
                ignored,
                errors = result.errors.len(),
                "gateway.tls.native_roots.loaded"
            );
            Ok(roots)
        })
        .await
}

/// Builds the client config: bundled Mozilla roots, plus (optionally) the
/// platform store and any caller-supplied roots.
pub(crate) async fn client_config(config: &GatewayConfig) -> Result<ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    if config.native_root_certs {
        match native_roots().await {
            Ok(native) => roots.extend(native.roots.iter().cloned()),
            Err(error) => tracing::warn!(%error, "gateway.tls.native_roots.failed"),
        }
    }
    for der in &config.extra_root_certs_der {
        roots
            .add(CertificateDer::from(der.clone()))
            .map_err(|e| GatewayError::Tls(format!("extra root certificate rejected: {e}")))?;
    }

    ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| GatewayError::Tls(e.to_string()))
        .map(|b| b.with_root_certificates(roots).with_no_client_auth())
}

#[cfg(test)]
mod tests {
    use super::native_roots;

    #[tokio::test]
    async fn platform_roots_are_loaded_once_per_process() {
        let first = native_roots().await.unwrap();
        let second = native_roots().await.unwrap();
        assert!(std::ptr::eq(first, second));
    }
}
