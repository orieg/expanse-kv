//! TLS client-certificate (mutual TLS) policy (`docs/PRD.md` §4.1).
//!
//! [`ClientAuthPolicy`] is the configuration value and [`client_cert_verifier`]
//! is the single place that maps it to a `rustls` client-certificate verifier.
//! A different verification policy is added as a new variant here; nothing else
//! in the server selects a verifier.
//!
//! [`ClientAuthPolicy::Disabled`] (the default) maps to `rustls`'s
//! `NoClientAuth`, which is exactly what `with_no_client_auth()` installs, so a
//! server started without `--tls-client-ca` behaves as it did before this
//! module existed.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::RootCertStore;
use rustls::crypto::CryptoProvider;
use rustls::server::danger::ClientCertVerifier;
use rustls::server::{NoClientAuth, WebPkiClientVerifier};
use rustls_pki_types::CertificateDer;
use rustls_pki_types::pem::PemObject;

/// How the TLS listener treats client certificates.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ClientAuthPolicy {
    /// No client certificate is requested (default; mTLS off).
    #[default]
    Disabled,
    /// A client certificate chaining to a CA in `ca` is mandatory; a client
    /// that presents none, or one from another CA, fails the handshake.
    Required {
        /// PEM file holding one or more trusted client CA certificates.
        ca: PathBuf,
    },
    /// A client certificate is requested and, when presented, must chain to a
    /// CA in `ca`; a client that presents none is accepted.
    Optional {
        /// PEM file holding one or more trusted client CA certificates.
        ca: PathBuf,
    },
}

/// Client-certificate requirement named by `--tls-client-auth`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ClientAuthMode {
    /// Clients must present a valid certificate (default when a CA is given).
    #[default]
    Required,
    /// Clients may omit a certificate; a presented one must still verify.
    Optional,
}

impl ClientAuthMode {
    /// Parses a `--tls-client-auth` value (`required` or `optional`).
    ///
    /// # Errors
    /// Returns the rejected value when it is neither `required` nor `optional`.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "required" => Ok(Self::Required),
            "optional" => Ok(Self::Optional),
            other => Err(other.to_string()),
        }
    }

    /// Combines this mode with a client CA path into a [`ClientAuthPolicy`].
    #[must_use]
    pub fn with_ca(self, ca: PathBuf) -> ClientAuthPolicy {
        match self {
            Self::Required => ClientAuthPolicy::Required { ca },
            Self::Optional => ClientAuthPolicy::Optional { ca },
        }
    }
}

impl fmt::Display for ClientAuthMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Required => "required",
            Self::Optional => "optional",
        })
    }
}

impl ClientAuthPolicy {
    /// Returns the client CA path, or `None` when mTLS is disabled.
    #[must_use]
    pub fn ca_path(&self) -> Option<&Path> {
        match self {
            Self::Disabled => None,
            Self::Required { ca } | Self::Optional { ca } => Some(ca),
        }
    }
}

fn load_client_roots(ca_path: &Path) -> Result<RootCertStore, String> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(ca_path)
        .map_err(|e| format!("failed to open TLS client CA `{}`: {e}", ca_path.display()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("failed to parse TLS client CA `{}`: {e}", ca_path.display()))?;
    if certs.is_empty() {
        return Err(format!(
            "no PEM certificates found in TLS client CA `{}`",
            ca_path.display()
        ));
    }
    let mut roots = RootCertStore::empty();
    for cert in certs {
        roots.add(cert).map_err(|e| {
            format!(
                "invalid certificate in TLS client CA `{}`: {e}",
                ca_path.display()
            )
        })?;
    }
    Ok(roots)
}

/// Maps a [`ClientAuthPolicy`] to the `rustls` client-certificate verifier the
/// TLS listener installs. This is the only place a verifier is selected.
///
/// # Errors
/// Returns an error string when the client CA file cannot be opened, parsed,
/// holds no certificate, or the verifier cannot be built from it.
pub fn client_cert_verifier(
    policy: &ClientAuthPolicy,
    provider: Arc<CryptoProvider>,
) -> Result<Arc<dyn ClientCertVerifier>, String> {
    let (ca, optional) = match policy {
        ClientAuthPolicy::Disabled => return Ok(Arc::new(NoClientAuth)),
        ClientAuthPolicy::Required { ca } => (ca, false),
        ClientAuthPolicy::Optional { ca } => (ca, true),
    };
    let roots = Arc::new(load_client_roots(ca)?);
    let builder = WebPkiClientVerifier::builder_with_provider(roots, provider);
    let builder = if optional {
        builder.allow_unauthenticated()
    } else {
        builder
    };
    builder
        .build()
        .map_err(|e| format!("failed to build TLS client verifier: {e}"))
}

/// The rustls crypto provider used for every TLS listener and test client.
///
/// rustls 0.23.48 deprecates `rustls::crypto::ring::default_provider` because
/// the ring provider has no post-quantum key exchange, and offers no ring
/// replacement. This is the one place that names the provider, so moving to
/// another provider (such as aws-lc-rs) changes only this function.
#[must_use]
pub fn crypto_provider() -> CryptoProvider {
    #[allow(deprecated)]
    rustls::crypto::ring::default_provider()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn provider() -> Arc<CryptoProvider> {
        Arc::new(crypto_provider())
    }

    #[test]
    fn disabled_policy_offers_no_client_auth() {
        let v = client_cert_verifier(&ClientAuthPolicy::Disabled, provider()).unwrap();
        assert!(!v.offer_client_auth());
    }

    #[test]
    fn missing_ca_file_is_an_error_naming_the_path() {
        let path = PathBuf::from("/nonexistent/expanse-kv-client-ca.pem");
        for policy in [
            ClientAuthPolicy::Required { ca: path.clone() },
            ClientAuthPolicy::Optional { ca: path.clone() },
        ] {
            let Err(err) = client_cert_verifier(&policy, provider()) else {
                panic!("expected error for {policy:?}");
            };
            assert!(err.contains("failed to open TLS client CA"), "{err}");
            assert!(err.contains("expanse-kv-client-ca.pem"), "{err}");
        }
    }

    #[test]
    fn ca_file_without_certificates_is_an_error() {
        let path = std::env::temp_dir().join(format!(
            "expanse-kv-empty-client-ca-{}.pem",
            std::process::id()
        ));
        std::fs::write(&path, "not a pem file\n").unwrap();
        let res =
            client_cert_verifier(&ClientAuthPolicy::Required { ca: path.clone() }, provider());
        let _ = std::fs::remove_file(&path);
        let Err(err) = res else {
            panic!("expected error for empty CA file");
        };
        assert!(err.contains("no PEM certificates found"), "{err}");
    }

    #[test]
    fn mode_parse_accepts_only_known_values() {
        assert_eq!(
            ClientAuthMode::parse("required"),
            Ok(ClientAuthMode::Required)
        );
        assert_eq!(
            ClientAuthMode::parse("optional"),
            Ok(ClientAuthMode::Optional)
        );
        assert_eq!(ClientAuthMode::parse("Required"), Err("Required".into()));
        assert_eq!(ClientAuthMode::parse(""), Err(String::new()));
    }

    #[test]
    fn mode_with_ca_selects_matching_policy() {
        let ca = PathBuf::from("ca.pem");
        assert_eq!(
            ClientAuthMode::Required.with_ca(ca.clone()),
            ClientAuthPolicy::Required { ca: ca.clone() }
        );
        assert_eq!(
            ClientAuthMode::Optional.with_ca(ca.clone()),
            ClientAuthPolicy::Optional { ca: ca.clone() }
        );
        assert_eq!(ClientAuthPolicy::Disabled.ca_path(), None);
        assert_eq!(
            ClientAuthPolicy::Optional { ca: ca.clone() }.ca_path(),
            Some(ca.as_path())
        );
    }
}
