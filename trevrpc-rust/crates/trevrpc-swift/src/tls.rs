//! TLS: whom a channel trusts.

use std::sync::Arc;

use quinn::rustls::{ClientConfig, RootCertStore};
use rustls_platform_verifier::Verifier;
use trevrpc::Status;
use trevrpc_binding::{Configs, add_roots};

/// Whom a channel trusts.
#[derive(Clone, PartialEq, Eq)]
pub enum Trust {
    /// Whom the system trusts.
    System,
    /// Servers with a certificate from one of these roots, in PEM.
    Roots(Vec<u8>),
}

impl Trust {
    /// The client configuration of channels that trust so, which they share. It may read the
    /// system's store, which blocks.
    pub fn config(self) -> Result<ClientConfig, Status> {
        static CONFIGS: Configs<Trust> = Configs::new();
        CONFIGS.get(self, Self::new_config)
    }

    fn new_config(&self) -> Result<ClientConfig, Status> {
        let builder = trevrpc::crypto::client_config_builder();
        match self {
            Self::System => {
                let verifier = Verifier::new(trevrpc::crypto::provider()).map_err(|error| {
                    Status::unavailable(format!("the system's trusted certificates: {error}"))
                })?;
                Ok(builder
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(verifier))
                    .with_no_client_auth())
            }
            Self::Roots(pem) => {
                let mut store = RootCertStore::empty();
                if add_roots(&mut store, pem)? == 0 {
                    return Err(Status::invalid_argument(
                        "invalid trust roots: no certificates in them",
                    ));
                }
                Ok(builder.with_root_certificates(store).with_no_client_auth())
            }
        }
    }
}
