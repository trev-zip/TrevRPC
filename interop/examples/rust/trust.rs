mod trust {
    use rustls::pki_types::{CertificateDer, pem::PemObject};

    /// The test's CA, which the runner puts where it starts the program.
    pub fn certificates() -> Vec<CertificateDer<'static>> {
        CertificateDer::pem_file_iter("ca.pem")
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }
}
