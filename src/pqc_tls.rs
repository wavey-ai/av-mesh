//! Post-quantum TLS 1.3 crypto provider for `av-mesh` clients, failover probes,
//! and internal control links.
//!
//! Uses `aws-lc-rs` with FIPS 203 hybrid `X25519MLKEM768` key exchange first
//! (plus `SECP256R1MLKEM768`, classical fallbacks, and pure `MLKEM1024`/`MLKEM768`)
//! and 256-bit AEAD (`TLS13_AES_256_GCM_SHA384`, `TLS13_CHACHA20_POLY1305_SHA256`)
//! ahead of `TLS13_AES_128_GCM_SHA256`.

use rustls::crypto::{aws_lc_rs, CryptoProvider};
use std::sync::Once;

/// Builds the Needletail PQC `aws-lc-rs` crypto provider.
pub fn pqc_crypto_provider() -> CryptoProvider {
    let mut provider = aws_lc_rs::default_provider();
    provider.kx_groups = vec![
        aws_lc_rs::kx_group::X25519MLKEM768,
        aws_lc_rs::kx_group::SECP256R1MLKEM768,
        aws_lc_rs::kx_group::X25519,
        aws_lc_rs::kx_group::SECP256R1,
        aws_lc_rs::kx_group::SECP384R1,
        aws_lc_rs::kx_group::MLKEM1024,
        aws_lc_rs::kx_group::MLKEM768,
    ];
    for (idx, target) in [
        aws_lc_rs::cipher_suite::TLS13_AES_256_GCM_SHA384,
        aws_lc_rs::cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
        aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256,
    ]
    .into_iter()
    .enumerate()
    {
        if let Some(pos) = provider.cipher_suites.iter().position(|s| *s == target) {
            let suite = provider.cipher_suites.remove(pos);
            provider.cipher_suites.insert(idx, suite);
        }
    }
    provider
}

/// Installs [`pqc_crypto_provider`] process-wide if no provider is installed yet.
pub fn install_pqc_crypto_provider() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let _ = pqc_crypto_provider().install_default();
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::NamedGroup;

    #[test]
    fn prefers_x25519mlkem768_and_aes_256_gcm() {
        let provider = pqc_crypto_provider();
        assert_eq!(provider.kx_groups[0].name(), NamedGroup::X25519MLKEM768);
        assert_eq!(
            provider.cipher_suites[0],
            aws_lc_rs::cipher_suite::TLS13_AES_256_GCM_SHA384
        );
    }
}
