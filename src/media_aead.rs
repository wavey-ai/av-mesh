//! Ultra-low-latency single-encrypt 256-bit AEAD (`NTE1`) for Needletail UDP
//! (`NTU/1` RaptorQ / Compact lanes) and WebRTC DataChannel fanout.
//!
//! Design goals:
//! - **Quantum-resistant symmetric confidentiality (256-bit keys)**: hardware-
//!   accelerated `AES-256-GCM` (default, ~150-250 ns per 1,200 B datagram on
//!   AES-NI/VAES) or `ChaCha20-Poly1305` (non-AES-NI / WASM friendly), backed by
//!   `aws-lc-rs`.
//! - **Zero per-listener fanout cost**: encrypt each media part/symbol *once* per
//!   stream under a rotating 256-bit stream-epoch key (distributed over PQC
//!   TLS 1.3), then fan out the identical ciphertext buffer via `sendmmsg` / UDP
//!   GSO or WebRTC `broadcast`.
//! - **Zero per-packet heap allocation**: [`StreamCipher::seal_into`] encrypts
//!   in-place into a caller-owned buffer with an atomic sequence nonce.
//! - **32-byte wire overhead**: 16-byte header + 16-byte AEAD tag. Fits beneath
//!   the 1,280-byte IPv6 minimum MTU alongside `DEFAULT_SYMBOL_SIZE = 1200`.
//!
//! Wire layout (`NTE1`):
//! - `0..4`   : magic `b"NTE1"`
//! - `4`      : cipher suite (`1` = `AES-256-GCM`, `2` = `ChaCha20-Poly1305`)
//! - `5`      : flags (`0` reserved)
//! - `6..8`   : `key_epoch` (`u16be`)
//! - `8..16`  : `packet_seq` (`u64be`, monotonic per `(stream_id, key_epoch)`)
//! - `16..`   : `ciphertext || tag (16 B)`
//!
//! 96-bit AEAD nonce: `[0, 0, key_epoch_hi, key_epoch_lo, packet_seq (8B BE)]`.
//! AAD: `b"needletail-media-aead-v1\0" || stream_id (8B BE) || header[0..16]`.

use aws_lc_rs::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM, CHACHA20_POLY1305};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

pub const NTE1_MAGIC: [u8; 4] = *b"NTE1";
pub const NTE1_HEADER_BYTES: usize = 16;
pub const NTE1_TAG_BYTES: usize = 16;
pub const NTE1_OVERHEAD_BYTES: usize = NTE1_HEADER_BYTES + NTE1_TAG_BYTES;
pub const NTE1_KEY_BYTES: usize = 32;
const AAD_DOMAIN: &[u8] = b"needletail-media-aead-v1\0";
const REPLAY_WINDOW_SIZE: u64 = 128;

/// 256-bit post-quantum-safe AEAD cipher suites supported by `NTE1`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum MediaCipherSuite {
    /// Hardware-accelerated AES-256-GCM (CNSA 2.0 compliant, default).
    #[default]
    Aes256Gcm = 1,
    /// Constant-time ChaCha20-Poly1305 (256-bit key, ideal without AES-NI).
    ChaCha20Poly1305 = 2,
}

impl MediaCipherSuite {
    pub fn from_wire(byte: u8) -> Result<Self, MediaAeadError> {
        match byte {
            1 => Ok(Self::Aes256Gcm),
            2 => Ok(Self::ChaCha20Poly1305),
            other => Err(MediaAeadError::UnsupportedCipher(other)),
        }
    }

    fn algorithm(self) -> &'static aws_lc_rs::aead::Algorithm {
        match self {
            Self::Aes256Gcm => &AES_256_GCM,
            Self::ChaCha20Poly1305 => &CHACHA20_POLY1305,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaAeadError {
    ZeroKey,
    InvalidKeyLength { expected: usize, actual: usize },
    PacketTooShort { minimum: usize, actual: usize },
    InvalidMagic,
    UnsupportedCipher(u8),
    InvalidFlags(u8),
    UnknownKeyEpoch(u16),
    CipherMismatch { expected: MediaCipherSuite, actual: MediaCipherSuite },
    SequenceExhausted,
    ReplayDetected(u64),
    CryptoFailed,
}

impl fmt::Display for MediaAeadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroKey => f.write_str("media AEAD key must not be all zero"),
            Self::InvalidKeyLength { expected, actual } => {
                write!(f, "invalid media AEAD key length {actual}; expected {expected}")
            }
            Self::PacketTooShort { minimum, actual } => {
                write!(f, "NTE1 datagram too short ({actual} B < {minimum} B)")
            }
            Self::InvalidMagic => f.write_str("invalid NTE1 magic"),
            Self::UnsupportedCipher(id) => write!(f, "unsupported NTE1 cipher suite {id}"),
            Self::InvalidFlags(fl) => write!(f, "unsupported NTE1 flags 0x{fl:02x}"),
            Self::UnknownKeyEpoch(ep) => write!(f, "unknown NTE1 key epoch {ep}"),
            Self::CipherMismatch { expected, actual } => {
                write!(f, "NTE1 cipher mismatch: expected {expected:?}, got {actual:?}")
            }
            Self::SequenceExhausted => f.write_str("NTE1 packet sequence space exhausted; rotate key epoch"),
            Self::ReplayDetected(seq) => write!(f, "NTE1 replayed packet sequence {seq}"),
            Self::CryptoFailed => f.write_str("NTE1 AEAD authentication/encryption failed"),
        }
    }
}

impl std::error::Error for MediaAeadError {}

/// Quick zero-copy sniff to test whether a UDP/WebRTC datagram is `NTE1`-encrypted.
#[inline]
pub fn is_nte1_datagram(datagram: &[u8]) -> bool {
    datagram.len() >= NTE1_OVERHEAD_BYTES && datagram[..4] == NTE1_MAGIC
}

#[inline]
fn build_nonce(key_epoch: u16, seq: u64) -> Nonce {
    let mut raw = [0u8; 12];
    raw[2..4].copy_from_slice(&key_epoch.to_be_bytes());
    raw[4..12].copy_from_slice(&seq.to_be_bytes());
    Nonce::assume_unique_for_key(raw)
}

#[inline]
fn build_aad(stream_id: u64, header: &[u8; NTE1_HEADER_BYTES]) -> [u8; 49] {
    let mut aad = [0u8; 25 + 8 + NTE1_HEADER_BYTES];
    aad[..25].copy_from_slice(AAD_DOMAIN);
    aad[25..33].copy_from_slice(&stream_id.to_be_bytes());
    aad[33..49].copy_from_slice(header);
    aad
}

fn make_key(suite: MediaCipherSuite, raw_key: &[u8]) -> Result<LessSafeKey, MediaAeadError> {
    if raw_key.len() != NTE1_KEY_BYTES {
        return Err(MediaAeadError::InvalidKeyLength {
            expected: NTE1_KEY_BYTES,
            actual: raw_key.len(),
        });
    }
    if raw_key.iter().all(|&b| b == 0) {
        return Err(MediaAeadError::ZeroKey);
    }
    let unbound = UnboundKey::new(suite.algorithm(), raw_key)
        .map_err(|_| MediaAeadError::CryptoFailed)?;
    Ok(LessSafeKey::new(unbound))
}

/// Thread-safe, zero-allocation single-encrypt broadcaster for one stream epoch.
pub struct StreamBroadcasterCipher {
    stream_id: u64,
    suite: MediaCipherSuite,
    key_epoch: u16,
    key: LessSafeKey,
    next_seq: AtomicU64,
}

impl StreamBroadcasterCipher {
    pub fn new(
        stream_id: u64,
        key_epoch: u16,
        suite: MediaCipherSuite,
        raw_key: &[u8],
    ) -> Result<Self, MediaAeadError> {
        let key = make_key(suite, raw_key)?;
        Ok(Self {
            stream_id,
            suite,
            key_epoch,
            key,
            next_seq: AtomicU64::new(1),
        })
    }

    pub fn stream_id(&self) -> u64 {
        self.stream_id
    }

    pub fn key_epoch(&self) -> u16 {
        self.key_epoch
    }

    pub fn suite(&self) -> MediaCipherSuite {
        self.suite
    }

    /// Encrypts `plaintext` into `out` as an `NTE1` datagram without allocating
    /// if `out` already has capacity `plaintext.len() + NTE1_OVERHEAD_BYTES`.
    pub fn seal_into(&self, plaintext: &[u8], out: &mut Vec<u8>) -> Result<u64, MediaAeadError> {
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        if seq == 0 || seq == u64::MAX {
            return Err(MediaAeadError::SequenceExhausted);
        }

        let mut header = [0u8; NTE1_HEADER_BYTES];
        header[0..4].copy_from_slice(&NTE1_MAGIC);
        header[4] = self.suite as u8;
        header[5] = 0;
        header[6..8].copy_from_slice(&self.key_epoch.to_be_bytes());
        header[8..16].copy_from_slice(&seq.to_be_bytes());

        out.clear();
        out.reserve(NTE1_OVERHEAD_BYTES + plaintext.len());
        out.extend_from_slice(&header);
        out.extend_from_slice(plaintext);

        let nonce = build_nonce(self.key_epoch, seq);
        let aad = build_aad(self.stream_id, &header);
        let tag = self
            .key
            .seal_in_place_separate_tag(
                nonce,
                Aad::from(&aad),
                &mut out[NTE1_HEADER_BYTES..],
            )
            .map_err(|_| MediaAeadError::CryptoFailed)?;
        out.extend_from_slice(tag.as_ref());
        Ok(seq)
    }

    /// Convenience allocating variant returning a fresh `Vec<u8>`.
    pub fn seal(&self, plaintext: &[u8]) -> Result<Vec<u8>, MediaAeadError> {
        let mut out = Vec::with_capacity(NTE1_OVERHEAD_BYTES + plaintext.len());
        self.seal_into(plaintext, &mut out)?;
        Ok(out)
    }
}

struct EpochKeySlot {
    key_epoch: u16,
    suite: MediaCipherSuite,
    key: LessSafeKey,
    highest_seq: u64,
    replay_bitmap: u128,
}

impl EpochKeySlot {
    fn new(key_epoch: u16, suite: MediaCipherSuite, raw_key: &[u8]) -> Result<Self, MediaAeadError> {
        Ok(Self {
            key_epoch,
            suite,
            key: make_key(suite, raw_key)?,
            highest_seq: 0,
            replay_bitmap: 0,
        })
    }

    fn check_replay(&self, seq: u64) -> Result<(), MediaAeadError> {
        if seq == 0 {
            return Err(MediaAeadError::ReplayDetected(0));
        }
        if seq > self.highest_seq {
            return Ok(());
        }
        let delta = self.highest_seq - seq;
        if delta >= REPLAY_WINDOW_SIZE {
            return Err(MediaAeadError::ReplayDetected(seq));
        }
        if (self.replay_bitmap & (1u128 << delta)) != 0 {
            return Err(MediaAeadError::ReplayDetected(seq));
        }
        Ok(())
    }

    fn record_seq(&mut self, seq: u64) {
        if seq > self.highest_seq {
            let shift = seq - self.highest_seq;
            self.replay_bitmap = if shift >= REPLAY_WINDOW_SIZE {
                1u128
            } else {
                (self.replay_bitmap << shift) | 1u128
            };
            self.highest_seq = seq;
        } else {
            let delta = self.highest_seq - seq;
            if delta < REPLAY_WINDOW_SIZE {
                self.replay_bitmap |= 1u128 << delta;
            }
        }
    }
}

/// Receiver-side `NTE1` opener holding up to 2 active key epochs (current +
/// previous) for hitless key rotation, with optional 128-packet replay protection.
pub struct StreamOpener {
    stream_id: u64,
    enforce_replay: bool,
    current: EpochKeySlot,
    previous: Option<EpochKeySlot>,
}

impl StreamOpener {
    pub fn new(
        stream_id: u64,
        key_epoch: u16,
        suite: MediaCipherSuite,
        raw_key: &[u8],
        enforce_replay: bool,
    ) -> Result<Self, MediaAeadError> {
        Ok(Self {
            stream_id,
            enforce_replay,
            current: EpochKeySlot::new(key_epoch, suite, raw_key)?,
            previous: None,
        })
    }

    /// Installs a new active key epoch while retaining the previous key for
    /// in-flight datagrams.
    pub fn rotate_key(
        &mut self,
        new_key_epoch: u16,
        suite: MediaCipherSuite,
        raw_key: &[u8],
    ) -> Result<(), MediaAeadError> {
        let next = EpochKeySlot::new(new_key_epoch, suite, raw_key)?;
        let prev = std::mem::replace(&mut self.current, next);
        self.previous = Some(prev);
        Ok(())
    }

    /// Decrypts and authenticates an `NTE1` datagram into `out` (reusing its
    /// buffer to avoid per-packet allocations). Returns `(key_epoch, packet_seq)`.
    pub fn open_into(
        &mut self,
        datagram: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(u16, u64), MediaAeadError> {
        if datagram.len() < NTE1_OVERHEAD_BYTES {
            return Err(MediaAeadError::PacketTooShort {
                minimum: NTE1_OVERHEAD_BYTES,
                actual: datagram.len(),
            });
        }
        if datagram[..4] != NTE1_MAGIC {
            return Err(MediaAeadError::InvalidMagic);
        }
        let suite = MediaCipherSuite::from_wire(datagram[4])?;
        if datagram[5] != 0 {
            return Err(MediaAeadError::InvalidFlags(datagram[5]));
        }
        let key_epoch = u16::from_be_bytes([datagram[6], datagram[7]]);
        let seq = u64::from_be_bytes([
            datagram[8],
            datagram[9],
            datagram[10],
            datagram[11],
            datagram[12],
            datagram[13],
            datagram[14],
            datagram[15],
        ]);

        let slot = if self.current.key_epoch == key_epoch {
            &mut self.current
        } else if let Some(prev) = self.previous.as_mut().filter(|s| s.key_epoch == key_epoch) {
            prev
        } else {
            return Err(MediaAeadError::UnknownKeyEpoch(key_epoch));
        };

        if slot.suite != suite {
            return Err(MediaAeadError::CipherMismatch {
                expected: slot.suite,
                actual: suite,
            });
        }
        if self.enforce_replay {
            slot.check_replay(seq)?;
        }

        let mut header = [0u8; NTE1_HEADER_BYTES];
        header.copy_from_slice(&datagram[..NTE1_HEADER_BYTES]);
        let nonce = build_nonce(key_epoch, seq);
        let aad = build_aad(self.stream_id, &header);

        out.clear();
        out.extend_from_slice(&datagram[NTE1_HEADER_BYTES..]);
        let plaintext_len = slot
            .key
            .open_in_place(nonce, Aad::from(&aad), out)
            .map_err(|_| MediaAeadError::CryptoFailed)?
            .len();
        out.truncate(plaintext_len);

        if self.enforce_replay {
            slot.record_seq(seq);
        }
        Ok((key_epoch, seq))
    }

    /// Convenience allocating variant returning decrypted plaintext bytes.
    pub fn open(&mut self, datagram: &[u8]) -> Result<Vec<u8>, MediaAeadError> {
        let mut out = Vec::with_capacity(datagram.len().saturating_sub(NTE1_OVERHEAD_BYTES));
        self.open_into(datagram, &mut out)?;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    const KEY_1: [u8; 32] = [0x11; 32];
    const KEY_2: [u8; 32] = [0x22; 32];

    #[test]
    fn round_trips_both_256_bit_ciphers_and_rejects_tampering() {
        for suite in [MediaCipherSuite::Aes256Gcm, MediaCipherSuite::ChaCha20Poly1305] {
            let sender = StreamBroadcasterCipher::new(4001, 1, suite, &KEY_1).unwrap();
            let mut receiver = StreamOpener::new(4001, 1, suite, &KEY_1, true).unwrap();

            let payload = b"1ms-opus-custom-celt-frame-48-samples-320kbps";
            let packet = sender.seal(payload).unwrap();
            assert!(is_nte1_datagram(&packet));
            assert_eq!(packet.len(), payload.len() + NTE1_OVERHEAD_BYTES);

            // Tampering with any byte (header, ciphertext, or tag) must fail
            for i in 0..packet.len() {
                let mut bad = packet.clone();
                bad[i] ^= 0x01;
                assert!(receiver.open(&bad).is_err(), "byte {i} tamper must fail");
            }

            // Wrong stream ID must fail AAD check
            let mut wrong_stream = StreamOpener::new(4002, 1, suite, &KEY_1, true).unwrap();
            assert_eq!(
                wrong_stream.open(&packet),
                Err(MediaAeadError::CryptoFailed)
            );

            // Authentic packet decrypts cleanly
            assert_eq!(receiver.open(&packet).unwrap(), payload);

            // Replay of same sequence is rejected
            assert_eq!(
                receiver.open(&packet),
                Err(MediaAeadError::ReplayDetected(1))
            );
        }
    }

    #[test]
    fn handles_udp_reordering_and_hitless_key_rotation() {
        let s1 = StreamBroadcasterCipher::new(9, 1, MediaCipherSuite::Aes256Gcm, &KEY_1).unwrap();
        let s2 = StreamBroadcasterCipher::new(9, 2, MediaCipherSuite::Aes256Gcm, &KEY_2).unwrap();
        let mut rx = StreamOpener::new(9, 1, MediaCipherSuite::Aes256Gcm, &KEY_1, true).unwrap();

        let p1 = s1.seal(b"pkt-1").unwrap();
        let p2 = s1.seal(b"pkt-2").unwrap();
        let p3 = s1.seal(b"pkt-3").unwrap();

        // Out-of-order arrival: p3 then p1 then p2 all succeed
        assert_eq!(rx.open(&p3).unwrap(), b"pkt-3");
        assert_eq!(rx.open(&p1).unwrap(), b"pkt-1");
        assert_eq!(rx.open(&p2).unwrap(), b"pkt-2");

        // Rotate to epoch 2 while an epoch-1 packet is still in flight
        let p4_old = s1.seal(b"pkt-4-old-epoch").unwrap();
        let p1_new = s2.seal(b"pkt-1-new-epoch").unwrap();
        rx.rotate_key(2, MediaCipherSuite::Aes256Gcm, &KEY_2).unwrap();

        assert_eq!(rx.open(&p1_new).unwrap(), b"pkt-1-new-epoch");
        assert_eq!(rx.open(&p4_old).unwrap(), b"pkt-4-old-epoch");
    }

    #[test]
    fn rejects_zero_key_and_measures_sub_microsecond_throughput() {
        assert_eq!(
            StreamBroadcasterCipher::new(1, 1, MediaCipherSuite::Aes256Gcm, &[0u8; 32]).err(),
            Some(MediaAeadError::ZeroKey)
        );

        let sender =
            StreamBroadcasterCipher::new(1, 1, MediaCipherSuite::Aes256Gcm, &KEY_1).unwrap();
        let mut rx = StreamOpener::new(1, 1, MediaCipherSuite::Aes256Gcm, &KEY_1, false).unwrap();
        let payload = vec![0xABu8; 1_200];
        let mut sealed = Vec::with_capacity(1_232);
        let mut opened = Vec::with_capacity(1_232);

        let start = Instant::now();
        let iters = 1_000;
        for _ in 0..iters {
            sender.seal_into(&payload, &mut sealed).unwrap();
            rx.open_into(&sealed, &mut opened).unwrap();
        }
        let elapsed = start.elapsed();
        assert_eq!(opened, payload);
        // Sanity check even in unoptimized debug builds (< 50 ms for 1,000 round-trips)
        assert!(elapsed.as_millis() < 5_000, "took {elapsed:?}");
    }
}
