//! `wavey-rt` Unified Inter-Mesh Backbone Transport for Needletail.
//!
//! Replaces per-object RaptorQ (`raptorq-datagram-fec` + `edge_holes` ARQ) across
//! Needletail's inter-mesh backbone hops with a single zero-TSBPD adaptive
//! sliding-window RLNC + coded ARQ transport covering:
//! - 4K / 8K video objects (`MediaLane::Video4k`: 4 Gbit/s micro-pacer, `W=64` RLNC)
//! - 1 ms Opus Custom / 2.5 ms Opus / 48 kHz 24-bit PCM (`MediaLane::AudioOpus1ms` /
//!   `AudioOpus2_5ms` / `AudioPcm24`: zero-quantum, `W=32` RLNC, 0% clean overhead)
//! - Zero-copy cut-through backbone relays ([`WaveyRtBackboneRelay`])
//!
//! Emits the exact [`DecodedUdpFecPayload`] wire-decoded object type consumed by
//! Needletail's cache, LL-HLS, and WebTransport fan-out pipeline.

use crate::udp_fec::DecodedUdpFecPayload;
use bytes::Bytes;
use clap::ValueEnum;
use mio::{Events, Poll, Token};
use raptorq_fec_transport::{encode_stream_id_prefix, split_stream_id_prefix};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use wavey_rt::mesh::{FrameReassembler, MediaLane, MeshRelay};
use wavey_rt::{Engine, Priority, SessionStats};

const BACKBONE_RX_TOK: Token = Token(101);
const BACKBONE_TX_TOK: Token = Token(102);

/// Selects the Needletail inter-mesh backbone datagram transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MeshTransportMode {
    /// Legacy RaptorQ per-object FEC (`RLS1` / `DatagramFec`).
    #[default]
    Raptorq,
    /// Unified `wavey-rt` adaptive sliding-window RLNC + coded ARQ backbone.
    WaveyRt,
}

impl fmt::Display for MeshTransportMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Raptorq => f.write_str("raptorq"),
            Self::WaveyRt => f.write_str("wavey-rt"),
        }
    }
}

/// Configuration for a `wavey-rt` Needletail backbone receiver or sender lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaveyRtBackboneConfig {
    pub lane: MediaLane,
    pub max_recovery_ms: u64,
    pub max_active_objects: usize,
}

impl WaveyRtBackboneConfig {
    /// Default inter-mesh 4K video backbone lane (zero-TSBPD immediate release,
    /// `W=64` adaptive RLNC, 300 ms recovery ceiling across intercontinental hops).
    pub fn video_backbone() -> Self {
        Self {
            lane: MediaLane::Video4k,
            max_recovery_ms: 300,
            max_active_objects: 256,
        }
    }

    /// Default inter-mesh ultra-low-latency audio lane (`1 ms Opus`, `2.5 ms Opus`,
    /// `48 kHz 24-bit PCM`: zero-quantum immediate transmit, `W=32` adaptive RLNC).
    pub fn audio_backbone() -> Self {
        Self {
            lane: MediaLane::AudioOpus1ms,
            max_recovery_ms: 30,
            max_active_objects: 512,
        }
    }
}

/// Completed media object received over `wavey-rt` with transport recovery metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaveyRtDecodedObject {
    pub frame_id: u32,
    pub priority: Priority,
    pub fec_healed_frags: u16,
    pub rexmit_frags: u16,
    pub decoded: DecodedUdpFecPayload,
}

/// Non-blocking `wavey-rt` backbone ingress receiver emitting [`DecodedUdpFecPayload`].
pub struct WaveyRtBackboneReceiver {
    poll: Poll,
    events: Events,
    engine: Engine,
    reassembler: FrameReassembler,
    accepted_conns: Vec<u32>,
}

impl WaveyRtBackboneReceiver {
    pub fn bind(listen: SocketAddr, cfg: WaveyRtBackboneConfig) -> io::Result<Self> {
        let poll = Poll::new()?;
        let mut engine = Engine::bind(poll.registry(), BACKBONE_RX_TOK, listen, false)?;
        engine.set_listen_config(cfg.lane.session_config(cfg.max_recovery_ms));
        Ok(Self {
            poll,
            events: Events::with_capacity(128),
            engine,
            reassembler: FrameReassembler::new(cfg.max_active_objects),
            accepted_conns: Vec::new(),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.engine.local_addr()
    }

    pub fn completed_objects(&self) -> u64 {
        self.reassembler.completed
    }

    pub fn stats_for(&self, conn_idx: usize) -> Option<SessionStats> {
        let cid = *self.accepted_conns.get(conn_idx)?;
        self.engine.stats(cid)
    }

    /// Services the UDP socket, runs timers/repairs, and drains any newly completed
    /// [`WaveyRtDecodedObject`]s ready for the Needletail cache / fan-out plane.
    pub fn poll_objects(
        &mut self,
        max_wait: Duration,
        out: &mut Vec<WaveyRtDecodedObject>,
    ) -> io::Result<usize> {
        let now = Instant::now();
        self.engine.service(now)?;
        while let Some(cid) = self.engine.pop_accepted() {
            self.accepted_conns.push(cid);
        }

        let mut added = 0usize;
        let reasm = &mut self.reassembler;
        while self
            .engine
            .recv_any_with(Instant::now(), |_cid, meta, data| {
                if let Some(obj) = reasm.push(meta, data) {
                    let decoded = match split_stream_id_prefix(&obj.payload) {
                        Some((stream_id, body)) => DecodedUdpFecPayload {
                            stream_id: Some(stream_id),
                            payload: Bytes::copy_from_slice(body),
                        },
                        None => DecodedUdpFecPayload {
                            stream_id: None,
                            payload: Bytes::from(obj.payload),
                        },
                    };
                    out.push(WaveyRtDecodedObject {
                        frame_id: obj.frame_id,
                        priority: obj.priority,
                        fec_healed_frags: obj.fec_healed_frags,
                        rexmit_frags: obj.rexmit_frags,
                        decoded,
                    });
                    added += 1;
                }
            })
            .is_some()
        {}

        if added == 0 && !max_wait.is_zero() {
            let wait = self
                .engine
                .next_timeout(Instant::now())
                .unwrap_or(max_wait)
                .min(max_wait);
            let _ = self.poll.poll(&mut self.events, Some(wait));
        }
        Ok(added)
    }
}

/// Non-blocking `wavey-rt` backbone sender framing Needletail `stream_id`-prefixed objects.
pub struct WaveyRtBackboneSender {
    poll: Poll,
    events: Events,
    engine: Engine,
    conn_id: u32,
    lane: MediaLane,
    frame_buf: Vec<u8>,
}

impl WaveyRtBackboneSender {
    pub fn connect(peer: SocketAddr, cfg: WaveyRtBackboneConfig) -> io::Result<Self> {
        let poll = Poll::new()?;
        let bind: SocketAddr = if peer.is_ipv4() {
            "0.0.0.0:0".parse().unwrap()
        } else {
            "[::]:0".parse().unwrap()
        };
        let mut engine = Engine::bind(poll.registry(), BACKBONE_TX_TOK, bind, false)?;
        let conn_id = engine.connect(
            Instant::now(),
            peer,
            cfg.lane.session_config(cfg.max_recovery_ms),
        );
        Ok(Self {
            poll,
            events: Events::with_capacity(64),
            engine,
            conn_id,
            lane: cfg.lane,
            frame_buf: Vec::with_capacity(64 * 1024),
        })
    }

    pub fn is_connected(&self) -> bool {
        self.engine.is_connected(self.conn_id)
    }

    pub fn service(&mut self, max_wait: Duration) -> io::Result<()> {
        self.engine.service(Instant::now())?;
        if !max_wait.is_zero() {
            let wait = self
                .engine
                .next_timeout(Instant::now())
                .unwrap_or(max_wait)
                .min(max_wait);
            let _ = self.poll.poll(&mut self.events, Some(wait));
        }
        Ok(())
    }

    /// Sends one Needletail media object (`stream_id` + opaque `payload`), automatically
    /// tagging priority and slicing large 4K frames into MTU-aligned fragments.
    pub fn send_object(
        &mut self,
        stream_id: u64,
        frame_id: u32,
        is_keyframe: bool,
        payload: &[u8],
    ) -> io::Result<usize> {
        self.frame_buf.clear();
        self.frame_buf
            .extend_from_slice(&encode_stream_id_prefix(stream_id));
        self.frame_buf.extend_from_slice(payload);
        let prio = self.lane.default_priority(is_keyframe);
        let frags = self
            .engine
            .send_frame(Instant::now(), self.conn_id, frame_id, prio, &self.frame_buf)
            .ok_or_else(|| io::Error::new(io::ErrorKind::WouldBlock, "wavey-rt send ring full"))?;
        self.engine.service(Instant::now())?;
        Ok(frags)
    }

    pub fn stats(&self) -> Option<SessionStats> {
        self.engine.stats(self.conn_id)
    }
}

/// Zero-copy cut-through backbone relay wrapper over [`MeshRelay`].
pub struct WaveyRtBackboneRelay {
    inner: MeshRelay,
}

impl WaveyRtBackboneRelay {
    pub fn bind(
        listen: SocketAddr,
        downstream_peers: &[SocketAddr],
        cfg: WaveyRtBackboneConfig,
    ) -> io::Result<Self> {
        let inner = MeshRelay::bind(listen, downstream_peers, cfg.lane, cfg.max_recovery_ms)?;
        Ok(Self { inner })
    }

    pub fn listen_addr(&self) -> SocketAddr {
        self.inner.listen_addr()
    }

    pub fn all_downstream_connected(&self) -> bool {
        self.inner.all_downstream_connected()
    }

    pub fn forwarded_pkts(&self) -> u64 {
        self.inner.forwarded_pkts()
    }

    pub fn step(&mut self, max_wait: Duration) -> io::Result<usize> {
        self.inner.step(max_wait)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_hop_cut_through_4k_video_and_opus1ms_audio_round_trip() {
        // 1. 2-hop 4K Video backbone: Origin -> Cut-Through Relay -> Edge
        let video_cfg = WaveyRtBackboneConfig::video_backbone();
        let mut edge = WaveyRtBackboneReceiver::bind("127.0.0.1:0".parse().unwrap(), video_cfg)
            .expect("bind video edge");
        let mut relay = WaveyRtBackboneRelay::bind(
            "127.0.0.1:0".parse().unwrap(),
            &[edge.local_addr()],
            video_cfg,
        )
        .expect("bind video relay");
        let mut origin = WaveyRtBackboneSender::connect(relay.listen_addr(), video_cfg)
            .expect("connect video origin");

        let hs_deadline = Instant::now() + Duration::from_secs(3);
        let mut out = Vec::new();
        while (!origin.is_connected() || !relay.all_downstream_connected())
            && Instant::now() < hs_deadline
        {
            origin.service(Duration::from_millis(1)).unwrap();
            relay.step(Duration::from_millis(1)).unwrap();
            edge.poll_objects(Duration::from_millis(1), &mut out).unwrap();
        }
        assert!(origin.is_connected(), "origin->relay handshake connected");
        assert!(relay.all_downstream_connected(), "relay->edge handshake connected");

        let stream_id = 0x5741_5645_5934_4B01u64;
        let idr_4k: Vec<u8> = (0..180_000).map(|i| (i * 31 % 251) as u8).collect();
        let p_frame: Vec<u8> = (0..64_000).map(|i| (i * 17 % 241) as u8).collect();
        origin.send_object(stream_id, 0, true, &idr_4k).unwrap();
        origin.send_object(stream_id, 1, false, &p_frame).unwrap();

        let deadline = Instant::now() + Duration::from_secs(3);
        while out.len() < 2 && Instant::now() < deadline {
            origin.service(Duration::from_millis(1)).unwrap();
            relay.step(Duration::from_millis(1)).unwrap();
            edge.poll_objects(Duration::from_millis(1), &mut out).unwrap();
        }
        assert_eq!(out.len(), 2, "both 4K frames arrived through 2-hop relay");
        assert_eq!(out[0].decoded.stream_id, Some(stream_id));
        assert_eq!(out[0].decoded.payload.as_ref(), idr_4k.as_slice());
        assert_eq!(out[0].priority, Priority::Idr);
        assert_eq!(out[1].decoded.stream_id, Some(stream_id));
        assert_eq!(out[1].decoded.payload.as_ref(), p_frame.as_slice());
        assert!(relay.forwarded_pkts() > 150);

        // 2. 1 ms Opus Custom (80 B) & 48 kHz 24-bit PCM (288 B) Audio backbone lane
        let audio_cfg = WaveyRtBackboneConfig::audio_backbone();
        let mut audio_rx =
            WaveyRtBackboneReceiver::bind("127.0.0.1:0".parse().unwrap(), audio_cfg)
                .expect("bind audio rx");
        let mut audio_tx = WaveyRtBackboneSender::connect(audio_rx.local_addr(), audio_cfg)
            .expect("connect audio tx");
        let mut aout = Vec::new();
        let hs_deadline = Instant::now() + Duration::from_secs(3);
        while !audio_tx.is_connected() && Instant::now() < hs_deadline {
            audio_tx.service(Duration::from_millis(1)).unwrap();
            audio_rx
                .poll_objects(Duration::from_millis(1), &mut aout)
                .unwrap();
        }
        assert!(audio_tx.is_connected());

        let opus_stream = 0x4F50_5553_314D_5300u64;
        let opus_pkt = vec![0xA5u8; 80];
        let pcm_pkt = vec![0x5Au8; 288];
        audio_tx.send_object(opus_stream, 10, false, &opus_pkt).unwrap();
        audio_tx.send_object(opus_stream, 11, false, &pcm_pkt).unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while aout.len() < 2 && Instant::now() < deadline {
            audio_tx.service(Duration::from_millis(1)).unwrap();
            audio_rx
                .poll_objects(Duration::from_millis(1), &mut aout)
                .unwrap();
        }
        assert_eq!(aout.len(), 2);
        assert_eq!(aout[0].priority, Priority::Audio);
        assert_eq!(aout[0].decoded.stream_id, Some(opus_stream));
        assert_eq!(aout[0].decoded.payload.as_ref(), opus_pkt.as_slice());
        assert_eq!(aout[1].decoded.payload.as_ref(), pcm_pkt.as_slice());
    }
}
