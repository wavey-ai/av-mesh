//! teeperf2 (cmpd9 §5): a 4K viewer's repair request and wire rate after a
//! loss episode. One edge fed on the fast plane (sources from one parent,
//! its upstream repair, a twentieth, from the other), a 4K stream at
//! `CW_MBPS` (247) Mbit/s, 24 parts a second of 1,316-byte symbols, and one
//! UDP listener on the RaptorQ lane (`UdpSession`, its repair adaptive as
//! the client's): 3 s clean, then `CW_EPISODE_MS` (1,000) ms with
//! `CW_LOSS_PERMILLE` (80) of the media datagrams lost on the edge's path
//! to the listener (dropped as they arrive), then clean. Over the last 5 s of `CW_SECONDS` (15): the listener's wire
//! Mbit/s, the repair it asks for, its datagram loss, and parts missing.
//!
//! Run it alone, in release, with `--ignored`.

use super::fast_lane::LaneEdge;
use super::fast_lease::loopback;
use super::video_throughput::{make_frames_shaped, FrameShape};
use super::*;
use av_mesh::client_director::{LegKey, LegStart, SessionLegs, StartFrom};
use av_mesh::client_session::{SessionConfig, UdpSession};
use std::sync::atomic::AtomicBool;

const STREAM: u64 = 9_401;

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// What the listener saw.
#[derive(Debug, Default)]
struct Listened {
    window_bytes: u64,
    window_datagrams: u64,
    objects: u64,
    repair_ppm: u32,
    loss_ppm_max: u32,
    sent: u64,
    lost: u64,
    /// Parts delivered, by number: the span they cover and the missing.
    parts: std::collections::BTreeSet<u64>,
}

async fn listen(
    edge: SocketAddr,
    counting: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    lossy: Arc<AtomicBool>,
    loss_permille: u64,
) -> Listened {
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let _ = socket2::SockRef::from(&socket).set_recv_buffer_size(64 << 20);
    let config = SessionConfig {
        compact: false,
        ..SessionConfig::new(STREAM)
    };
    let mut session = UdpSession::new(config, Instant::now());
    let mut outbox: Vec<(SocketAddr, Vec<u8>)> = Vec::new();
    let start = LegStart {
        from: StartFrom::AfterNewest,
        token: None,
        token_wait: Duration::from_millis(500),
    };
    session.add_leg(LegKey(1), "edge", edge, start, Instant::now(), &mut |to, datagram| {
        outbox.push((to, datagram.to_vec()))
    });
    let mut out = Listened::default();
    let mut buf = vec![0_u8; 65_536];
    while !stop.load(Ordering::Relaxed) {
        for (to, datagram) in outbox.drain(..) {
            let _ = socket.send_to(&datagram, to).await;
        }
        let now = Instant::now();
        session.poll_legs(now, &mut |to, datagram| outbox.push((to, datagram.to_vec())));
        while session.next_event().is_some() {}
        let repair = session.repair();
        out.loss_ppm_max = out.loss_ppm_max.max(repair.loss_ppm);
        out.repair_ppm = repair.loss_ppm;
        let wake = session.next_wake().min(now + Duration::from_millis(5));
        let Ok(Ok((len, peer))) = tokio::time::timeout(
            wake.saturating_duration_since(now),
            socket.recv_from(&mut buf),
        )
        .await
        else {
            continue;
        };
        let datagram = &buf[..len];
        let media = av_mesh::client_udp::Control::decode(datagram).is_none();
        if media && lossy.load(Ordering::Relaxed) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            if state % 1_000 < loss_permille {
                continue;
            }
        }
        session.on_datagram(peer, datagram, Instant::now(), &mut |to, datagram| {
            outbox.push((to, datagram.to_vec()))
        });
        while let Some(object) = session.next_object() {
            out.objects += 1;
            out.parts.insert(object.part);
        }
        if media && counting.load(Ordering::Relaxed) {
            out.window_bytes += len as u64 + crate::charge::IP_UDP_BYTES;
            out.window_datagrams += 1;
        }
    }
    out.sent = session.receiver.sent_datagrams;
    out.lost = session.receiver.lost_datagrams;
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: run it alone, in release"]
async fn a_4k_viewer_s_repair_after_a_loss_episode() {
    let mbps = env_u64("CW_MBPS", 247);
    let seconds = env_u64("CW_SECONDS", 15);
    let episode_ms = env_u64("CW_EPISODE_MS", 1_000);
    let loss_permille = env_u64("CW_LOSS_PERMILLE", 80);
    let fps = 24_u64;
    let shape = FrameShape {
        fps,
        symbol_bytes: 1_316,
        repair_per_sources: 20,
    };
    let frames = make_frames_shaped(STREAM, 0, (seconds * fps) as usize, mbps * 1_000_000, shape);
    // The node's tee ring (the harness's 8,192 entries hold no 4K part).
    let edge = Arc::new(
        LaneEdge::start_with_holes(loopback(61), Duration::ZERO, |config| {
            config.tee_capacity = fast_plane::relay::RelayClassConfig::default().tee_capacity;
        })
        .await,
    );
    let running = Arc::new(AtomicBool::new(true));
    let publisher = {
        let (edge, running) = (Arc::clone(&edge), Arc::clone(&running));
        std::thread::spawn(move || {
            let start = Instant::now();
            for (index, frame) in frames.iter().enumerate() {
                if !running.load(Ordering::Relaxed) {
                    break;
                }
                let due = start + Duration::from_micros(1_000_000 / fps * index as u64);
                if let Some(wait) = due.checked_duration_since(Instant::now()) {
                    std::thread::sleep(wait);
                }
                for (at, datagram) in frame.datagrams.iter().enumerate() {
                    let parent = usize::from(at >= frame.sources);
                    let _ = fast_plane::sys::send_batch(edge.forwarder_fd(parent), 1, |_| {
                        (&datagram[..], edge.relay_port(parent, true))
                    });
                }
            }
        })
    };
    let counting = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let lossy = Arc::new(AtomicBool::new(false));
    let listener = tokio::spawn(listen(
        edge.client_port,
        Arc::clone(&counting),
        Arc::clone(&stop),
        Arc::clone(&lossy),
        loss_permille,
    ));
    // The loss episode, on the listener's path.
    tokio::time::sleep(Duration::from_secs(3)).await;
    lossy.store(true, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(episode_ms)).await;
    lossy.store(false, Ordering::Relaxed);
    let elapsed = 3 + episode_ms / 1_000;
    tokio::time::sleep(Duration::from_secs(seconds.saturating_sub(5).saturating_sub(elapsed))).await;
    counting.store(true, Ordering::Relaxed);
    let started = Instant::now();
    tokio::time::sleep(Duration::from_secs(5)).await;
    counting.store(false, Ordering::Relaxed);
    let window = started.elapsed().as_secs_f64();
    stop.store(true, Ordering::Relaxed);
    let listened = listener.await.unwrap();
    running.store(false, Ordering::Relaxed);
    let _ = tokio::task::spawn_blocking(move || publisher.join()).await;
    println!(
        "4K {mbps} Mbit/s viewer, a {episode_ms} ms episode of {loss_permille}/1,000 loss at 3 s: \
         last 5 s wire {:.1} Mbit/s ({:.0} datagrams/s); repair asked {} ppm at the end, {} at most; \
         datagram loss {:.4} ({} lost of {} counted sent); {} parts, {} missing between the first and last",
        listened.window_bytes as f64 * 8.0 / window / 1e6,
        listened.window_datagrams as f64 / window,
        listened.repair_ppm,
        listened.loss_ppm_max,
        listened.lost as f64 / listened.sent.max(1) as f64,
        listened.lost,
        listened.sent,
        listened.objects,
        match (listened.parts.first(), listened.parts.last()) {
            (Some(first), Some(last)) => (last - first + 1) - listened.parts.len() as u64,
            _ => 0,
        },
    );
    let lane = edge.lane.snapshot_stats();
    println!(
        "  edge fast lane: top-up objects {}, top-up datagrams {}",
        lane.top_up_objects, lane.top_up_datagrams
    );
    let snapshot = edge.cache.relay_ingress_snapshot();
    println!(
        "  edge: decoded {}, rejected {}, video received {}, tee_dropped {}",
        snapshot.decoded_objects,
        snapshot.datagrams_rejected,
        snapshot.fast_plane.video_received,
        snapshot.fast_plane.tee_dropped
    );
    let edge = Arc::try_unwrap(edge).unwrap_or_else(|_| panic!("the edge is held"));
    edge.stop().await;
}
