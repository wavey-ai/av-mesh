//! The start of a session at a subscriber, in process (integration 6,
//! addenda 5 and 6): a subscriber that joins a live stream, and the same
//! subscriber held across the stream's next session starts, on the compact
//! lane (1 ms PCM, one datagram a part) and on the RaptorQ lane (4K-sized
//! frames). The edge is fed on the fast plane, its tee and commit on their
//! own thread, as deployed.
//!
//! On the local lab a new subscriber's first parts came on the cache-fed
//! lane from the edge's committed head, which is behind the fast plane's
//! live part by the commit's lag (about 40 parts of 1 ms audio, a part or
//! more of 4K), while the fast lane already carried the live parts: the
//! first parts came late and out of order. The rule here, the same for every
//! lane and stream size: every one of a session's first 100 parts (from the
//! subscriber's first, or the session's first for a held subscriber) comes
//! once, in order, within the playout bound of its publication.

use super::fast_lane::{packaged_envelope, LaneEdge, Packaging};
use super::fast_lease::loopback;
use super::*;
use av_mesh::client_director::{LegEvent, LegKey, LegStart, SessionLegs, StartFrom};
use av_mesh::client_session::{SessionConfig, UdpSession};
use av_mesh::client_udp::ObjectKind as UdpObjectKind;
use std::sync::atomic::AtomicBool;

const STREAM: u64 = 9;
const SESSIONS: u64 = 3;
const JUDGED: u64 = 100;

#[derive(Debug, Clone, Copy)]
struct Lane {
    name: &'static str,
    packaging: Packaging,
    video: bool,
    part: Duration,
    len: usize,
    bound: Duration,
    /// Parts a session runs for.
    parts: u64,
}

const COMPACT: Lane = Lane {
    name: "compact lane (1 ms PCM)",
    packaging: Packaging::Pcm,
    video: false,
    part: Duration::from_millis(1),
    len: 288,
    bound: Duration::from_millis(20),
    parts: 400,
};

const RAPTORQ: Lane = Lane {
    name: "RaptorQ lane (300 kB at 24 fps)",
    packaging: Packaging::Fmp4Video,
    video: true,
    part: Duration::from_micros(41_667),
    len: 300_000,
    bound: Duration::from_millis(100),
    parts: 145,
};

/// The parts a session's subscriber is judged by are told apart by their
/// length.
fn len_of(lane: Lane, session: u64) -> usize {
    lane.len + session as usize * 8
}

fn symbols(lane: Lane, epoch: u64, sequence: u64, session: u64, deadline_us: u64) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let (envelope, _) = packaged_envelope(lane.packaging, STREAM, epoch, sequence, len_of(lane, session));
    if lane.video {
        fast_test_symbols(&envelope, relay_session::MediaPriority::VideoKey, 1_088, 400, 4, deadline_us)
    } else {
        fast_test_symbols(&envelope, relay_session::MediaPriority::Audio, 1_088, 400, 0, deadline_us)
    }
}

/// What the subscriber took: each part, its length and when it came.
#[derive(Debug, Default)]
struct Taken {
    parts: Vec<(u64, usize, Instant)>,
    /// The lane of each of `parts`.
    lanes: Vec<av_mesh::client_udp::Lane>,
    events: Vec<LegEvent>,
}

async fn subscribe(edge: SocketAddr, stop: Arc<AtomicBool>) -> Taken {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let _ = socket2::SockRef::from(&socket).set_recv_buffer_size(16 << 20);
    let mut session = UdpSession::new(SessionConfig::new(STREAM), Instant::now());
    let mut outbox: Vec<(SocketAddr, Vec<u8>)> = Vec::new();
    let start = LegStart {
        from: StartFrom::AfterNewest,
        token: None,
        token_wait: Duration::from_millis(500),
    };
    session.add_leg(LegKey(1), "edge", edge, start, Instant::now(), &mut |to, datagram| {
        outbox.push((to, datagram.to_vec()))
    });
    let mut taken = Taken::default();
    let mut buf = vec![0_u8; 65_536];
    loop {
        for (to, datagram) in outbox.drain(..) {
            let _ = socket.send_to(&datagram, to).await;
        }
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let now = Instant::now();
        session.poll_legs(now, &mut |to, datagram| outbox.push((to, datagram.to_vec())));
        while let Some(event) = session.next_event() {
            taken.events.push(event);
        }
        if !outbox.is_empty() {
            continue;
        }
        let wait = session
            .next_wake()
            .saturating_duration_since(now)
            .min(Duration::from_millis(5));
        let Ok(Ok((len, peer))) = tokio::time::timeout(wait, socket.recv_from(&mut buf)).await
        else {
            continue;
        };
        session.on_datagram(peer, &buf[..len], Instant::now(), &mut |to, datagram| {
            outbox.push((to, datagram.to_vec()))
        });
        let mut pushed = session.receiver.last_lane.take();
        while let Some(object) = session.next_object() {
            let lane = pushed.take().unwrap_or(av_mesh::client_udp::Lane::Compact);
            if object.kind == UdpObjectKind::Part {
                taken.parts.push((object.part, object.payload.len(), Instant::now()));
                taken.lanes.push(lane);
            }
        }
    }
    session.leave(&mut |to, datagram| outbox.push((to, datagram.to_vec())));
    for (to, datagram) in outbox.drain(..) {
        let _ = socket.send_to(&datagram, to).await;
    }
    taken
}

/// Three sessions of the stream, each numbered from 0, a subscriber that
/// joins 40 parts into the first and is held across the others. The
/// problems found, empty when every judged part came once, in order and
/// within the bound.
async fn run(lane: Lane, ip: u8) -> Vec<String> {
    // The tee short of time on the large-part lane, as on a busy edge: its
    // commits come a part behind the fast plane.
    let edge = LaneEdge::start_configured(loopback(ip), Duration::ZERO, 64, true, |config| {
        config.test_video_tee_spin_ns = 40_000;
    })
    .await;
    let deadline_us = now_unix_us() + 300_000_000;
    let stop = Arc::new(AtomicBool::new(false));
    let base = now_unix_us();
    // When each part of each session was published.
    let mut published: Vec<Vec<Instant>> = Vec::new();
    let mut subscriber = None;
    for session in 0..SESSIONS {
        let epoch = base + session * 1_000_000;
        let start = Instant::now();
        let mut times = Vec::with_capacity(lane.parts as usize);
        for sequence in 0..lane.parts {
            tokio::time::sleep_until((start + lane.part * sequence as u32).into()).await;
            let datagrams = symbols(lane, epoch, sequence, session, deadline_us);
            times.push(Instant::now());
            edge.send(lane.video, &datagrams, false).await;
            if session == 0 && sequence == 40 {
                let stop = Arc::clone(&stop);
                let port = edge.client_port;
                subscriber = Some(tokio::spawn(subscribe(port, stop)));
            }
        }
        published.push(times);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    stop.store(true, Ordering::Relaxed);
    let taken = subscriber.expect("a subscriber").await.unwrap();
    edge.stop().await;

    let mut problems = Vec::new();
    for session in 0..SESSIONS {
        let mine: Vec<(u64, Instant)> = taken
            .parts
            .iter()
            .filter(|(_, len, _)| *len == len_of(lane, session))
            .map(|(part, _, at)| (*part, *at))
            .collect();
        let lanes: Vec<av_mesh::client_udp::Lane> = taken
            .parts
            .iter()
            .zip(&taken.lanes)
            .filter(|((_, len, _), _)| *len == len_of(lane, session))
            .map(|(_, lane)| *lane)
            .take(8)
            .collect();
        use av_mesh::client_udp::Lane::{CompactFast, Fast};
        if !lanes.first().is_some_and(|first| matches!(first, Fast | CompactFast)) {
            problems.push(format!(
                "{}: session {session}: its first parts not on the fast lane: {lanes:?}",
                lane.name
            ));
        }
        let Some(first) = mine.first().map(|(part, _)| *part) else {
            problems.push(format!("{}: session {session}: no part", lane.name));
            continue;
        };
        let from = if session == 0 { first } else { 0 };
        let judged: Vec<(u64, Instant)> = mine
            .iter()
            .copied()
            .filter(|(part, _)| *part < from + JUDGED)
            .collect();
        let order: Vec<u64> = judged.iter().map(|(part, _)| *part).collect();
        let wanted: Vec<u64> = (from..from + JUDGED).collect();
        if order != wanted {
            let out: Vec<(usize, u64)> = order
                .iter()
                .enumerate()
                .filter(|(at, part)| wanted.get(*at) != Some(*part))
                .map(|(at, part)| (at, *part))
                .take(12)
                .collect();
            problems.push(format!(
                "{}: session {session}: the first {JUDGED} parts from {from} not once in order ({} taken; first misplaced {out:?})",
                lane.name,
                order.len()
            ));
        }
        let late: Vec<(u64, u128)> = judged
            .iter()
            .filter_map(|(part, at)| {
                let late = at.saturating_duration_since(published[session as usize][*part as usize]);
                (late > lane.bound).then_some((*part, late.as_millis()))
            })
            .take(12)
            .collect();
        if !late.is_empty() {
            problems.push(format!(
                "{}: session {session}: parts past the {} ms bound (part, ms): {late:?}",
                lane.name,
                lane.bound.as_millis()
            ));
        }
    }
    if taken
        .events
        .iter()
        .any(|event| matches!(event, LegEvent::Failed { .. } | LegEvent::Moved { .. }))
    {
        problems.push(format!("{}: {:?}", lane.name, taken.events));
    }
    problems
}

/// Every one of the first 100 parts of a join and of two session starts
/// once, in order, within the playout bound, on both lanes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_starts_on_the_fast_lane_in_order_and_on_time() {
    let mut problems = run(COMPACT, 110).await;
    problems.extend(run(RAPTORQ, 111).await);
    assert!(problems.is_empty(), "{problems:#?}");
}
