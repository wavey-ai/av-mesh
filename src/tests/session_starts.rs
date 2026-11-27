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
//!
//! cmpd9 (the referee's held sessions on Linode): the held 4K viewers'
//! reports and files kept only their first session. The receiver took the
//! later sessions, but `needletail-udp-client` recorded parts by number
//! alone: a later session's parts, numbered from 0 again, were duplicates
//! of the session before in its ledger (no silence ended, no part counted)
//! and "late" in its ordered files (in neither). The record rule here:
//! every part the receiver takes is in the record, each session's parts in
//! their order, the sessions one after the other, none a duplicate.

use super::fast_lane::{packaged_envelope, LaneEdge, Packaging};
use super::fast_lease::loopback;
use super::*;
use av_mesh::client_director::{LegEvent, LegKey, LegStart, SessionLegs, StartFrom};
use av_mesh::client_session::{SessionConfig, UdpSession};
use av_mesh::client_record::{Mark, OrderedOutput, PartLedger, ORDER_LIMITS};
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
    /// What `needletail-udp-client` records of the same parts: its ledger
    /// and its ordered arrivals file (a line `length,part` a part).
    ledger: Option<PartLedger>,
    duplicates: u64,
    file: Vec<u8>,
    sessions_written: u64,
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
    let mut ledger = PartLedger::new(av_mesh::client_compact::STALE_PARTS);
    let mut output = OrderedOutput::new(Some(Vec::new()), None::<Vec<u8>>, ORDER_LIMITS);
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
            let flow = session.receiver.flows;
            let lane = pushed.take().unwrap_or(av_mesh::client_udp::Lane::Compact);
            if object.kind == UdpObjectKind::Part {
                taken.parts.push((object.part, object.payload.len(), Instant::now()));
                taken.lanes.push(lane);
                // As the client records it.
                if ledger.receive_in(flow, object.part) == Mark::Duplicate {
                    taken.duplicates += 1;
                    continue;
                }
                let line = format!("{},{}\n", object.payload.len(), object.part);
                output
                    .push_in(flow, object.part, Some(line), None, Instant::now())
                    .unwrap();
            }
        }
    }
    session.leave(&mut |to, datagram| outbox.push((to, datagram.to_vec())));
    for (to, datagram) in outbox.drain(..) {
        let _ = socket.send_to(&datagram, to).await;
    }
    taken.sessions_written = output.finish().unwrap().sessions;
    taken.ledger = Some(ledger);
    taken.file = output.into_files().0.unwrap_or_default();
    taken
}

/// Three sessions of the stream, each numbered from 0, a subscriber that
/// joins 40 parts into the first and is held across the others. The
/// problems found: of the starts (empty when every judged part came once,
/// in order and within the bound) and of the client's record (empty when
/// it holds every part taken, see [`record_problems`]).
async fn run(lane: Lane, ip: u8) -> (Vec<String>, Vec<String>) {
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
    let record = record_problems(lane, &taken);
    (problems, record)
}

/// What the client's record lacks of what its receiver took: the arrivals
/// file must hold each session's parts taken, in part order, the sessions
/// one after the other; the ledger must count every part taken once, by
/// session, and none a duplicate.
fn record_problems(lane: Lane, taken: &Taken) -> Vec<String> {
    let mut problems = Vec::new();
    let mut wanted: Vec<(usize, u64)> = Vec::new();
    let mut per_session = Vec::new();
    for session in 0..SESSIONS {
        let len = len_of(lane, session);
        let mut numbers: Vec<u64> = taken
            .parts
            .iter()
            .filter(|(_, got, _)| *got == len)
            .map(|(part, _, _)| *part)
            .collect();
        numbers.sort_unstable();
        numbers.dedup();
        per_session.push(numbers.len() as u64);
        wanted.extend(numbers.into_iter().map(|part| (len, part)));
    }
    let written: Vec<(usize, u64)> = String::from_utf8_lossy(&taken.file)
        .lines()
        .filter_map(|line| {
            let (len, part) = line.split_once(',')?;
            Some((len.parse().ok()?, part.parse().ok()?))
        })
        .collect();
    let in_file: Vec<usize> = (0..SESSIONS)
        .map(|session| written.iter().filter(|(len, _)| *len == len_of(lane, session)).count())
        .collect();
    if written != wanted {
        problems.push(format!(
            "{}: the arrivals file is not the parts taken, by session in part order: taken by session {per_session:?}, in the file {in_file:?}",
            lane.name
        ));
    }
    let Some(ledger) = &taken.ledger else {
        return problems;
    };
    let by_session: Vec<u64> = ledger.sessions().iter().map(|s| s.received_parts).collect();
    if taken.duplicates != 0
        || ledger.received() != per_session.iter().sum::<u64>()
        || by_session != per_session
    {
        problems.push(format!(
            "{}: the ledger: {} duplicates, received {} by session {by_session:?}; taken by session {per_session:?}",
            lane.name,
            taken.duplicates,
            ledger.received()
        ));
    }
    if taken.sessions_written != SESSIONS {
        problems.push(format!(
            "{}: the file wrote {} sessions",
            lane.name, taken.sessions_written
        ));
    }
    problems
}

/// Every one of the first 100 parts of a join and of two session starts
/// once, in order, within the playout bound, on both lanes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_starts_on_the_fast_lane_in_order_and_on_time() {
    let mut problems = run(COMPACT, 110).await.0;
    problems.extend(run(RAPTORQ, 111).await.0);
    assert!(problems.is_empty(), "{problems:#?}");
}

/// cmpd9: a viewer held across two restarts of the sender, each session
/// numbered from 0 (the first joined at its part 40): the client's ledger
/// and arrivals file hold every part its receiver took, by session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_viewer_s_record_keeps_every_session_s_parts() {
    let mut problems = run(COMPACT, 112).await.1;
    problems.extend(run(RAPTORQ, 113).await.1);
    assert!(problems.is_empty(), "{problems:#?}");
}

// ------------------------------------------------- the lanes' hand-over

/// A viewer for [`no_part_is_left_to_neither_lane`]: one leg at `first`
/// until `move_to` is asked for (`moving` set), then a leg at that edge
/// from the part after its newest, as a mover's replacement asks, and the
/// first leg released. What came out, in order: each part's length and
/// number, and the copies the receiver took twice.
async fn view_and_move(
    first: SocketAddr,
    move_to: Option<SocketAddr>,
    moving: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
) -> (Vec<(usize, u64)>, u64) {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let _ = socket2::SockRef::from(&socket).set_recv_buffer_size(16 << 20);
    let mut session = UdpSession::new(SessionConfig::new(STREAM), Instant::now());
    let mut outbox: Vec<(SocketAddr, Vec<u8>)> = Vec::new();
    let start = LegStart {
        from: StartFrom::AfterNewest,
        token: None,
        token_wait: Duration::from_millis(500),
    };
    session.add_leg(LegKey(1), "a", first, start, Instant::now(), &mut |to, datagram| {
        outbox.push((to, datagram.to_vec()))
    });
    let mut moved = false;
    let mut out = Vec::new();
    let mut buf = vec![0_u8; 65_536];
    loop {
        for (to, datagram) in outbox.drain(..) {
            let _ = socket.send_to(&datagram, to).await;
        }
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let now = Instant::now();
        if let (Some(to), false) = (move_to, moved) {
            if moving.load(Ordering::Relaxed) {
                moved = true;
                session.add_leg(LegKey(2), "b", to, start, now, &mut |to, datagram| {
                    outbox.push((to, datagram.to_vec()))
                });
                session.release_leg(LegKey(1), now, &mut |to, datagram| {
                    outbox.push((to, datagram.to_vec()))
                });
                continue;
            }
        }
        session.poll_legs(now, &mut |to, datagram| outbox.push((to, datagram.to_vec())));
        while session.next_event().is_some() {}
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
        while let Some(object) = session.next_object() {
            if object.kind == UdpObjectKind::Part {
                out.push((object.payload.len(), object.part));
            }
        }
    }
    session.leave(&mut |to, datagram| outbox.push((to, datagram.to_vec())));
    for (to, datagram) in outbox.drain(..) {
        let _ = socket.send_to(&datagram, to).await;
    }
    (out, session.receiver.duplicate_parts)
}

/// The integrator's lost part (int8, joins3 + cpuadmit3): every
/// admission at both edges is held open 30 ms once its client is in the
/// fast lane's snapshot, while the stream's parts are committed and
/// forwarded (`LaneEdge::hold_admissions`). A viewer that joins a live
/// stream, one that moves to the edge (its replacement leg names the part
/// after its newest), and both held across a session start (numbered from
/// 0): from the first part each takes, every part of each session comes
/// out once, none skipped. On 53b739e a live join whose cache-fed lane
/// sent the committed head during the hold had its position moved to the
/// fast plane's live part + 1: the parts between went by neither lane.
async fn no_part_is_left_to_neither_lane(lane: Lane, ip: u8) -> Vec<String> {
    let hold = Duration::from_millis(30);
    LaneEdge::hold_admissions(loopback(ip), hold);
    LaneEdge::hold_admissions(loopback(ip + 1), hold);
    // The video tee 120 µs a datagram behind (34 ms a 300 kB part): the
    // commit of the fast plane's live part comes most of a part after it.
    fn spin(config: &mut fast_plane::relay::RelayClassConfig) {
        config.test_video_tee_spin_ns = 120_000;
    }
    let edge = LaneEdge::start_configured(loopback(ip), Duration::ZERO, 64, true, spin).await;
    let other = LaneEdge::start_configured(loopback(ip + 1), Duration::ZERO, 64, true, spin).await;
    let deadline_us = now_unix_us() + 300_000_000;
    let stop = Arc::new(AtomicBool::new(false));
    let moving = Arc::new(AtomicBool::new(false));
    let base = now_unix_us();
    let mut viewers: Vec<(&str, tokio::task::JoinHandle<(Vec<(usize, u64)>, u64)>)> = Vec::new();
    let parts = lane.parts;
    let at = |share: u64| parts * share / 10;
    for session in 0..2 {
        let epoch = base + session * 1_000_000;
        let start = Instant::now();
        for sequence in 0..parts {
            tokio::time::sleep_until((start + lane.part * sequence as u32).into()).await;
            let datagrams = symbols(lane, epoch, sequence, session, deadline_us);
            edge.send(lane.video, &datagrams, false).await;
            other.send(lane.video, &datagrams, false).await;
            if session > 0 {
                continue;
            }
            let (port, other_port) = (edge.client_port, other.client_port);
            let spawn = |first, move_to| {
                tokio::spawn(view_and_move(first, move_to, Arc::clone(&moving), Arc::clone(&stop)))
            };
            if sequence == at(1) {
                // Keeps the edge's cache-fed sender running.
                viewers.push(("early", spawn(port, None)));
            } else if sequence == at(2) {
                viewers.push(("mover", spawn(other_port, Some(port))));
            } else if sequence == at(4) {
                viewers.push(("join", spawn(port, None)));
            } else if sequence == at(5) {
                viewers.push(("join 2", spawn(port, None)));
            } else if sequence == at(7) {
                viewers.push(("join 3", spawn(port, None)));
            } else if sequence == at(6) {
                moving.store(true, Ordering::Relaxed);
            }
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    stop.store(true, Ordering::Relaxed);
    let mut problems = Vec::new();
    for (name, viewer) in viewers {
        let (out, receiver_duplicates) = viewer.await.unwrap();
        for session in 0..2_u64 {
            let mine: Vec<u64> = out
                .iter()
                .filter(|(len, _)| *len == len_of(lane, session))
                .map(|(_, part)| *part)
                .collect();
            let Some(&first) = mine.iter().min() else {
                problems.push(format!("{}: {name}: session {session}: no part", lane.name));
                continue;
            };
            let from = if session == 0 { first } else { 0 };
            let mut sorted = mine.clone();
            sorted.sort_unstable();
            let twice = sorted.windows(2).filter(|pair| pair[0] == pair[1]).count();
            sorted.dedup();
            let missing: Vec<u64> = (from..parts).filter(|part| sorted.binary_search(part).is_err()).collect();
            if !missing.is_empty() || twice > 0 {
                problems.push(format!(
                    "{}: {name}: session {session}: from {from}, {} missing {:?}, {twice} twice (receiver duplicates {receiver_duplicates})",
                    lane.name,
                    missing.len(),
                    &missing[..missing.len().min(12)]
                ));
            }
        }
    }
    let joined_behind = edge.stats.admitted_live_behind.load(Ordering::Relaxed);
    let joined_live = edge.stats.admitted_live.load(Ordering::Relaxed);
    eprintln!("{}: live joins at the start {joined_live}, behind it {joined_behind}", lane.name);
    edge.stop().await;
    other.stop().await;
    if !problems.is_empty() {
        problems.push(format!("live joins at the start {joined_live}, behind it {joined_behind}"));
    }
    problems
}

/// See [`no_part_is_left_to_neither_lane`], on both lanes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_admission_leaves_no_part_to_neither_lane() {
    let mut problems = no_part_is_left_to_neither_lane(COMPACT, 114).await;
    problems.extend(no_part_is_left_to_neither_lane(RAPTORQ, 116).await);
    assert!(problems.is_empty(), "{problems:#?}");
}

// ------------------------------------------- a part that completes late

/// A fast-lane viewer with no NACK (rm/latepromote bench's): each part
/// that became whole at it, in order, a part once per decode.
fn raw_fast_viewer(edge: SocketAddr, stop: Arc<AtomicBool>) -> Vec<u64> {
    use av_mesh::client_udp::{Control, ObjectReceiver, RepairPolicy};
    use std::os::fd::AsRawFd;
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let _ = socket2::SockRef::from(&socket).set_recv_buffer_size(16 << 20);
    socket.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
    let subscribe = |token| {
        Control::Subscribe {
            stream_id: STREAM,
            from_part: None,
            repair: RepairPolicy::default(),
            token,
            fast_lane: true,
            compact: None,
            others: Vec::new(),
            resume: false,
        }
        .encode()
    };
    let mut buf = vec![0_u8; 65_536];
    let mut taken = Vec::new();
    let token = loop {
        let _ = socket.send_to(&subscribe(None), edge);
        match socket.recv_from(&mut buf) {
            Ok((len, _)) => {
                if let Some(Control::Token { token, .. }) = Control::decode(&buf[..len]) {
                    break token;
                }
            }
            Err(_) if stop.load(Ordering::Relaxed) => return taken,
            Err(_) => {}
        }
    };
    let _ = socket.send_to(&subscribe(Some(token)), edge);
    socket.set_nonblocking(true).unwrap();
    let mut receiver = ObjectReceiver::new();
    let fd = socket.as_raw_fd();
    let mut last_keep = Instant::now();
    loop {
        if fast_plane::sys::wait_readable(&[fd], 20).unwrap_or(0) == 0 && stop.load(Ordering::Relaxed) {
            break;
        }
        if last_keep.elapsed() > Duration::from_millis(500) {
            let _ = socket.send_to(&subscribe(Some(token)), edge);
            last_keep = Instant::now();
        }
        while let Ok((len, _)) = socket.recv_from(&mut buf) {
            if Control::decode(&buf[..len]).is_some() {
                continue;
            }
            for object in receiver.push_all(av_mesh::client_compact::LegId::FIRST, &buf[..len]) {
                if object.kind == UdpObjectKind::Part {
                    taken.push(object.part);
                }
            }
        }
    }
    let _ = socket.send_to(&Control::Unsubscribe { stream_id: STREAM, token }.encode(), edge);
    taken
}

/// rm/latepromote's `alt2` (int8): at a switch of the edge's primary parent
/// a part can become whole at the edge after later parts, from symbols the
/// fast lane does not forward (the promoted parent's replay), when the lane
/// had forwarded its first symbols already. Here: part 20 of 4K-sized
/// parts reaches the edge's fast plane with half its sources only (the
/// lane forwards them; neither the edge nor the viewer can decode), parts
/// 21..40 come whole, and 150 ms later part 20 is committed whole into the
/// edge's cache (as a replay or the cache mesh would). The viewer (fast
/// lane, no NACK) takes every part from its first once, part 20 included.
/// Before, part 20 was the fast lane's (it had claimed it) and the
/// cache-fed lane skipped it: it reached neither lane's client.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_part_completed_late_behind_the_fast_lane_reaches_the_viewer_once() {
    let lane = RAPTORQ;
    let edge = LaneEdge::start(loopback(118)).await;
    let deadline_us = now_unix_us() + 300_000_000;
    let epoch = now_unix_us();
    let stop = Arc::new(AtomicBool::new(false));
    let late = 20_u64;
    let mut viewer = None;
    let start = Instant::now();
    let mut committed_late = false;
    for sequence in 0..48_u64 {
        tokio::time::sleep_until((start + lane.part * sequence as u32).into()).await;
        let (sources, repair) = symbols(lane, epoch, sequence, 0, deadline_us);
        if sequence == late {
            let half: Vec<Vec<u8>> = sources.iter().take(sources.len() / 2).cloned().collect();
            edge.send(true, &(half, Vec::new()), false).await;
        } else {
            edge.send(true, &(sources, repair), false).await;
        }
        if sequence == 4 {
            let (port, stop) = (edge.client_port, Arc::clone(&stop));
            viewer = Some(tokio::task::spawn_blocking(move || raw_fast_viewer(port, stop)));
        }
        if sequence == late + 4 && !committed_late {
            committed_late = true;
            let (envelope, _) = packaged_envelope(lane.packaging, STREAM, epoch, late, len_of(lane, 0));
            edge.cache.commit_stream_payload(STREAM, envelope).await.unwrap();
        }
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::Relaxed);
    let taken = viewer.expect("a viewer").await.unwrap();
    let short = edge.stats.fast_short_parts.load(Ordering::Relaxed);
    edge.stop().await;
    let first = *taken.iter().min().expect("parts");
    let mut sorted = taken.clone();
    sorted.sort_unstable();
    let twice: Vec<u64> = sorted.windows(2).filter(|pair| pair[0] == pair[1]).map(|pair| pair[0]).collect();
    sorted.dedup();
    let missing: Vec<u64> = (first..48).filter(|part| sorted.binary_search(part).is_err()).collect();
    assert!(first < late, "the viewer joined before part {late}: first {first}");
    assert!(
        missing.is_empty() && twice.is_empty(),
        "from {first}: missing {missing:?}, twice {twice:?} (short parts sent cache-fed: {short})"
    );
}
