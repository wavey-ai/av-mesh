//! rm/smooth, in process: the shape of a 4K stream at every node of a
//! chain, and what a smooth source changes.
//!
//! contributor (the test's source) -> first-hop forwarder F1 (1 or 4
//! children) -> regional forwarder R -> edge E -> viewer V, each node an
//! av-mesh fast-plane node (class threads, tee, keep-and-resend at 200
//! ms) on its own runtime. Between every pair a recording proxy receives
//! what the parent sends with each datagram's kernel receive time
//! (SO_TIMESTAMPNS): on loopback the instant the parent's `sendmmsg`
//! handed it over, so each record is that node's departure shape. F1's
//! proxy is its NIC: every child's video and audio through one FIFO, at
//! line rate (forwarded as received) or at a rate (`Nic::rate`), with a
//! drop of what waited longer than the keep (200 ms), the backlog
//! recorded; this is how a host that slows the queue is modelled here.
//!
//! The source is the contributor's sending, both ways: `Burst` as the
//! pushed head (a part's datagrams as GSO messages at 2 Gbit/s), `Smooth`
//! as av-contrib's smooth sender (each part over 0.8 of its 41.7 ms, a
//! part larger than the stream's mean over up to all of it, in 250 µs
//! slices). Frames are the referee's clip 2160p240 (24 fps) scaled to the
//! rate asked, 32 repair symbols and a two-hundredth more. A 1 ms audio
//! stream rides beside it from the source through every node.
//!
//! Measurements are ignored tests: `cargo test --release smooth::bench --
//! --ignored --nocapture --test-threads 1` (SM_SECONDS 60, SM_MBPS 247,
//! SM_CHILDREN 4, SM_OUT a directory for the raw series).

use super::part_repair_chain::frame_sizes;
use super::video_throughput::frame_envelope;
use super::*;
use fast_plane::send_pacing::SendPacing;
use fast_plane::sys;
use fast_plane::view::RlsView;
use socket2::SockRef;
use std::os::fd::{AsRawFd, RawFd};

const OFFSET: u16 = 1_000;
const SYMBOL: u16 = 1_264;
const FPS: u64 = 24;
const STREAM: u64 = 1;
const AUDIO_STREAM: u64 = 4_001;
/// The keep of send240 A, and of the NIC model's queue.
const KEEP_MS: u64 = 200;

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

// ------------------------------------------------------------------ source

/// How the source sends a part.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub(super) enum Source {
    /// The pushed contributor: GSO messages of 16 datagrams at 2 Gbit/s.
    Burst,
    /// av-contrib's smooth sender.
    Smooth,
}

pub(super) struct Frame {
    pub(super) number: u64,
    pub(super) datagrams: Vec<Vec<u8>>,
    pub(super) sources: usize,
}

/// Frame `number` of the clip at `mbps` (`step`: from `step.0` s on, at
/// `step.1` Mbit/s).
fn frame_bytes(number: u64, mbps: u64, step: Option<(u64, u64)>) -> usize {
    let mbps = match step {
        Some((at_s, to)) if number >= at_s * FPS => to,
        _ => mbps,
    };
    let clip = frame_sizes(1, (usize::MAX, usize::MAX))[0];
    let clip = super::part_repair_chain::clip_frame(number as usize).unwrap_or(clip);
    (clip as f64 * mbps as f64 / 250.7) as usize
}

fn make_frame(number: u64, bytes: usize) -> Frame {
    let deadline = now_unix_us() + 3_600_000_000;
    let envelope = frame_envelope(STREAM, number, bytes, FPS);
    let sources = envelope.len().div_ceil(usize::from(SYMBOL)) as u32;
    let repair = 32 + sources / 200;
    let (mut datagrams, repair) = fast_test_symbols(
        &envelope,
        relay_session::MediaPriority::VideoDelta,
        SYMBOL,
        u16::try_from(sources.max(400)).unwrap(),
        repair,
        deadline,
    );
    let sources = datagrams.len();
    datagrams.extend(repair);
    Frame {
        number,
        datagrams,
        sources,
    }
}

/// Frames made ahead on `threads` threads, in order, a few ahead.
fn frames_ahead(
    count: u64,
    mbps: u64,
    step: Option<(u64, u64)>,
) -> std::sync::mpsc::Receiver<Frame> {
    let (tx, rx) = std::sync::mpsc::sync_channel::<Frame>(12);
    std::thread::Builder::new()
        .name("sm-frames".into())
        .spawn(move || {
            let workers = 4_u64;
            let (done_tx, done_rx) = std::sync::mpsc::channel::<Frame>();
            let next = Arc::new(AtomicU64::new(0));
            let handed = Arc::new(AtomicU64::new(0));
            let mut handles = Vec::new();
            for _ in 0..workers {
                let done_tx = done_tx.clone();
                let next = Arc::clone(&next);
                let handed = Arc::clone(&handed);
                handles.push(std::thread::spawn(move || loop {
                    let number = next.fetch_add(1, Ordering::Relaxed);
                    if number >= count {
                        return;
                    }
                    // At most a couple of dozen frames ahead of the sender.
                    while number > handed.load(Ordering::Relaxed) + 24 {
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    if done_tx.send(make_frame(number, frame_bytes(number, mbps, step))).is_err() {
                        return;
                    }
                }));
            }
            drop(done_tx);
            let mut pending: HashMap<u64, Frame> = HashMap::new();
            let mut want = 0;
            for frame in done_rx {
                pending.insert(frame.number, frame);
                while let Some(frame) = pending.remove(&want) {
                    if tx.send(frame).is_err() {
                        return;
                    }
                    want += 1;
                    handed.store(want, Ordering::Relaxed);
                }
            }
        })
        .unwrap();
    rx
}

/// How well the source kept its schedule (the smooth sender's own
/// counters, as av-contrib's).
#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub(super) struct SourceStats {
    pub(super) ticks: u64,
    /// Wakes more than two ticks late, and the latest (µs).
    pub(super) late_ticks: u64,
    pub(super) late_max_us: u64,
    /// Time the parts' schedules slid for late wakes (µs), parts that fell
    /// behind (slid more than MAX_SLIDE: what was due left at once), and
    /// the most parts in flight at once.
    pub(super) slid_us: u64,
    pub(super) fell_behind: u64,
    pub(super) active_max: u64,
}

impl SourceStats {
    /// The sender kept its schedule: no part fell behind and at most 1 %
    /// of its wakes came two ticks late.
    pub(super) fn kept_schedule(&self) -> bool {
        self.fell_behind == 0 && self.late_ticks * 100 <= self.ticks.max(1)
    }
}

/// A part's schedule slides at most this much for late wakes; past it the
/// part has fallen behind and what is due leaves at once (av-contrib's
/// MAX_SLIDE).
const MAX_SLIDE: Duration = Duration::from_millis(5);
/// Parts in flight past which the oldest falls behind (av-contrib's
/// MAX_ACTIVE, per lane).
const MAX_ACTIVE: usize = 3;

struct Active {
    frame: Frame,
    next: usize,
    began: Instant,
    window: Duration,
    slid: Duration,
    behind: bool,
}

/// Send each frame at its 1/24 s slot from `start` as `source` sends.
/// Returns each frame's slot (unix ns) and source count, and how the
/// sender kept its schedule.
fn send_frames(
    fd: RawFd,
    target: SocketAddr,
    frames: std::sync::mpsc::Receiver<Frame>,
    count: u64,
    source: Source,
    start: Instant,
    start_unix_ns: u64,
) -> (Vec<(u64, usize)>, SourceStats) {
    // SAFETY: PR_SET_TIMERSLACK takes nanoseconds.
    unsafe { libc::prctl(libc::PR_SET_TIMERSLACK, 1_000_u64) };
    let interval = Duration::from_nanos(1_000_000_000 / FPS);
    // SM_TICK_US: the smooth sender's tick (1,000 µs, av-contrib's).
    let tick = Duration::from_micros(env_u64("SM_TICK_US", 1_000));
    let mut stats = SourceStats::default();
    let mut slots = Vec::with_capacity(count as usize);
    let mut active: VecDeque<Active> = VecDeque::new();
    let mut mean = 0.0_f64;
    let mut received = 0;
    let mut next_tick = start;
    let mut planned_wake: Option<Instant> = None;
    let send = |datagrams: &[Vec<u8>]| {
        let mut at = 0;
        while at < datagrams.len() {
            match sys::send_batch(fd, datagrams.len() - at, |index| (&datagrams[at + index][..], target)) {
                Ok(0) | Err(_) => std::thread::sleep(Duration::from_micros(50)),
                Ok(sent) => at += sent,
            }
        }
    };
    loop {
        let now = Instant::now();
        if let Some(planned) = planned_wake.take() {
            stats.ticks += 1;
            let late = now.saturating_duration_since(planned);
            stats.late_max_us = stats.late_max_us.max(late.as_micros() as u64);
            if late > 2 * tick {
                stats.late_ticks += 1;
            }
            if late > tick {
                // Slide each running part by the stop, up to MAX_SLIDE;
                // past it the part fell behind: what is due leaves.
                let slide = late - tick;
                for job in active.iter_mut().filter(|job| !job.behind && job.began <= planned) {
                    if job.slid + slide <= MAX_SLIDE {
                        job.began += slide;
                        job.slid += slide;
                        stats.slid_us += slide.as_micros() as u64;
                    } else {
                        job.behind = true;
                        stats.fell_behind += 1;
                    }
                }
            }
        }
        // Frames due by now.
        while received < count && start + interval * received as u32 <= now {
            let frame = frames.recv().unwrap();
            slots.push((start_unix_ns + interval.as_nanos() as u64 * received, frame.sources));
            received += 1;
            let bytes: usize = frame.datagrams.iter().map(Vec::len).sum();
            match source {
                Source::Burst => {
                    // GSO messages of 16 at 2 Gbit/s.
                    let began = Instant::now();
                    let mut sent_bytes = 0_u64;
                    for chunk in frame.datagrams.chunks(16) {
                        send(chunk);
                        sent_bytes += chunk.iter().map(|datagram| datagram.len() as u64).sum::<u64>();
                        let due = began + Duration::from_nanos(sent_bytes * 8 / 2);
                        let now = Instant::now();
                        if due > now {
                            std::thread::sleep(due - now);
                        }
                    }
                }
                Source::Smooth => {
                    let before = if mean == 0.0 { bytes as f64 } else { mean };
                    mean += (bytes as f64 - before) / 16.0;
                    if mean == 0.0 {
                        mean = bytes as f64;
                    }
                    let stretch = (bytes as f64 / before).max(1.0);
                    // av-contrib's window_for: stretched, but never past the
                    // part's duration less MAX_SLIDE and a tick.
                    let ceiling = interval.saturating_sub(MAX_SLIDE + tick).max(interval.mul_f64(0.8));
                    let window = interval.mul_f64(0.8 * stretch).min(ceiling);
                    let now = Instant::now();
                    let begin = active
                        .back()
                        .map(|job| job.began + job.window)
                        .filter(|end| *end > now && *end - now <= Duration::from_millis(5))
                        .unwrap_or(now);
                    active.push_back(Active {
                        frame,
                        next: 0,
                        began: begin,
                        window,
                        slid: Duration::ZERO,
                        behind: false,
                    });
                    // A bounded backlog: the oldest past MAX_ACTIVE falls
                    // behind (sends what is due at once).
                    let running = active.iter().filter(|job| !job.behind).count();
                    if running > MAX_ACTIVE {
                        if let Some(job) = active.iter_mut().find(|job| !job.behind) {
                            job.behind = true;
                            stats.fell_behind += 1;
                        }
                    }
                    stats.active_max = stats.active_max.max(active.len() as u64);
                }
            }
        }
        if source == Source::Smooth {
            let now = Instant::now();
            for job in &mut active {
                if now < job.began {
                    continue;
                }
                let planned = job.frame.datagrams.len();
                let ahead = (now - job.began + tick).as_nanos();
                let due = ((planned as u128 * ahead).div_ceil(job.window.as_nanos()) as usize).min(planned);
                let slice = ((planned as u128 * tick.as_nanos()).div_ceil(job.window.as_nanos()) as usize).max(1);
                let end = if job.behind { due } else { due.min(job.next + 2 * slice) };
                if end > job.next {
                    send(&job.frame.datagrams[job.next..end]);
                    job.next = end;
                }
            }
            while active.front().is_some_and(|job| job.next >= job.frame.datagrams.len()) {
                active.pop_front();
            }
        }
        if received >= count && active.is_empty() {
            return (slots, stats);
        }
        next_tick += tick;
        let now = Instant::now();
        if next_tick < now {
            next_tick = now;
        }
        let wake = if source == Source::Burst || active.is_empty() {
            (start + interval * received as u32).min(next_tick.max(now))
        } else {
            planned_wake = Some(next_tick);
            next_tick
        };
        std::thread::sleep(wake.saturating_duration_since(Instant::now()));
    }
}

/// The 1 ms audio stream: a part every millisecond until `stop`. Returns
/// each part's send time (unix ns).
fn send_audio(fd: RawFd, target: SocketAddr, start: Instant, stop: Arc<AtomicBool>) -> HashMap<u64, u64> {
    let deadline = now_unix_us() + 3_600_000_000;
    let mut sent = HashMap::new();
    let mut sequence = 0_u64;
    while !stop.load(Ordering::Relaxed) {
        let due = start + Duration::from_millis(sequence);
        std::thread::sleep(due.saturating_duration_since(Instant::now()));
        let datagrams = fast_audio_symbols(AUDIO_STREAM, sequence, deadline);
        sent.insert(sequence, now_unix_us() * 1_000);
        for datagram in &datagrams {
            let _ = sys::send_batch(fd, 1, |_| (&datagram[..], target));
        }
        sequence += 1;
    }
    sent
}

// ------------------------------------------------------------------ recording proxy

/// A datagram as a proxy got it: its kernel receive time, length, input,
/// class, object.
#[derive(Debug, Clone, Copy)]
pub(super) struct Got {
    pub(super) at_ns: u64,
    pub(super) len: u32,
    pub(super) input: u16,
    pub(super) video: bool,
    pub(super) object: u64,
}

/// What a proxy's queue did.
#[derive(Debug, Default, Clone, serde::Serialize)]
pub(super) struct QueueStats {
    pub(super) backlog_max_bytes: u64,
    pub(super) expired: u64,
    pub(super) expired_bytes: u64,
    /// Audio datagrams' wait in the queue (ms): p50, p99, max.
    pub(super) audio_wait_ms: [f64; 3],
    /// Video datagrams' wait (ms): p50, p99, max.
    pub(super) video_wait_ms: [f64; 3],
    /// Datagrams the proxy's own sockets dropped (their buffers full: the
    /// harness starved), and those it could not forward.
    pub(super) harness_dropped: u64,
    pub(super) forward_dropped: u64,
}

/// The rate of a proxy's queue (bits a second) at `elapsed` into the run;
/// `None`: forwarded as received.
pub(super) type Rate = Box<dyn Fn(Duration) -> u64 + Send>;

/// One input of a proxy: the parent sends to `audio_in` (its child
/// target) and `audio_in + OFFSET`; the proxy forwards from `down` (the
/// child's parent) to `dest` (the child's class pair, or a sink's).
struct Input {
    audio_in: std::net::UdpSocket,
    video_in: std::net::UdpSocket,
    down: std::net::UdpSocket,
    dest_audio: Option<SocketAddr>,
    dest_video: Option<SocketAddr>,
}

pub(super) struct Proxy {
    inputs: Vec<Input>,
}

fn class_pair_std() -> (std::net::UdpSocket, std::net::UdpSocket) {
    for _ in 0..64 {
        let audio = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let Some(video_port) = audio.local_addr().unwrap().port().checked_add(OFFSET) else {
            continue;
        };
        if let Ok(video) = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, video_port)) {
            for socket in [&audio, &video] {
                let _ = SockRef::from(socket).set_recv_buffer_size(256 << 20);
                socket.set_nonblocking(true).unwrap();
            }
            return (audio, video);
        }
    }
    panic!("no free port pair");
}

impl Proxy {
    /// A proxy of `inputs` inputs (no destination yet).
    pub(super) fn bind(inputs: usize) -> Self {
        Self {
            inputs: (0..inputs)
                .map(|_| {
                    let (audio_in, video_in) = class_pair_std();
                    let down = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
                    let _ = SockRef::from(&down).set_send_buffer_size(64 << 20);
                    down.set_nonblocking(true).unwrap();
                    Input {
                        audio_in,
                        video_in,
                        down,
                        dest_audio: None,
                        dest_video: None,
                    }
                })
                .collect(),
        }
    }

    /// Where the parent sends input `index` (its child target).
    pub(super) fn target(&self, index: usize) -> SocketAddr {
        self.inputs[index].audio_in.local_addr().unwrap()
    }

    /// The parent the child of input `index` sees.
    pub(super) fn parent(&self, index: usize) -> SocketAddr {
        self.inputs[index].down.local_addr().unwrap()
    }

    /// Forward input `index` to `audio` and `video` (`None`: recorded only).
    pub(super) fn to(&mut self, index: usize, audio: Option<SocketAddr>, video: Option<SocketAddr>) {
        self.inputs[index].dest_audio = audio;
        self.inputs[index].dest_video = video;
    }

    /// Run until `stop`: record, queue at `rate` (or not), forward.
    pub(super) fn start(self, rate: Option<Rate>, stop: Arc<AtomicBool>) -> std::thread::JoinHandle<(Vec<Got>, QueueStats)> {
        std::thread::Builder::new()
            .name("sm-proxy".into())
            .spawn(move || run_proxy(self.inputs, rate, &stop))
            .unwrap()
    }
}

/// Stream object of an RLS1 datagram, read in place (no CRC: the parent
/// checked it).
fn object_of(datagram: &[u8]) -> u64 {
    RlsView::parse_admitted(datagram, relay_session::RelayLimits::default())
        .map_or(u64::MAX, |view| view.object)
}

fn enable_timestamps(fd: RawFd) {
    let on: libc::c_int = 1;
    // SAFETY: a valid fd and int options.
    unsafe {
        for option in [libc::SO_TIMESTAMPNS, libc::SO_RXQ_OVFL] {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                option,
                (&on as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
}

/// Up to 64 datagrams of `fd` with their kernel receive times, appended to
/// `out` as (time, bytes); `dropped` takes the socket's count of datagrams
/// its full buffer dropped (SO_RXQ_OVFL).
fn recv_timed(fd: RawFd, out: &mut Vec<(u64, Vec<u8>)>, dropped: &mut u32) -> usize {
    const BATCH: usize = 64;
    const SLOT: usize = 2_048;
    let mut buffers = vec![[0_u8; SLOT]; BATCH];
    let mut controls = [[0_u64; 8]; BATCH];
    // SAFETY: zeroed iovec/mmsghdr are valid; every pointer is to memory
    // that outlives the call.
    unsafe {
        let mut iovecs: [libc::iovec; BATCH] = std::mem::zeroed();
        let mut headers: [libc::mmsghdr; BATCH] = std::mem::zeroed();
        for index in 0..BATCH {
            iovecs[index] = libc::iovec {
                iov_base: buffers[index].as_mut_ptr().cast(),
                iov_len: SLOT,
            };
            headers[index].msg_hdr.msg_iov = &mut iovecs[index];
            headers[index].msg_hdr.msg_iovlen = 1;
            headers[index].msg_hdr.msg_control = controls[index].as_mut_ptr().cast();
            headers[index].msg_hdr.msg_controllen = 64;
        }
        let rc = libc::recvmmsg(fd, headers.as_mut_ptr(), BATCH as u32, libc::MSG_DONTWAIT, std::ptr::null_mut());
        if rc <= 0 {
            return 0;
        }
        for index in 0..rc as usize {
            let header = &mut headers[index].msg_hdr;
            let mut at_ns = 0;
            let mut cmsg = libc::CMSG_FIRSTHDR(header);
            while !cmsg.is_null() {
                if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_TIMESTAMPNS {
                    let ts: libc::timespec = std::ptr::read_unaligned(libc::CMSG_DATA(cmsg).cast());
                    at_ns = ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64;
                }
                if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SO_RXQ_OVFL {
                    let count: u32 = std::ptr::read_unaligned(libc::CMSG_DATA(cmsg).cast());
                    *dropped = (*dropped).max(count);
                }
                cmsg = libc::CMSG_NXTHDR(header, cmsg);
            }
            out.push((at_ns, buffers[index][..headers[index].msg_len as usize].to_vec()));
        }
        rc as usize
    }
}

fn three(values: &mut [f64]) -> [f64; 3] {
    [quantile(values, 0.5), quantile(values, 0.99), quantile(values, 1.0)]
}

pub(super) fn quantile(values: &mut [f64], q: f64) -> f64 {
    values.sort_by(f64::total_cmp);
    values
        .get(((values.len().max(1) - 1) as f64 * q) as usize)
        .copied()
        .unwrap_or(f64::NAN)
}

fn run_proxy(inputs: Vec<Input>, rate: Option<Rate>, stop: &AtomicBool) -> (Vec<Got>, QueueStats) {
    let mut fds = Vec::new();
    for input in &inputs {
        for socket in [&input.audio_in, &input.video_in] {
            enable_timestamps(socket.as_raw_fd());
            fds.push(socket.as_raw_fd());
        }
    }
    let begun = Instant::now();
    let mut got = Vec::with_capacity(1 << 22);
    let mut queue: VecDeque<(Instant, u16, bool, Vec<u8>)> = VecDeque::new();
    let mut backlog = 0_u64;
    let mut stats = QueueStats::default();
    let mut audio_wait = Vec::new();
    let mut video_wait = Vec::new();
    let mut tokens = 0.0_f64;
    let mut last = Instant::now();
    let mut batch = Vec::with_capacity(64);
    // The NIC's ring: what may leave back to back.
    const BURST: f64 = 64.0 * 1_024.0;
    let mut dropped = vec![0_u32; fds.len()];
    let forward_dropped = std::cell::Cell::new(0_u64);
    // Forward datagrams of one input and class (one destination) in
    // sendmmsg calls; a full socket is waited for a little, then counted.
    let forward = |input: &Input, video: bool, datagrams: &[&[u8]]| {
        let dest = if video { input.dest_video } else { input.dest_audio };
        let Some(dest) = dest else {
            return;
        };
        let mut at = 0;
        let mut tries = 0;
        while at < datagrams.len() {
            match sys::send_batch(input.down.as_raw_fd(), datagrams.len() - at, |index| (datagrams[at + index], dest)) {
                Ok(sent) if sent > 0 => at += sent,
                _ if tries < 50 => {
                    tries += 1;
                    std::thread::sleep(Duration::from_micros(20));
                }
                _ => {
                    forward_dropped.set(forward_dropped.get() + (datagrams.len() - at) as u64);
                    return;
                }
            }
        }
    };
    let send = |input: &Input, video: bool, datagram: &[u8]| forward(input, video, &[datagram]);
    loop {
        let mut any = 0;
        // One batch from each socket in turn: audio never waits behind a
        // video socket that is never empty.
        for (slot, fd) in fds.iter().enumerate() {
            let input = slot / 2;
            let video = slot % 2 == 1;
            batch.clear();
            let count = recv_timed(*fd, &mut batch, &mut dropped[slot]);
            any += count;
            let now = Instant::now();
            for (at_ns, datagram) in &batch {
                got.push(Got {
                    at_ns: *at_ns,
                    len: datagram.len() as u32,
                    input: input as u16,
                    video,
                    object: object_of(datagram),
                });
            }
            if rate.is_some() {
                for (_, datagram) in batch.drain(..) {
                    backlog += datagram.len() as u64;
                    queue.push_back((now, input as u16, video, datagram));
                }
            } else {
                let datagrams: Vec<&[u8]> = batch.iter().map(|(_, datagram)| &datagram[..]).collect();
                forward(&inputs[input], video, &datagrams);
            }
        }
        if let Some(rate) = &rate {
            stats.backlog_max_bytes = stats.backlog_max_bytes.max(backlog);
            let now = Instant::now();
            let bps = rate(now.duration_since(begun));
            tokens = (tokens + now.duration_since(last).as_secs_f64() * bps as f64 / 8.0).min(BURST);
            last = now;
            while let Some((queued, input, video, datagram)) = queue.front() {
                let waited = now.duration_since(*queued);
                if waited > Duration::from_millis(KEEP_MS) {
                    stats.expired += 1;
                    stats.expired_bytes += datagram.len() as u64;
                    backlog -= datagram.len() as u64;
                    queue.pop_front();
                    continue;
                }
                if tokens < datagram.len() as f64 {
                    break;
                }
                tokens -= datagram.len() as f64;
                backlog -= datagram.len() as u64;
                let wait_ms = waited.as_secs_f64() * 1e3;
                if *video {
                    if video_wait.len() < 4_000_000 {
                        video_wait.push(wait_ms);
                    }
                } else {
                    audio_wait.push(wait_ms);
                }
                send(&inputs[usize::from(*input)], *video, datagram);
                queue.pop_front();
            }
        }
        if stop.load(Ordering::Relaxed) && any == 0 && queue.is_empty() {
            break;
        }
        if any == 0 {
            if queue.is_empty() {
                let _ = sys::wait_readable(&fds, 5);
            } else {
                std::thread::sleep(Duration::from_micros(20));
            }
        }
    }
    stats.audio_wait_ms = three(&mut audio_wait);
    stats.video_wait_ms = three(&mut video_wait);
    stats.harness_dropped = dropped.iter().map(|count| u64::from(*count)).sum();
    stats.forward_dropped = forward_dropped.get();
    (got, stats)
}

// ------------------------------------------------------------------ nodes

pub(super) struct Node {
    pub(super) cache: Arc<LiveTsCache>,
    shutdown_tx: watch::Sender<()>,
    task: tokio::task::JoinHandle<Result<()>>,
    readers: Vec<tokio::task::JoinHandle<()>>,
    pub(super) video_in: SocketAddr,
    pub(super) audio_in: SocketAddr,
}

impl Node {
    pub(super) fn stats(&self) -> fast_plane::relay::FastPlaneSnapshot {
        self.cache.relay_ingress_snapshot().fast_plane
    }

    pub(super) async fn stop(self) {
        let _ = self.shutdown_tx.send(());
        let _ = self.task.await;
        for reader in self.readers {
            reader.abort();
        }
    }
}

/// A fast-plane node whose one parent is `parent`, feeding `children`
/// (each a class pair's audio target), with send240's keep (200 ms) and
/// `pacing`.
pub(super) async fn node(
    name: &str,
    parent: SocketAddr,
    children: &[SocketAddr],
    pacing: Option<Arc<SendPacing>>,
    cpus: [Option<usize>; 2],
) -> Node {
    let generation = TopologyGeneration::new(FAST_GENERATION).unwrap();
    let subscription_id = SubscriptionId::new(FAST_SUBSCRIPTION).unwrap();
    let mut dispatch = empty_relay_udp_dispatch();
    dispatch
        .bind_controlled_peer(
            parent,
            ControlledRelayParentSession::new(
                1,
                CarrierIdentity {
                    local: NodeId::new(name).unwrap(),
                    peer: NodeId::new("parent").unwrap(),
                    kind: CarrierKind::PrivateUdp,
                    trust_mode: TrustMode::ControlledPrivateNetwork,
                },
                generation,
                subscription_id,
                ParentPath::PromotedSecondary,
            )
            .unwrap(),
        )
        .unwrap();
    let endpoints: Vec<RelayForwardEndpoint> = children
        .iter()
        .map(|target| RelayForwardEndpoint {
            bind: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            target: *target,
            role: RelayForwardRole::All,
        })
        .collect();
    let forwarder = RelayDownstreamForwarder::bind_split(&endpoints, Some(OFFSET))
        .await
        .unwrap();
    if let Some(forwarder) = &forwarder {
        forwarder.configure_buffers(16 << 20);
    }
    let sockets = fast_plane::relay::bind_class_sockets(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        None,
        OFFSET,
        64 << 20,
    )
    .unwrap();
    let address = |class| {
        sockets
            .iter()
            .find(|socket| socket.class == class)
            .map(|socket| socket.socket.local_addr().unwrap())
            .unwrap()
    };
    let video_in = address(fast_plane::TrafficClass::Video);
    let audio_in = address(fast_plane::TrafficClass::Audio);
    for socket in &sockets {
        let _ = SockRef::from(&socket.socket).set_recv_buffer_size(64 << 20);
    }
    let cache = LiveTsCache::new(STREAM, Duration::from_micros(1_000_000 / FPS), 2, 48, 8_192).await;
    let (shutdown_tx, shutdown_rx) = watch::channel(());
    let task = tokio::spawn(fast_plane::relay::run_relay_class_ingest(
        sockets,
        Arc::clone(&cache),
        shutdown_rx,
        RelayIngestRuntime {
            dispatch,
            secondary_socket: None,
            class_twins: Vec::new(),
            forwarder: forwarder.clone(),
            audio_epochs: None,
            failover_controller: None,
            failover_heartbeat: Duration::from_millis(100),
            link_telemetry: None,
        },
        fast_plane::relay::RelayClassConfig {
            port_offset: OFFSET,
            cpus,
            realtime: false,
            video_gso: true,
            video_socket_buffer_ms: 0,
            send_pacing: pacing,
            send_defer: fast_plane::send_defer::DeferConfig::new(KEEP_MS, 32 << 20),
            ..Default::default()
        },
    ));
    let readers = forwarder
        .as_ref()
        .map(|forwarder| forwarder.spawn_demand_readers())
        .unwrap_or_default();
    tokio::time::timeout(Duration::from_secs(3), async {
        while cache.relay_ingress_snapshot().fast_plane.threads < 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the fast-plane threads start");
    Node {
        cache,
        shutdown_tx,
        task,
        readers,
        video_in,
        audio_in,
    }
}

// ------------------------------------------------------------------ the chain

#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub(super) struct Shape {
    pub(super) peak: u64,
    pub(super) p999: u64,
    pub(super) p99: u64,
    pub(super) mean: f64,
}

impl Shape {
    pub(super) fn ratio(&self) -> f64 {
        self.peak as f64 / self.mean.max(1.0)
    }
}

fn bins(got: &[Got], keep: impl Fn(&Got) -> bool, from: u64, to: u64, bin: u64) -> Vec<u64> {
    let mut out = vec![0_u64; ((to - from) / bin) as usize];
    for item in got {
        if item.at_ns < from || item.at_ns >= to || !keep(item) {
            continue;
        }
        if let Some(slot) = out.get_mut(((item.at_ns - from) / bin) as usize) {
            *slot += u64::from(item.len);
        }
    }
    out
}

fn shape(bins: &[u64]) -> Shape {
    let mut sorted = bins.to_vec();
    sorted.sort_unstable();
    if sorted.is_empty() {
        return Shape::default();
    }
    let at = |q: f64| sorted[((sorted.len() - 1) as f64 * q) as usize];
    Shape {
        peak: *sorted.last().unwrap(),
        p999: at(0.999),
        p99: at(0.99),
        mean: sorted.iter().sum::<u64>() as f64 / sorted.len() as f64,
    }
}

/// One point's shape, per 1 ms and per 10 ms.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub(super) struct Point {
    pub(super) name: String,
    pub(super) ms1: Shape,
    pub(super) ms10: Shape,
    pub(super) mbps: f64,
    /// When each part was complete here after its slot (ms): p50, p99, max.
    pub(super) complete_ms: [f64; 3],
    pub(super) parts_whole: usize,
    #[serde(skip)]
    pub(super) per_ms: Vec<u64>,
}

#[derive(Debug, Clone, Copy, serde::Serialize)]
pub(super) struct Case {
    pub(super) source: Source,
    pub(super) mbps: u64,
    pub(super) children: usize,
    pub(super) seconds: u64,
    /// F1's NIC: a rate in Mbit/s (0: line rate), and a dip to this
    /// percent of it for `dip.1` s from `dip.0` s (100: none).
    pub(super) nic_mbit: u64,
    pub(super) dip: (u64, u64, u64),
    /// One child's own link (child 1): a rate in Mbit/s (0: none), with the
    /// same dip.
    pub(super) child_link_mbit: u64,
    pub(super) pacing: f64,
    pub(super) step: Option<(u64, u64)>,
}

#[derive(Debug, serde::Serialize)]
pub(super) struct ChainRun {
    pub(super) case: Case,
    pub(super) points: Vec<Point>,
    /// Audio from the source (ms): at F1's children (p50, p99, max), at V.
    pub(super) audio_f1_ms: [f64; 3],
    pub(super) audio_viewer_ms: [f64; 3],
    pub(super) audio_missing: u64,
    pub(super) nic: QueueStats,
    pub(super) child_link: Option<QueueStats>,
    pub(super) parts: usize,
    pub(super) f1_would_block: u64,
    pub(super) f1_expired: u64,
    pub(super) f1_kernel_dropped: u64,
    pub(super) pacing: Option<fast_plane::send_pacing::SendPacingSnapshot>,
    /// The pacing's snapshot each 250 ms: (s, must-send bps, allowed bps).
    pub(super) pacing_series: Vec<(f64, u64, u64)>,
    pub(super) f1_video_cpu: f64,
    /// The source's schedule keeping (rm/smooth, starved hosts).
    pub(super) source_stats: SourceStats,
    /// CPU of each group of threads (% of one CPU): run, run-queue wait.
    pub(super) cpu: Vec<(String, f64, f64)>,
    /// Audio from the source to each point (ms): p50, p99, max.
    pub(super) audio_points: Vec<(String, [f64; 3])>,
    /// Kernel drops at each node's sockets, kept datagrams expired at each
    /// node, and what the recording proxies (the harness) dropped.
    pub(super) node_dropped: [u64; 3],
    pub(super) node_expired: [u64; 3],
    pub(super) harness_dropped: u64,
}

/// Run and run-queue wait (ns) of this process's threads by name
/// (schedstat), per thread id.
fn thread_times() -> HashMap<u64, (String, u64, u64)> {
    let mut out = HashMap::new();
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return out;
    };
    for task in tasks.flatten() {
        let path = task.path();
        let Some(tid) = path.file_name().and_then(|name| name.to_str()?.parse::<u64>().ok()) else {
            continue;
        };
        let mut comm = std::fs::read_to_string(path.join("comm")).unwrap_or_default().trim().to_owned();
        // A class thread pinned to one CPU (SM_F1_CPUS: the first
        // forwarder's) is told apart by its CPU.
        if comm.starts_with("needletail-fast") {
            let allowed = std::fs::read_to_string(path.join("status"))
                .unwrap_or_default()
                .lines()
                .find_map(|line| line.strip_prefix("Cpus_allowed_list:").map(|value| value.trim().to_owned()))
                .unwrap_or_default();
            if !allowed.is_empty() && allowed.parse::<usize>().is_ok() {
                comm = format!("pinned-class-{allowed}");
            }
        }
        let stat = std::fs::read_to_string(path.join("schedstat")).unwrap_or_default();
        let mut fields = stat.split_whitespace().map(|field| field.parse::<u64>().unwrap_or(0));
        let (run, wait) = (fields.next().unwrap_or(0), fields.next().unwrap_or(0));
        out.insert(tid, (comm, run, wait));
    }
    out
}

/// CPU of each group of threads over a run, % of one CPU: (group, run,
/// run-queue wait).
fn cpu_groups(
    before: &HashMap<u64, (String, u64, u64)>,
    after: &HashMap<u64, (String, u64, u64)>,
    seconds: f64,
) -> Vec<(String, f64, f64)> {
    let groups = [
        ("source (sm-source)", "sm-source"),
        ("audio source", "sm-audio"),
        ("frame makers (test)", "sm-frames"),
        ("recording proxies (test)", "sm-proxy"),
        ("class threads (3 nodes)", "needletail-fast"),
        ("F1 class threads (pinned)", "pinned-class-"),
        ("F1 runtime", "sm-f1"),
        ("R and E runtimes", "sm-"),
    ];
    let mut totals: Vec<(String, f64, f64)> = groups.iter().map(|(name, _)| ((*name).to_owned(), 0.0, 0.0)).collect();
    totals.push(("other".into(), 0.0, 0.0));
    for (tid, (comm, run, wait)) in after {
        let (run0, wait0) = before.get(tid).map_or((0, 0), |entry| (entry.1, entry.2));
        let index = groups
            .iter()
            .position(|(_, prefix)| comm.starts_with(prefix))
            .unwrap_or(groups.len());
        totals[index].1 += run.saturating_sub(run0) as f64 / 1e9 / seconds * 100.0;
        totals[index].2 += (wait.saturating_sub(wait0)) as f64 / 1e9 / seconds * 100.0;
    }
    totals
}

fn dip_rate(base_bps: u64, dip: (u64, u64, u64)) -> Rate {
    Box::new(move |elapsed: Duration| {
        let at = elapsed.as_secs_f64();
        if at >= dip.0 as f64 && at < (dip.0 + dip.1) as f64 {
            base_bps * dip.2 / 100
        } else {
            base_bps
        }
    })
}

/// SM_F1_CPUS ("a,b"): the first forwarder alone on two CPUs, as a
/// 2-vCPU node (its runtime on both, its audio class thread on a, its video
/// class thread on b); run the test under `taskset` on other CPUs.
fn f1_cpus() -> Option<(usize, usize)> {
    let value = std::env::var("SM_F1_CPUS").ok()?;
    let (a, b) = value.split_once(',')?;
    Some((a.trim().parse().ok()?, b.trim().parse().ok()?))
}

fn pin_current_thread(cpus: &[usize]) {
    // SAFETY: a zeroed cpu_set_t filled by CPU_SET for this thread.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        for cpu in cpus {
            libc::CPU_SET(*cpu, &mut set);
        }
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
    }
}

/// Busy and total jiffies of each CPU (/proc/stat).
fn cpu_jiffies() -> HashMap<usize, (u64, u64)> {
    let mut out = HashMap::new();
    for line in std::fs::read_to_string("/proc/stat").unwrap_or_default().lines() {
        let Some(rest) = line.strip_prefix("cpu") else {
            continue;
        };
        let mut fields = rest.split_whitespace();
        let Some(cpu) = fields.next().and_then(|cpu| cpu.parse::<usize>().ok()) else {
            continue;
        };
        let values: Vec<u64> = fields.filter_map(|value| value.parse().ok()).collect();
        let total: u64 = values.iter().take(8).sum();
        let idle = values.get(3).copied().unwrap_or(0) + values.get(4).copied().unwrap_or(0);
        out.insert(cpu, (total - idle, total));
    }
    out
}

pub(super) fn run_chain(case: Case) -> ChainRun {
    let names = ["sm-f1", "sm-r", "sm-e"];
    let f1_cpus = f1_cpus();
    let runtimes: Vec<tokio::runtime::Runtime> = names
        .iter()
        .map(|name| {
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.worker_threads(2).thread_name(*name).enable_all();
            if let (Some((a, b)), "sm-f1") = (f1_cpus, *name) {
                builder.on_thread_start(move || pin_current_thread(&[a, b]));
            }
            builder.build().unwrap()
        })
        .collect();
    let f1_class_cpus = f1_cpus.map_or([None, None], |(a, b)| [Some(a), Some(b)]);
    let stop = Arc::new(AtomicBool::new(false));
    // Proxies: P0 (source -> F1), NIC (F1 -> its children), P2 (R -> E),
    // P3 (E -> V), and child 1's own link when asked.
    let mut p0 = Proxy::bind(1);
    let mut nic = Proxy::bind(case.children);
    let mut p2 = Proxy::bind(1);
    let mut p3 = Proxy::bind(1);
    let mut link = (case.child_link_mbit > 0 && case.children > 1).then(|| Proxy::bind(1));
    // Sinks: F1's other children, and the viewer: recorded by their proxy
    // with no destination.
    let pacing = SendPacing::new(case.pacing, 10);
    let source = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let _ = SockRef::from(&source).set_send_buffer_size(64 << 20);
    source.set_nonblocking(true).unwrap();
    // E first (its parent is P2's down), then R, then F1.
    let edge = runtimes[2].block_on(node("sm-e", p2.parent(0), &[p3.target(0)], None, [None, None]));
    let regional = runtimes[1].block_on(node("sm-r", nic.parent(0), &[p2.target(0)], None, [None, None]));
    let f1_children: Vec<SocketAddr> = (0..case.children)
        .map(|index| match (&link, index) {
            (Some(link), 1) => link.target(0),
            _ => nic.target(index),
        })
        .collect();
    let first = runtimes[0].block_on(node("sm-f1", p0.parent(0), &f1_children, pacing.clone(), f1_class_cpus));
    p0.to(0, Some(first.audio_in), Some(first.video_in));
    nic.to(0, Some(regional.audio_in), Some(regional.video_in));
    p2.to(0, Some(edge.audio_in), Some(edge.video_in));
    if let Some(link) = &mut link {
        // Child 1's link ends at the NIC's input 1 (recorded there).
        let target = nic.target(1);
        link.to(0, Some(target), Some(SocketAddr::new(target.ip(), target.port() + OFFSET)));
    }
    let nic_rate = (case.nic_mbit > 0).then(|| dip_rate(case.nic_mbit * 1_000_000, case.dip));
    let link_rate = (case.child_link_mbit > 0).then(|| dip_rate(case.child_link_mbit * 1_000_000, case.dip));
    let p0_target = {
        let audio = p0.target(0);
        (audio, SocketAddr::new(audio.ip(), audio.port() + OFFSET))
    };
    let p0 = p0.start(None, Arc::clone(&stop));
    let nic = nic.start(nic_rate, Arc::clone(&stop));
    let p2 = p2.start(None, Arc::clone(&stop));
    let p3 = p3.start(None, Arc::clone(&stop));
    let link = link.map(|link| link.start(link_rate, Arc::clone(&stop)));
    let count = case.seconds * FPS;
    let frames = frames_ahead(count, case.mbps, case.step);
    let start = Instant::now() + Duration::from_millis(300);
    let start_unix_ns = (now_unix_us() + 300_000) * 1_000;
    let audio_stop = Arc::new(AtomicBool::new(false));
    let cpu_before = super::video_throughput::threads_cpu_ns(&["needletail-fast"]);
    let times_before = thread_times();
    let jiffies_before = cpu_jiffies();
    // The threads' times every 200 ms, so threads that end before the run
    // does (the source, the frame makers) are counted.
    let sampled = Arc::new(StdMutex::new(HashMap::new()));
    let sampling = Arc::new(AtomicBool::new(true));
    let sampler = {
        let sampled = Arc::clone(&sampled);
        let sampling = Arc::clone(&sampling);
        std::thread::spawn(move || {
            while sampling.load(Ordering::Relaxed) {
                let now = thread_times();
                sampled.lock().unwrap().extend(now);
                std::thread::sleep(Duration::from_millis(200));
            }
        })
    };
    let wall = Instant::now();
    let ((slots, source_stats), audio_sent, pacing_series) = std::thread::scope(|scope| {
        let fd = source.as_raw_fd();
        let audio_fd = source.as_raw_fd();
        let audio_stop = &audio_stop;
        let video = std::thread::Builder::new()
            .name("sm-source".into())
            .spawn_scoped(scope, move || {
                send_frames(fd, p0_target.1, frames, count, case.source, start, start_unix_ns)
            })
            .unwrap();
        let audio = std::thread::Builder::new()
            .name("sm-audio".into())
            .spawn_scoped(scope, move || send_audio(audio_fd, p0_target.0, start, Arc::clone(audio_stop)))
            .unwrap();
        // The pacing's turns (main.rs runs them every 250 ms).
        let mut series = Vec::new();
        while !video.is_finished() {
            std::thread::sleep(fast_plane::send_pacing::TURN);
            if let Some(pacing) = &pacing {
                pacing.turn();
                let snapshot = pacing.snapshot();
                series.push((
                    (now_unix_us() * 1_000).saturating_sub(start_unix_ns) as f64 / 1e9,
                    snapshot.egress_bps,
                    snapshot.allowed_bps,
                ));
            }
        }
        let slots = video.join().unwrap();
        std::thread::sleep(Duration::from_millis(500));
        audio_stop.store(true, Ordering::Relaxed);
        (slots, audio.join().unwrap(), series)
    });
    let f1_video_cpu = (super::video_throughput::threads_cpu_ns(&["needletail-fast"]) - cpu_before) as f64
        / 1e9
        / (case.seconds as f64 + 0.8)
        * 100.0;
    sampling.store(false, Ordering::Relaxed);
    sampler.join().unwrap();
    sampled.lock().unwrap().extend(thread_times());
    let mut cpu = cpu_groups(&times_before, &sampled.lock().unwrap(), wall.elapsed().as_secs_f64());
    if let Some((a, b)) = f1_cpus {
        let after = cpu_jiffies();
        for core in [a, b] {
            let (busy0, total0) = jiffies_before.get(&core).copied().unwrap_or_default();
            let (busy1, total1) = after.get(&core).copied().unwrap_or_default();
            let busy = (busy1 - busy0) as f64 / (total1 - total0).max(1) as f64 * 100.0;
            cpu.push((format!("F1 core {core} busy"), busy, 0.0));
        }
    }
    std::thread::sleep(Duration::from_millis(300));
    stop.store(true, Ordering::Relaxed);
    let (p0_got, p0_stats) = p0.join().unwrap();
    let (nic_got, nic_stats) = nic.join().unwrap();
    let (p2_got, p2_stats) = p2.join().unwrap();
    let (p3_got, p3_stats) = p3.join().unwrap();
    let link_stats = link.map(|link| link.join().unwrap().1);
    let harness_dropped = [&p0_stats, &nic_stats, &p2_stats, &p3_stats]
        .iter()
        .map(|stats| stats.harness_dropped + stats.forward_dropped)
        .sum::<u64>()
        + link_stats.as_ref().map_or(0, |stats| stats.harness_dropped + stats.forward_dropped);
    let f1_stats = first.stats();
    let node_stats = [first.stats(), regional.stats(), edge.stats()];
    let pacing_snapshot = pacing.as_ref().map(|pacing| pacing.snapshot());
    for (node, runtime) in [first, regional, edge].into_iter().zip(&runtimes) {
        runtime.block_on(node.stop());
    }
    // Measured from the second second to the end of the last slot.
    let from = start_unix_ns + 1_000_000_000;
    let to = start_unix_ns + case.seconds * 1_000_000_000;
    let point = |name: String, got: &[Got], keep: &dyn Fn(&Got) -> bool, copies: usize| {
        let per_ms = bins(got, |item| item.video && keep(item), from, to, 1_000_000);
        let per_10ms = bins(got, |item| item.video && keep(item), from, to, 10_000_000);
        // Each copy's arrivals; a part is complete at a copy when its
        // K-th datagram (its sources' count) came, and whole when K came.
        let mut arrivals: HashMap<(u16, u64), Vec<u64>> = HashMap::new();
        for item in got.iter().filter(|item| item.video && keep(item)) {
            arrivals.entry((item.input, item.object)).or_default().push(item.at_ns);
        }
        let mut by_object: HashMap<u64, Vec<Vec<u64>>> = HashMap::new();
        for ((_, object), times) in arrivals {
            by_object.entry(object).or_default().push(times);
        }
        let mut complete = Vec::new();
        let mut whole = 0;
        for (number, (slot, sources)) in slots.iter().enumerate() {
            let Some(copies_seen) = by_object.get_mut(&(number as u64)) else {
                continue;
            };
            if copies_seen.len() != copies || copies_seen.iter().any(|times| times.len() < *sources) {
                continue;
            }
            whole += 1;
            let latest = copies_seen
                .iter_mut()
                .map(|times| *times.select_nth_unstable(*sources - 1).1)
                .max()
                .unwrap();
            complete.push(latest.saturating_sub(*slot) as f64 / 1e6);
        }
        let bytes: u64 = per_ms.iter().sum();
        Point {
            name,
            ms1: shape(&per_ms),
            ms10: shape(&per_10ms),
            mbps: bytes as f64 * 8.0 / ((to - from) as f64 / 1e9) / 1e6,
            complete_ms: three(&mut complete),
            parts_whole: whole,
            per_ms,
        }
    };
    let mut points = vec![point("source".into(), &p0_got, &|_| true, 1)];
    points.push(point(format!("f1x{}", case.children), &nic_got, &|_| true, case.children));
    points.push(point("f1-one-child".into(), &nic_got, &|item| item.input == 0, 1));
    points.push(point("regional".into(), &p2_got, &|_| true, 1));
    points.push(point("edge".into(), &p3_got, &|_| true, 1));
    // Audio: F1's children (the NIC's record) and the viewer's.
    let audio_delays = |got: &[Got]| {
        let mut delays = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for item in got.iter().filter(|item| !item.video) {
            if let Some(sent) = audio_sent.get(&item.object) {
                if item.at_ns >= from && item.at_ns < to {
                    delays.push(item.at_ns.saturating_sub(*sent) as f64 / 1e6);
                }
                seen.insert((item.input, item.object));
            }
        }
        (delays, seen)
    };
    let (mut f1_audio, _) = audio_delays(&nic_got);
    let (mut viewer_audio, viewer_seen) = audio_delays(&p3_got);
    let audio_points = [("into F1", &p0_got), ("F1 out", &nic_got), ("regional out", &p2_got), ("edge out", &p3_got)]
        .iter()
        .map(|(name, got)| ((*name).to_owned(), three(&mut audio_delays(got).0)))
        .collect();
    let audio_missing = audio_sent
        .keys()
        .filter(|sequence| !viewer_seen.contains(&(0, **sequence)))
        .count() as u64;
    let defer = f1_stats.child_send_defer.clone();
    ChainRun {
        case,
        points,
        audio_f1_ms: three(&mut f1_audio),
        audio_viewer_ms: three(&mut viewer_audio),
        audio_missing,
        nic: nic_stats,
        child_link: link_stats,
        parts: slots.len(),
        f1_would_block: defer.would_block,
        f1_expired: defer.expired,
        f1_kernel_dropped: f1_stats.kernel_dropped,
        pacing: pacing_snapshot,
        pacing_series,
        f1_video_cpu,
        source_stats,
        cpu,
        audio_points,
        node_dropped: [0, 1, 2].map(|index| node_stats[index].kernel_dropped),
        node_expired: [0, 1, 2].map(|index| node_stats[index].child_send_defer.expired),
        harness_dropped,
    }
}

// ------------------------------------------------------------------ runs

fn case(source: Source, mbps: u64, children: usize, seconds: u64) -> Case {
    Case {
        source,
        mbps,
        children,
        seconds,
        nic_mbit: 0,
        dip: (0, 0, 100),
        child_link_mbit: 0,
        pacing: 0.0,
        step: None,
    }
}

fn write_out(name: &str, run: &ChainRun) {
    println!("{name} {}", serde_json::to_string(run).unwrap());
    let Ok(dir) = std::env::var("SM_OUT") else {
        return;
    };
    let dir = std::path::Path::new(&dir);
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join(format!("{name}.json")), serde_json::to_vec_pretty(run).unwrap()).unwrap();
    let mut csv = String::from("ms");
    for point in &run.points {
        csv.push_str(&format!(",{}", point.name));
    }
    csv.push('\n');
    let rows = run.points.iter().map(|point| point.per_ms.len()).max().unwrap_or(0);
    for row in 0..rows {
        csv.push_str(&row.to_string());
        for point in &run.points {
            csv.push_str(&format!(",{}", point.per_ms.get(row).copied().unwrap_or(0)));
        }
        csv.push('\n');
    }
    std::fs::write(dir.join(format!("{name}-per-ms.csv")), csv).unwrap();
}

fn summary(run: &ChainRun) -> String {
    let mut out = format!(
        "{:?} {} Mbit/s x{} children:",
        run.case.source, run.case.mbps, run.case.children
    );
    for point in &run.points {
        out.push_str(&format!(
            " | {} 1ms peak/mean {:.2} p999 {:.2} p99 {:.2}, 10ms {:.2}, complete p50/p99/max {:.1}/{:.1}/{:.1} ms, whole {}",
            point.name,
            point.ms1.ratio(),
            point.ms1.p999 as f64 / point.ms1.mean.max(1.0),
            point.ms1.p99 as f64 / point.ms1.mean.max(1.0),
            point.ms10.ratio(),
            point.complete_ms[0],
            point.complete_ms[1],
            point.complete_ms[2],
            point.parts_whole
        ));
    }
    out.push_str(&format!(
        " | audio F1 {:.2}/{:.2}/{:.2} viewer {:.2}/{:.2}/{:.2} missing {} | nic backlog {} B expired {} | wb {} expired {} | class threads (3 nodes) {:.1}% of a CPU",
        run.audio_f1_ms[0], run.audio_f1_ms[1], run.audio_f1_ms[2],
        run.audio_viewer_ms[0], run.audio_viewer_ms[1], run.audio_viewer_ms[2],
        run.audio_missing, run.nic.backlog_max_bytes, run.nic.expired, run.f1_would_block, run.f1_expired, run.f1_video_cpu
    ));
    out.push_str(&format!(
        "\n   source schedule: {:?} kept={} | node kernel drops (F1, R, E) {:?}, expired {:?}, harness drops {}",
        run.source_stats,
        run.source_stats.kept_schedule(),
        run.node_dropped,
        run.node_expired,
        run.harness_dropped
    ));
    out.push_str("\n   audio p50/p99/max ms:");
    for (name, ms) in &run.audio_points {
        out.push_str(&format!(" {name} {:.2}/{:.2}/{:.2};", ms[0], ms[1], ms[2]));
    }
    out.push_str("\n   CPU % of one CPU (run, run-queue wait):");
    for (name, run_pct, wait_pct) in &run.cpu {
        out.push_str(&format!(" {name} {run_pct:.0}/{wait_pct:.0};"));
    }
    out
}

/// Step 0 and proof (a)/(b): the shape at every point, 1 and 4 children,
/// burst and smooth (SM_SECONDS, SM_MBPS a list, SM_CHILDREN a list).
#[test]
#[ignore = "measurement: run alone, in release"]
fn bench_shape() {
    let seconds = env_u64("SM_SECONDS", 60);
    let list = |name: &str, default: &str| -> Vec<u64> {
        std::env::var(name)
            .unwrap_or_else(|_| default.into())
            .split(',')
            .filter_map(|value| value.trim().parse().ok())
            .collect()
    };
    for mbps in list("SM_MBPS", "247") {
        for children in list("SM_CHILDREN", "1,4") {
            for source in [Source::Burst, Source::Smooth] {
                let run = run_chain(case(source, mbps, children as usize, seconds));
                println!("{}", summary(&run));
                write_out(&format!("shape-{source:?}-{mbps}-x{children}").to_lowercase(), &run);
            }
        }
    }
}

/// Proof (e): audio beside the 4K stream when F1's NIC sends at
/// SM_NIC_MBIT (default 2,000): audio waits behind each burst, not behind
/// a smooth stream.
#[test]
#[ignore = "measurement: run alone, in release"]
fn bench_audio_beside_4k() {
    let seconds = env_u64("SM_SECONDS", 30);
    let nic = env_u64("SM_NIC_MBIT", 2_000);
    for source in [Source::Burst, Source::Smooth] {
        let mut case = case(source, 247, 4, seconds);
        case.nic_mbit = nic;
        let run = run_chain(case);
        println!("{}", summary(&run));
        write_out(&format!("audio-{source:?}-nic{nic}").to_lowercase(), &run);
    }
}

/// Proof (d): child 1's link at SM_LINK_MBIT (default 494, twice the
/// stream) dips to 60% for 5 s from 10 s (as a host that slows the queue);
/// and at the stream's own rate (a dip below what it must carry).
#[test]
#[ignore = "measurement: run alone, in release"]
fn bench_constricted_link() {
    let seconds = env_u64("SM_SECONDS", 25);
    for link in [env_u64("SM_LINK_MBIT", 494), 270] {
        for source in [Source::Burst, Source::Smooth] {
            let mut case = case(source, 247, 4, seconds);
            case.child_link_mbit = link;
            case.dip = (10, 5, 60);
            let run = run_chain(case);
            println!("{} | link {:?}", summary(&run), run.child_link);
            write_out(&format!("link{link}-{source:?}").to_lowercase(), &run);
        }
    }
}

impl ChainRun {
    /// Whether the nodes' class threads had CPUs: their run-queue wait
    /// under a tenth of their run time. A host (or a pinned CPU set) that
    /// puts six nodes and the harness on a few CPUs starves them, and a
    /// late class thread forwards two slices at once: that is the host,
    /// not the forwarder's rule.
    pub(super) fn class_threads_had_cpus(&self) -> bool {
        self.cpu
            .iter()
            .find(|(name, _, _)| name.starts_with("class threads"))
            .is_some_and(|(_, run, wait)| *wait <= 0.1 * run.max(1.0))
    }

    /// The source kept its schedule: nothing fell behind and late wakes
    /// slid it by under 0.5 % of the run.
    pub(super) fn source_kept_schedule(&self) -> bool {
        self.source_stats.kept_schedule() && self.source_stats.slid_us <= self.case.seconds * 5_000
    }
}

/// A smooth part passes the forwarders smooth: at a four-child forwarder,
/// at the regional forwarder and at the edge the busiest millisecond stays
/// within about 2x the mean (keyframes, 1.9x the mean part, and the
/// threads' wake jitter are what it holds), where a burst source gives
/// several times the mean; every part whole everywhere; the spread added
/// once. The verdict does not depend on the CPUs the test gets: always,
/// no node drops or expires anything and audio never waits behind video
/// for long; wholeness is judged when the harness (its recording proxies)
/// dropped nothing; the shape when the source kept its schedule (as
/// av-contrib's sender reports, fell_behind), and at the forwarders when
/// their class threads had CPUs. What is not judged is said, with why.
#[test]
fn a_smooth_source_stays_smooth_through_the_forwarders() {
    let seconds = 8;
    let burst = run_chain(case(Source::Burst, 247, 4, seconds));
    let smooth = run_chain(case(Source::Smooth, 247, 4, seconds));
    println!("{}\n{}", summary(&burst), summary(&smooth));
    // Always: no node's keep expired anything, no audio part was lost.
    for run in [&burst, &smooth] {
        assert_eq!(run.node_expired, [0, 0, 0], "a node's keep expired: {:?}", run.case.source);
        assert_eq!(run.audio_missing, 0);
    }
    let had_cpus = smooth.class_threads_had_cpus() && burst.class_threads_had_cpus();
    let harness_whole = smooth.harness_dropped + burst.harness_dropped == 0;
    if had_cpus && harness_whole {
        // Nothing dropped at a node, every part whole at every point, and
        // audio never held behind the smooth stream (a second on the first
        // harness, whose proxies drained one socket while it had 64
        // queued, so audio waited behind video).
        for run in [&burst, &smooth] {
            assert_eq!(run.node_dropped, [0, 0, 0], "a node's socket dropped: {:?}", run.case.source);
            for point in &run.points {
                assert_eq!(point.parts_whole, run.parts, "{:?} {}", run.case.source, point.name);
            }
        }
        assert!(smooth.audio_viewer_ms[1] < 10.0, "audio p99 {:?}", smooth.audio_viewer_ms);
    } else {
        println!(
            "verdict: wholeness, node drops and audio NOT judged: class threads had CPUs {had_cpus}, harness drops {} + {} (CPU {:?}); node drops {:?} {:?}, audio at the viewer {:?}",
            burst.harness_dropped, smooth.harness_dropped, smooth.cpu, burst.node_dropped, smooth.node_dropped, smooth.audio_viewer_ms
        );
    }
    let source = &smooth.points[0];
    assert!(burst.points[0].ms1.ratio() > 5.0, "burst source: {:?}", burst.points[0].ms1);
    if !smooth.source_kept_schedule() {
        println!(
            "verdict: shape NOT judged: the source did not keep its schedule ({:?}): this host starved it",
            smooth.source_stats
        );
        return;
    }
    assert!((source.ms1.p99 as f64) <= 2.5 * source.ms1.mean, "source: {:?}", source.ms1);
    if !(smooth.class_threads_had_cpus() && burst.class_threads_had_cpus()) {
        println!(
            "verdict: source shape judged (p99 {:.2}x); forwarders' shape NOT judged: their class threads waited for a CPU ({:?})",
            source.ms1.p99 as f64 / source.ms1.mean,
            smooth.cpu
        );
        return;
    }
    println!("verdict: shape judged at every point (source kept its schedule, class threads had CPUs)");
    for (burst_point, smooth_point) in burst.points.iter().zip(&smooth.points) {
        assert!(burst_point.ms1.ratio() > 5.0, "burst at {}: {:?}", burst_point.name, burst_point.ms1);
        let shape = smooth_point.ms1;
        // A 1 ms tick: p99 about 2.1x per ms (1.7x at 250 µs).
        assert!((shape.p99 as f64) <= 2.5 * shape.mean, "smooth at {}: {shape:?}", smooth_point.name);
        // Keyframes within their duration less the tail headroom: about
        // 2x the mean rate while they last, a little more per 10 ms here
        // (the bench's source has 8 s of the clip, three keyframes).
        // With a 1 ms tick: p999 up to 3.6x (a late wake's two slices on a
        // keyframe), 10 ms up to 2.7x seen.
        assert!((shape.p999 as f64) <= 4.0 * shape.mean, "smooth at {}: {shape:?}", smooth_point.name);
        assert!(smooth_point.ms10.ratio() <= 3.0, "smooth at {}: {:?}", smooth_point.name, smooth_point.ms10);
        // No node bunches what it got: its p99 millisecond within 15% of
        // the source's.
        assert!(
            (shape.p99 as f64 / shape.mean) <= 1.15 * (source.ms1.p99 as f64 / source.ms1.mean),
            "{} re-bunched: {shape:?} against the source's {:?}",
            smooth_point.name,
            source.ms1
        );
    }
    // The spread is added once, at the source.
    let edge = smooth.points.last().unwrap();
    assert!(edge.complete_ms[0] - source.complete_ms[0] < 3.0, "{:?} against {:?}", edge.complete_ms, source.complete_ms);
    assert!(smooth.audio_viewer_ms[1] < burst.audio_viewer_ms[1], "audio p99 {} against {}", smooth.audio_viewer_ms[1], burst.audio_viewer_ms[1]);
}

/// Proof (c), under fq (a private namespace whose loopback has it, as the
/// deploy renders it on the NIC): `--send-pacing 1.3` on a forwarder with
/// five children of a stream that steps from 164 to 247 Mbit/s at 3 s.
/// The pacing reports the qdisc and that it paces, what the node must send
/// and what it allows (1.3 x), follows the step within 2 s, and caps
/// nothing: every part whole at every child, nothing expired at the
/// forwarder, the five copies leaving at five times the stream.
#[test]
fn a_paced_forwarder_follows_the_stream_and_caps_nothing() {
    if !super::video_throughput::in_fq_namespace(
        "tests::smooth::a_paced_forwarder_follows_the_stream_and_caps_nothing",
    ) {
        return;
    }
    let tc = std::process::Command::new("tc")
        .args([
            "qdisc", "change", "dev", "lo", "root", "fq", "quantum", "3028", "initial_quantum",
            "15140", "limit", "65536", "flow_limit", "4096",
        ])
        .status();
    assert!(tc.is_ok_and(|status| status.success()), "tc in the namespace");
    let mut paced = case(Source::Smooth, 164, 5, 9);
    paced.pacing = 1.3;
    paced.step = Some((3, 247));
    let run = run_chain(paced);
    println!("{}", summary(&run));
    println!("pacing {:?}\nseries {:?}", run.pacing, run.pacing_series);
    write_out("pacing-1.3-x5-step164-247", &run);
    let snapshot = run.pacing.clone().unwrap();
    assert!(snapshot.qdisc_paces && snapshot.qdisc.contains("lo=fq"), "{snapshot:?}");
    assert_eq!(snapshot.sockets, 5, "one socket a child");
    assert!((1_200..=1_400).contains(&snapshot.allowed_permille), "{snapshot:?}");
    // At the end F1 sends five copies of the 247 stream.
    let fanout = &run.points[1];
    let source = &run.points[0];
    assert!(fanout.mbps > 4.8 * source.mbps, "{:.0} Mbit/s out of {:.0} in", fanout.mbps, source.mbps);
    // The step: within 2 s of it pacing allows 1.2 x the new rate.
    let final_must = run.pacing_series.last().unwrap().1 as f64;
    let followed = run
        .pacing_series
        .iter()
        .find(|(at, must, allowed)| *at >= 3.0 && *must as f64 >= 0.9 * final_must && *allowed as f64 >= 1.2 * final_must)
        .map(|(at, _, _)| at - 3.0);
    assert!(followed.is_some_and(|after| after <= 2.0), "followed after {followed:?} s");
    for point in &run.points {
        assert_eq!(point.parts_whole, run.parts, "{} lost parts", point.name);
    }
    assert_eq!(run.f1_expired, 0, "kept datagrams expired at the forwarder");
}
