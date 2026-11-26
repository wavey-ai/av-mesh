//! Pacing of the heavy lane's sends (send240 B; rebuilt in rm/smooth), as
//! a measured option (`--send-pacing <factor>`, off by default).
//!
//! With a factor above 0, each heavy (video) send socket of a forwarder
//! (its compiled children's groups, its lease children's) is paced at
//! `factor` times what the node must send on it, measured continuously off
//! the class threads, never below `--send-pacing-floor-mbit`. The sum over
//! a node's sockets of what pacing allows is then `factor` times what the
//! node must send in all (1.3 suggested): a bound on the NODE's burst
//! towards its NIC, where the first build's 4 x per socket let four sockets
//! burst at 4 x together.
//!
//! The rate is kept by earliest departure times (SO_TXTIME, one per GSO
//! message, which the fq qdisc holds until then), not by
//! `SO_MAX_PACING_RATE`: on a UDP socket the kernel only ever lowers the
//! pacing rate that option sets (sock_setsockopt takes the minimum of the
//! current rate and the new cap; only TCP raises it again), so the first
//! build's sockets kept the lowest rate they were ever given, the stream's
//! first second's (egress-iso's flat 360 Mbit/s with three children). The
//! class thread reads the socket's rate (one relaxed load a send call) and
//! stamps each GSO message `bytes / rate` after the previous one (never
//! more than `PACE_AHEAD_MAX` ahead of now): a few operations per message,
//! nothing per datagram, no sleep. An edge's client sockets are paced per
//! client by their own departure times (`--client-udp-video-pace-percent`);
//! their egress is measured and reported here, no cap is set on them.
//!
//! What a socket must send is what the class thread planned for it: the
//! bytes it handed to the kernel and the bytes it kept for later (send240
//! A's pool) or could not keep. The first build counted only what the
//! kernel took at once, so a paced socket that filled had its sends kept,
//! counted nothing, read an egress of 0 and kept the rate of the stream's
//! first second for good (egress-iso: 3 children capped at 360 Mbit/s,
//! 9,663 parts lost). Counting is an add in loops the thread already runs
//! over those datagrams: no added work per datagram, no timer, no sleep.
//!
//! The rate follows the stream: every 250 ms each socket's rate is set to
//! `factor` times the larger of its last second and its last 250 ms (a
//! stream that grows is paced at its new rate within 250 ms; one that
//! shrinks within a second). A socket with nothing to send keeps its rate,
//! so a stream that pauses is not throttled when it comes back. A paced
//! socket that is full is not a stall: its sends are kept (send240 A) and
//! leave as the qdisc releases them.
//!
//! The kernel keeps departure times only under the `fq` qdisc: the deploy
//! must render `tc qdisc replace dev <public NIC> root fq`. The node reads
//! its egress qdisc (`qdisc.rs`) at start and every 30 s and reports it
//! with the rates (`qdisc`, `qdisc_paces`): under another qdisc the times
//! are set and nothing is paced, and `/api/node` says so.

use std::os::fd::RawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Default of `--send-pacing-floor-mbit`: a socket is never paced below
/// this.
pub const DEFAULT_FLOOR_MBIT: u64 = 100;
/// How often the rates are measured and set.
pub const TURN: Duration = Duration::from_millis(250);
/// Turns in the measured window (one second).
const WINDOW_TURNS: usize = 4;
/// A rate is set again only when it moves by more than this (per mille).
const SET_STEP_PERMILLE: u64 = 50;
/// A paced message never departs further than this ahead of now.
pub const PACE_AHEAD_MAX_NS: u64 = 100_000_000;
/// How often the egress qdisc is read again.
const QDISC_EVERY: Duration = Duration::from_secs(30);

/// The node's pacing, for `/api/node` (set once at start).
pub static NODE: std::sync::OnceLock<Arc<SendPacing>> = std::sync::OnceLock::new();

type ByteSource = Box<dyn Fn() -> u64 + Send + Sync>;

/// One paced socket: what it must send, as last looked at, its last turns
/// and its rate.
struct Paced {
    fd: RawFd,
    bytes: ByteSource,
    last: u64,
    /// Bytes and seconds of the last turns.
    turns: [(u64, f64); WINDOW_TURNS],
    at: usize,
    rate_bps: u64,
    must_bps: u64,
    /// Where the class thread reads the rate (bits a second; `None`: a
    /// socket measured only, an edge's).
    cell: Option<Arc<AtomicU64>>,
}

/// A paced socket as its class thread holds it: the bytes it must send
/// (the thread adds to it), the rate it is paced at (the thread reads it)
/// and the departure of its next message (the thread's own).
#[derive(Debug)]
pub struct PacedSocket {
    pub bytes: Arc<AtomicU64>,
    pub rate_bps: Arc<AtomicU64>,
    pub next_ns: u64,
}

struct Sockets {
    at: Option<Instant>,
    paced: Vec<Paced>,
    qdisc_at: Option<Instant>,
}

/// The pacing of the node's heavy send sockets.
pub struct SendPacing {
    factor_permille: u64,
    floor_bps: u64,
    sockets: Mutex<Sockets>,
    /// What the node must send on its heavy sockets (bits a second, all of
    /// them, the larger of the last second and the last turn), what pacing
    /// allows the paced ones in all (the sum of their rates), the highest
    /// rate of one, the sockets measured and paced, the rates set and the
    /// sockets that refused SO_TXTIME.
    pub egress_bps: AtomicU64,
    pub allowed_bps: AtomicU64,
    pub rate_bps: AtomicU64,
    pub paced: AtomicU64,
    pub paced_sockets: AtomicU64,
    pub sets: AtomicU64,
    pub refused: AtomicU64,
    /// The egress qdisc, as last read, and whether it paces.
    qdisc: Mutex<Vec<super::qdisc::EgressQdisc>>,
    qdisc_paces: AtomicBool,
}

impl std::fmt::Debug for SendPacing {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SendPacing")
            .field("factor_permille", &self.factor_permille)
            .field("rate_bps", &self.rate_bps.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl SendPacing {
    /// `factor` times what each socket must send (0 or less: off, `None`).
    pub fn new(factor: f64, floor_mbit: u64) -> Option<Arc<Self>> {
        (factor.is_finite() && factor > 0.0).then(|| {
            Arc::new(Self {
                factor_permille: (factor * 1_000.0).round() as u64,
                floor_bps: floor_mbit.saturating_mul(1_000_000),
                sockets: Mutex::new(Sockets {
                    at: None,
                    paced: Vec::new(),
                    qdisc_at: None,
                }),
                egress_bps: AtomicU64::new(0),
                allowed_bps: AtomicU64::new(0),
                rate_bps: AtomicU64::new(0),
                paced: AtomicU64::new(0),
                paced_sockets: AtomicU64::new(0),
                sets: AtomicU64::new(0),
                refused: AtomicU64::new(0),
                qdisc: Mutex::new(Vec::new()),
                qdisc_paces: AtomicBool::new(false),
            })
        })
    }

    /// A heavy send socket whose bytes to send `bytes` reads (an edge's
    /// lane counter): measured and reported, not paced here. Registered
    /// off the hot path.
    pub fn register(&self, fd: RawFd, bytes: impl Fn() -> u64 + Send + Sync + 'static) {
        self.register_with(fd, Box::new(bytes), None);
    }

    fn register_with(&self, fd: RawFd, bytes: ByteSource, cell: Option<Arc<AtomicU64>>) {
        let mut sockets = self
            .sockets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let last = bytes();
        // A socket registered again (a restarted thread) reads its new
        // counter, and its new thread the rate, from then on.
        if let Some(paced) = sockets.paced.iter_mut().find(|paced| paced.fd == fd) {
            paced.bytes = bytes;
            paced.last = last;
            if let Some(cell) = &cell {
                cell.store(paced.rate_bps, Ordering::Relaxed);
            }
            paced.cell = cell;
            return;
        }
        sockets.paced.push(Paced {
            fd,
            bytes,
            last,
            turns: [(0, 0.0); WINDOW_TURNS],
            at: 0,
            rate_bps: 0,
            must_bps: 0,
            cell,
        });
        self.paced.store(sockets.paced.len() as u64, Ordering::Relaxed);
    }

    /// A forwarder's heavy socket, paced by its class thread: the counter
    /// the thread adds each planned datagram's bytes to, the rate it reads.
    /// SO_TXTIME is turned on for it here (a refusal is counted, and the
    /// socket then goes unpaced).
    pub fn register_counted(&self, fd: RawFd) -> PacedSocket {
        let counter = Arc::new(AtomicU64::new(0));
        let rate = Arc::new(AtomicU64::new(0));
        let read = Arc::clone(&counter);
        let txtime = super::sys::enable_txtime(fd).is_ok();
        if !txtime {
            self.refused.fetch_add(1, Ordering::Relaxed);
        }
        self.register_with(
            fd,
            Box::new(move || read.load(Ordering::Relaxed)),
            txtime.then(|| Arc::clone(&rate)),
        );
        PacedSocket {
            bytes: counter,
            rate_bps: rate,
            next_ns: 0,
        }
    }

    /// The rate a socket is paced at when it must send `must_bps`: the
    /// factor times it, never below the floor; 0 (none) until measured.
    pub fn rate_for(&self, must_bps: u64) -> u64 {
        if must_bps == 0 {
            return 0;
        }
        (must_bps.saturating_mul(self.factor_permille) / 1_000).max(self.floor_bps)
    }

    /// Every [`TURN`]: what each socket must send, and its rate.
    pub fn turn(&self) {
        let now = Instant::now();
        let mut sockets = self
            .sockets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if sockets
            .qdisc_at
            .is_none_or(|at| now.duration_since(at) >= QDISC_EVERY)
        {
            sockets.qdisc_at = Some(now);
            self.read_qdisc();
        }
        let seconds = sockets
            .at
            .replace(now)
            .map(|at| now.duration_since(at).as_secs_f64().max(1e-3));
        let (mut must_total, mut allowed, mut highest) = (0_u64, 0_u64, 0_u64);
        let mut paced_sockets = 0;
        for socket in &mut sockets.paced {
            let bytes = (socket.bytes)();
            let sent = bytes.saturating_sub(socket.last);
            socket.last = bytes;
            let Some(seconds) = seconds else {
                continue;
            };
            socket.turns[socket.at] = (sent, seconds);
            socket.at = (socket.at + 1) % WINDOW_TURNS;
            let (window_bytes, window_seconds) = socket
                .turns
                .iter()
                .fold((0, 0.0), |(bytes, seconds), turn| (bytes + turn.0, seconds + turn.1));
            let second_bps = (window_bytes as f64 * 8.0 / window_seconds.max(1e-3)) as u64;
            let turn_bps = (sent as f64 * 8.0 / seconds) as u64;
            socket.must_bps = second_bps.max(turn_bps);
            must_total += socket.must_bps;
            // Nothing to send this turn (a pause): the rate stays.
            let rate = if sent == 0 { 0 } else { self.rate_for(socket.must_bps) };
            let moved = socket.rate_bps == 0
                || rate.abs_diff(socket.rate_bps) * 1_000 > socket.rate_bps * SET_STEP_PERMILLE;
            if rate > 0 && moved {
                socket.rate_bps = rate;
                if let Some(cell) = &socket.cell {
                    cell.store(rate, Ordering::Relaxed);
                    self.sets.fetch_add(1, Ordering::Relaxed);
                }
            }
            if socket.cell.is_some() {
                allowed += socket.rate_bps;
                highest = highest.max(socket.rate_bps);
                paced_sockets += 1;
            }
        }
        self.egress_bps.store(must_total, Ordering::Relaxed);
        self.allowed_bps.store(allowed, Ordering::Relaxed);
        self.paced_sockets.store(paced_sockets, Ordering::Relaxed);
        self.rate_bps.store(highest, Ordering::Relaxed);
    }

    /// Read the egress qdisc now (at start, then from [`Self::turn`]).
    pub fn read_qdisc(&self) -> Vec<super::qdisc::EgressQdisc> {
        let egress = super::qdisc::egress();
        self.qdisc_paces
            .store(super::qdisc::all_pace(&egress), Ordering::Relaxed);
        *self
            .qdisc
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = egress.clone();
        egress
    }

    pub fn snapshot(&self) -> SendPacingSnapshot {
        let egress_bps = self.egress_bps.load(Ordering::Relaxed);
        let allowed_bps = self.allowed_bps.load(Ordering::Relaxed);
        SendPacingSnapshot {
            factor_permille: self.factor_permille,
            floor_bps: self.floor_bps,
            egress_bps,
            allowed_bps,
            allowed_permille: if egress_bps > 0 {
                allowed_bps.saturating_mul(1_000) / egress_bps
            } else {
                0
            },
            rate_bps: self.rate_bps.load(Ordering::Relaxed),
            sockets: self.paced.load(Ordering::Relaxed),
            sockets_paced: self.paced_sockets.load(Ordering::Relaxed),
            sets: self.sets.load(Ordering::Relaxed),
            refused: self.refused.load(Ordering::Relaxed),
            qdisc: self
                .qdisc
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .map(|qdisc| format!("{}={}", qdisc.dev, qdisc.kind))
                .collect::<Vec<_>>()
                .join(","),
            qdisc_paces: self.qdisc_paces.load(Ordering::Relaxed),
        }
    }
}

/// `/api/node`'s `send_pacing`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct SendPacingSnapshot {
    /// `--send-pacing` in thousandths (1,300: 1.3 x what must be sent).
    pub factor_permille: u64,
    pub floor_bps: u64,
    /// What the paced sockets must send (bits a second, all of them).
    pub egress_bps: u64,
    /// What pacing allows them in all, and that against `egress_bps`.
    pub allowed_bps: u64,
    pub allowed_permille: u64,
    /// The highest rate of one socket.
    pub rate_bps: u64,
    /// Sockets measured, and those paced (a forwarder's; an edge's client
    /// sockets are measured only).
    pub sockets: u64,
    pub sockets_paced: u64,
    pub sets: u64,
    /// Sockets that refused SO_TXTIME (they go unpaced).
    pub refused: u64,
    /// The egress interfaces' root qdiscs (`eth0=fq`), and whether all of
    /// them keep the rates (fq): false means the rates do nothing.
    pub qdisc: String,
    pub qdisc_paces: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set_turn(pacing: &SendPacing) {
        // A turn's length, for the rates to read whole seconds.
        std::thread::sleep(TURN);
        pacing.turn();
    }

    #[test]
    fn a_socket_is_paced_at_the_factor_of_what_it_must_send_and_follows_it() {
        assert!(SendPacing::new(0.0, 100).is_none(), "0 is off");
        let pacing = SendPacing::new(1.3, 10).unwrap();
        assert_eq!(pacing.rate_for(0), 0, "no rate before it is measured");
        assert_eq!(pacing.rate_for(1_000_000), 10_000_000, "the floor");
        assert_eq!(pacing.rate_for(500_000_000), 650_000_000);
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let paced = pacing.register_counted(std::os::fd::AsRawFd::as_raw_fd(&socket));
        let bytes = &paced.bytes;
        pacing.turn();
        assert_eq!(pacing.snapshot().rate_bps, 0);
        // 164 Mbit/s for a second: 1.3 x it.
        let mut total = 0;
        for _ in 0..4 {
            total += 164_000_000 / 8 / 4;
            bytes.store(total, Ordering::Relaxed);
            set_turn(&pacing);
        }
        let first = pacing.snapshot();
        assert!(
            (first.egress_bps as f64 / 164e6 - 1.0).abs() < 0.1,
            "{first:?}"
        );
        assert_eq!(first.rate_bps, first.allowed_bps);
        assert_eq!(paced.rate_bps.load(Ordering::Relaxed), first.rate_bps, "the thread reads it");
        assert_eq!(first.sockets_paced, 1);
        assert!((first.allowed_permille as i64 - 1_300).abs() < 70, "{first:?}");
        // The stream grows to 247: the rate follows within a turn.
        total += 247_000_000 / 8 / 4;
        bytes.store(total, Ordering::Relaxed);
        set_turn(&pacing);
        let grown = pacing.snapshot();
        assert!(grown.rate_bps as f64 > 1.2 * 247e6, "{grown:?}");
        // Then shrinks to 82: the rate falls within a second.
        for _ in 0..4 {
            total += 82_000_000 / 8 / 4;
            bytes.store(total, Ordering::Relaxed);
            set_turn(&pacing);
        }
        let shrunk = pacing.snapshot();
        assert!((shrunk.rate_bps as f64) < 1.5 * 82e6, "{shrunk:?}");
        // A pause keeps the rate.
        for _ in 0..4 {
            set_turn(&pacing);
        }
        assert_eq!(pacing.snapshot().rate_bps, shrunk.rate_bps);
        assert_eq!(pacing.snapshot().refused, 0);
        // Registered again (a restarted thread): its new counter counts.
        let again = pacing.register_counted(std::os::fd::AsRawFd::as_raw_fd(&socket));
        assert_eq!(pacing.snapshot().sockets, 1);
        assert_eq!(again.rate_bps.load(Ordering::Relaxed), shrunk.rate_bps, "the new thread reads the rate");
        again.bytes.store(247_000_000 / 8 / 4, Ordering::Relaxed);
        set_turn(&pacing);
        assert!(pacing.snapshot().rate_bps as f64 > 1.2 * 247e6);
        assert!(!pacing.snapshot().qdisc.is_empty());
    }
}
