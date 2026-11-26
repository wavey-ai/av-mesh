//! RaptorQ FEC UDP from an edge to a client: the second way a client
//! receives a stream, beside LL-HLS over HTTP.
//!
//! A client is assigned an edge exactly as an LL-HLS reader is (the
//! assignment API or the Multivariant Playlist of an entry point). It reads
//! the media playlist of its stream from that edge, which names the stream
//! and its parts, and then subscribes to the stream at the edge's client UDP
//! port. The edge sends every part of the stream that its cache holds, the
//! same bytes that its LL-HLS part responses carry, as one RaptorQ object:
//! the source symbols of the part and enough repair symbols to recover the
//! loss that the client reported.
//!
//! The protocol has two kinds of datagram.
//!
//! - Control datagrams are one line of ASCII text that starts with `NTU/1`:
//!
//!   | from   | text                                                          |
//!   | ------ | ------------------------------------------------------------- |
//!   | client | `SUB <stream> <from part or -> <repair ‰> <min repair> <loss ppm> <token or - padding> [F1] [C<copies>.<window>.<repair>] [o=<node>[,<node>]] [r=1]` |
//!   | client | `UNSUB <stream> <token>`                                      |
//!   | client | `NACK <stream> <token> <part> [<part> ...]`                   |
//!   | edge   | `TOKEN <stream> <token>`                                      |
//!   | edge   | `OK <stream> <next part> [C]`                                 |
//!   | edge   | `WAIT <stream> <next part>`                                   |
//!   | edge   | `REFUSED <stream> <reason>`                                   |
//!   | edge   | `MOVE <stream> <reason>`                                      |
//!   | client | `ASSIGN <stream> <nonce> <session> <skip,... or -> <current,... or -> [p=<0, 1 or 2>] [s=<0 or 1>] [h=<node>,...] [t=<token>] [padding]` |
//!   | node   | `ASSIGNED <stream> <nonce> <client UDP port or -> [<node>\|<base URL>\|<0 or 1> ...] [p=<legs>] [s=<0 or 1>]` |
//!
//!   An optional field added to a verb is a word `<key>=<value>` at the end
//!   of the datagram, its key one to eight lowercase letters. A receiver
//!   skips the keys it does not know, so that two builds understand each
//!   other for the length of a roll; any other extra word still refuses the
//!   datagram. A list that runs to the end (the parts of a `NACK`, the
//!   caches of an `ASSIGNED`) ends at the first such word. A field is not
//!   written at its default (`p=1`, `s=0`, an empty `h=` or `o=`, no `r=`).
//!   A known key whose value is malformed, or that is given twice, refuses
//!   the datagram, so the values of a key are fixed once a build ships it: a
//!   new meaning takes a new key. The reason of a `REFUSED` or `MOVE` never
//!   has the form of a field (`=` is written as `-`), so one there is a
//!   field of a datagram that gives no reason.
//!
//!   A listener may hold a stream on two edges at once, one subscription
//!   (a leg) at each. `o=` on a `SUB` names the nodes of its other legs
//!   that deliver now, at most [`MAX_OTHER_LEGS`]: its presence marks a
//!   redundant leg. `r=1` on a refresh that names a part asks the edge to
//!   send again from that part. In an `ASSIGN`, `p=` is the number of legs
//!   wanted, `s=1` asks for a spare (an edge at which the listener holds a
//!   token and nothing else) and `h=` names the legs the listener holds and
//!   keeps, which the answer never names. In the `ASSIGNED`, the first `p`
//!   caches are the legs granted and the next is the spare when `s=1`.
//!
//!   `ASSIGN` (wave 9 B) asks any node's client UDP port for the assignment
//!   that `/api/assignment` gives over HTTPS: one datagram each way, which a
//!   client repeats on its own schedule, instead of a TCP and TLS handshake
//!   whose lost first packet waits a second for TCP's retransmission. The
//!   request is padded to [`ASSIGN_REQUEST_BYTES`] and the answer is never
//!   longer than the request (caches past that are left out), so a forged
//!   source address gets no more bytes than it sent; the nonce ties the
//!   answer to the request. The caches are the HTTPS answer's `assigned`
//!   list in its order; `1` marks a failover region's entry point.
//!
//!   An edge sends media only to an address that has shown that it receives
//!   at that address: the first `SUB` of a client is answered with a `TOKEN`,
//!   shorter than the request, and the client repeats its `SUB` with it. A
//!   forged source address therefore cannot turn an edge into a reflector.
//!   A client repeats `SUB` at least every [`REFRESH`], and the edge answers
//!   each with `OK`; a subscription that is not refreshed for
//!   [`SUBSCRIPTION_TTL`] ends. While a stream has no new part the edge sends
//!   `WAIT` at least every [`KEEPALIVE`], so that a client can tell a quiet
//!   stream from a dead edge. `MOVE` tells the client to go to the next cache
//!   of its assignment (the edge drains, or has lost its parents); `REFUSED`
//!   that this edge cannot take it. A `SUB` that ends in the word `F1` asks
//!   for the fast lane (see below); an edge without it, or a client that
//!   does not ask, uses the cache-fed lane alone.
//! - Media datagrams are RaptorQ datagrams of `raptorq-datagram-fec` (they
//!   start with its magic). Each decodes to one [`PartObject`]: a part, the
//!   initialisation segment of an fMP4 stream, or the notice that the edge
//!   skipped a part that it never received (a gap, as LL-HLS has
//!   `EXT-X-GAP`). The block id is the part number, so a client knows which
//!   part a lost block was. The object carries a CRC-32 of its payload.
//!
//! The fast lane: an edge fed by its forwarders' RelaySession symbols sends
//! each one on to its `F1` clients as it arrives, the contributor's own
//! RaptorQ datagram with only its block id rewritten ([`fast_block_id`], the
//! fourth quarter of the block id space) and its CRC recomputed. Such a
//! block decodes to the canonical media-object envelope; the client builds
//! the part from it with the edge's own slot functions
//! (`crate::canonical_slot`), so its bytes are the edge's LL-HLS part. The
//! init segment, parts older than the fast lane's first and gaps come on the
//! cache-fed lane as before.
//!
//! The compact lane (`crate::client_compact`): a `SUB` with a `C` word asks
//! for it, and an edge that has it answers `OK ... C`. A part that fits one
//! datagram then comes as one compact datagram, not as a RaptorQ block,
//! with the copies and the repair across parts that the word asks for, and
//! the client asks for a part it misses with `NACK`. Parts that do not fit
//! (4K video), and the init segment, keep their RaptorQ blocks, with the
//! repair of the `SUB`'s policy.
//!
//! One client socket carries one stream: block ids are per stream. Each leg
//! of a client (its subscription at one edge) has its own decoders
//! ([`ObjectReceiver::open_leg`]): two edges encode one part into different
//! symbols. A new source epoch starts a new flow ([`ObjectReceiver::new_flow`]).

pub use crate::client_compact::CompactPlan;
use crate::client_compact::{self as compact, CompactReceiver, LegId, LegStart};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use raptorq_datagram_fec::{DatagramFecDecoder, DatagramFecEncoder, DatagramFecHeader};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::time::{Duration, Instant};

pub const CONTROL_PREFIX: &str = "NTU/1 ";
/// A client repeats its subscription this often.
pub const REFRESH: Duration = Duration::from_secs(2);
/// A subscription that is not repeated for this long ends.
pub const SUBSCRIPTION_TTL: Duration = Duration::from_secs(10);
/// An edge sends something to every subscriber at least this often.
pub const KEEPALIVE: Duration = Duration::from_millis(300);
/// Largest symbol of the media datagrams: a datagram stays under 1,280 bytes
/// with its headers, the smallest IPv6 path MTU. A small part is sent in
/// symbols of its own size.
pub const DEFAULT_SYMBOL_SIZE: u16 = 1_200;
/// Repair of a RaptorQ block on a path with no measured loss, for a client
/// that the edge serves the compact lane: one symbol (the loss that a
/// client measures adds to it, see [`RepairPolicy::for_loss`]). Its parts
/// that fit one datagram go compact, and NACK backs up the rest.
pub const DEFAULT_REPAIR_PERMILLE: u32 = 0;
pub const DEFAULT_MIN_REPAIR_SYMBOLS: u32 = 1;
/// The repair of a client on the RaptorQ lane alone (it did not ask for the
/// compact lane, or its edge does not serve it): a quarter of the source
/// symbols and at least three, as before wave 5. That lane has no NACK, so
/// it keeps the margin against bursts that it had.
pub const RAPTORQ_LANE_REPAIR_PERMILLE: u32 = 250;
pub const RAPTORQ_LANE_MIN_REPAIR_SYMBOLS: u32 = 3;
/// The most parts of one `NACK`.
pub const MAX_NACK_PARTS: usize = 64;
/// The most nodes that the `o=` of one `SUB` names: a listener's other legs.
pub const MAX_OTHER_LEGS: usize = 2;
/// The most legs that one `ASSIGN` asks for (`p=`).
pub const MAX_PATHS: u8 = 2;
/// The longest key of a `key=value` word.
const MAX_FIELD_KEY: usize = 8;
/// The most repair an edge sends for one subscriber.
pub const MAX_REPAIR_PERMILLE: u32 = 1_000;
pub const MAX_MIN_REPAIR_SYMBOLS: u32 = 16;
pub const MAX_LOSS_PPM: u32 = 300_000;
/// Part loss that the repair aims below.
pub const TARGET_PART_LOSS: f64 = 1e-7;
/// An edge answers a request without a token only if it is at least this
/// long: longer than the answer.
pub const MIN_FIRST_REQUEST_BYTES: usize = 64;
/// A client pads an `ASSIGN` to this length; a node answers one at least
/// [`MIN_ASSIGN_REQUEST_BYTES`] long, with no more bytes than it carried.
pub const ASSIGN_REQUEST_BYTES: usize = 1_200;
pub const MIN_ASSIGN_REQUEST_BYTES: usize = 512;
/// The client UDP port of the deploy and the lab, where a client asks its
/// entry point for an assignment over UDP unless told another.
pub const DEFAULT_CLIENT_UDP_PORT: u16 = 19_446;

/// The reason word of an edge's distress hint (place240 rule 4): `MOVE
/// <stream> distress-<why>`. A hint, not a move the edge makes: the edge
/// keeps serving the leg, and only a one-leg listener (or one whose every
/// leg says so) moves.
pub const DISTRESS_MOVE_PREFIX: &str = "distress-";

/// Why an assignment granted fewer legs than asked (`why=` of `ASSIGNED`,
/// `"why"` of `/api/assignment`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ShortGrant {
    /// No other edge of the region serves the stream.
    OneEdge,
    /// The playlist is over the two-path bit rate: one leg, whatever was
    /// asked.
    Bitrate,
    /// Other edges serve it, but none passes the redundant leg's gate.
    Gate,
}

impl ShortGrant {
    pub fn word(self) -> &'static str {
        match self {
            Self::OneEdge => "one-edge",
            Self::Bitrate => "bitrate",
            Self::Gate => "gate",
        }
    }

    /// A word this build knows; `None` for any other (a later build's
    /// reason is read as no reason).
    pub fn from_word(word: &str) -> Option<Self> {
        match word {
            "one-edge" => Some(Self::OneEdge),
            "bitrate" => Some(Self::Bitrate),
            "gate" => Some(Self::Gate),
            _ => None,
        }
    }
}

/// One cache of an `ASSIGNED` answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssignedCache {
    pub node_id: String,
    pub playback_base_url: String,
    /// A failover region's entry point (Phase AM item 11).
    pub failover: bool,
}

const OBJECT_MAGIC: &[u8; 4] = b"NTO2";
const OBJECT_HEADER_LEN: usize = 4 + 1 + 1 + 4 + 4 + 8 + 8 + 8 + 8;
const MIN_SYMBOL_SIZE: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RepairPolicy {
    /// Repair symbols per thousand source symbols, at least.
    pub permille: u32,
    /// Repair symbols of every part, at least.
    pub min_symbols: u32,
    /// Datagram loss of the client's path in parts per million, as the
    /// client plans for it. Each part gets the repair that keeps its loss
    /// below [`TARGET_PART_LOSS`] at this loss.
    pub loss_ppm: u32,
}

impl Default for RepairPolicy {
    fn default() -> Self {
        Self {
            permille: DEFAULT_REPAIR_PERMILLE,
            min_symbols: DEFAULT_MIN_REPAIR_SYMBOLS,
            loss_ppm: 0,
        }
    }
}

/// How long a small-part RaptorQ lane keeps the repair of its last burst
/// (teeperf2): bursts come back, and a part must not be lost to the next
/// one while the request climbs again.
pub const BURST_HOLD: Duration = Duration::from_secs(10);

/// The share of a small-part lane's parts that its burst repair lets a
/// burst take (teeperf2).
pub const BURST_PART_LOSS: f64 = 1e-3;

/// The repair symbols a small part needs to outlast a lane's bursts: a
/// part is lost when its first datagram falls in a burst (about `loss`)
/// and the burst also takes every repair symbol after it, each with
/// probability `1 - 1 / length` (a burst of geometric length, mean
/// `length`); so `r` with `loss * (1 - 1/length)^r <= BURST_PART_LOSS`, at
/// most [`MAX_MIN_REPAIR_SYMBOLS`]. None for random loss (mean length
/// under 1.5: the loss plan covers it).
pub fn burst_repair_symbols(loss: f64, length: f64) -> u32 {
    if !(loss > 0.0) || length < 1.5 {
        return 0;
    }
    let stay = 1.0 - 1.0 / length;
    let needed = (BURST_PART_LOSS / loss).ln() / stay.ln();
    if needed.is_finite() && needed > 0.0 {
        needed.ceil().min(f64::from(MAX_MIN_REPAIR_SYMBOLS)) as u32
    } else {
        0
    }
}

/// A RaptorQ lane's bursts as its receiver measures them
/// ([`ObjectReceiver::take_raptorq_burst`]) and the repair floor they set
/// for its small parts (teeperf2): the burst length and the loss they came
/// with rise at once with a measure, and the floor holds for
/// [`BURST_HOLD`] after the last one; then it is gone.
#[derive(Debug, Clone, Copy, Default)]
pub struct BurstFloor {
    seen: Option<(f64, f64, Instant)>,
}

impl BurstFloor {
    /// One loss check: `burst` the window's measure, `loss` its loss.
    pub fn observe(&mut self, burst: Option<f64>, loss: f64, now: Instant) {
        match (burst, self.seen) {
            (Some(length), Some((last, last_loss, at)))
                if now.saturating_duration_since(at) < BURST_HOLD =>
            {
                self.seen = Some((
                    length.max(last * 0.9 + length * 0.1),
                    loss.max(last_loss * 0.9 + loss * 0.1),
                    now,
                ));
            }
            (Some(length), _) => self.seen = Some((length, loss, now)),
            (None, Some((_, _, at))) if now.saturating_duration_since(at) >= BURST_HOLD => {
                self.seen = None;
            }
            (None, _) => {}
        }
    }

    /// The repair symbols a small part needs now, with the lane's loss
    /// `estimate`.
    #[must_use]
    pub fn floor(&self, estimate: f64, now: Instant) -> u32 {
        match self.seen {
            Some((length, loss, at)) if now.saturating_duration_since(at) < BURST_HOLD => {
                burst_repair_symbols(loss.max(estimate), length)
            }
            _ => 0,
        }
    }

    /// `policy` with the floor as its least repair.
    #[must_use]
    pub fn apply(&self, policy: RepairPolicy, estimate: f64, now: Instant) -> RepairPolicy {
        RepairPolicy {
            min_symbols: policy.min_symbols.max(self.floor(estimate, now)),
            ..policy
        }
        .bounded()
    }
}

/// Smallest `r` such that a part of `k` source symbols sent with `r` repair
/// symbols is lost with a probability below [`TARGET_PART_LOSS`] when each
/// datagram is lost with probability `p`. A RaptorQ block of more than one
/// symbol is counted as decoded only with one symbol more than `k`.
pub fn repair_for_loss(k: u32, p: f64) -> u32 {
    if !(p > 0.0) {
        return 0;
    }
    let p = p.min(0.5);
    let margin = u32::from(k > 1);
    let limit = k.saturating_mul(3).saturating_add(64);
    let (ln_p, ln_q) = (p.ln(), (1.0 - p).ln());
    let mut r = margin;
    while r < limit {
        let n = k + r;
        let allowed = r - margin; // datagrams that may be lost
                                  // P(lost <= allowed), with the binomial terms in log space.
        let mut ln_term = f64::from(n) * ln_q;
        let mut delivered = ln_term.exp();
        for j in 0..allowed {
            ln_term += (f64::from(n - j) / f64::from(j + 1)).ln() + ln_p - ln_q;
            delivered += ln_term.exp();
        }
        if 1.0 - delivered <= TARGET_PART_LOSS {
            return r;
        }
        r += 1;
    }
    limit
}

impl RepairPolicy {
    /// The base repair of a client: the compact lane's when the edge serves
    /// it the compact lane, else the RaptorQ lane's. `permille` and
    /// `min_symbols` given by the user stand either way.
    pub fn base_for_lane(compact: bool, permille: Option<u32>, min_symbols: Option<u32>) -> Self {
        let (default_permille, default_min) = if compact {
            (DEFAULT_REPAIR_PERMILLE, DEFAULT_MIN_REPAIR_SYMBOLS)
        } else {
            (
                RAPTORQ_LANE_REPAIR_PERMILLE,
                RAPTORQ_LANE_MIN_REPAIR_SYMBOLS,
            )
        };
        Self {
            permille: permille.unwrap_or(default_permille),
            min_symbols: min_symbols.unwrap_or(default_min),
            loss_ppm: 0,
        }
        .bounded()
    }

    pub fn bounded(self) -> Self {
        Self {
            permille: self.permille.min(MAX_REPAIR_PERMILLE),
            min_symbols: self.min_symbols.min(MAX_MIN_REPAIR_SYMBOLS),
            loss_ppm: self.loss_ppm.min(MAX_LOSS_PPM),
        }
    }

    /// The policy of a client that has measured `loss` on its path, never
    /// below `base`. The estimate is taken as half as much again, plus 0.2 %.
    pub fn for_loss(loss: f64, base: Self) -> Self {
        if !(loss > 0.0) {
            return base.bounded();
        }
        // Planned in steps, so that clients on similar paths share one
        // encoding of each part at the edge.
        const STEPS: [f64; 10] = [0.005, 0.01, 0.02, 0.03, 0.05, 0.08, 0.12, 0.18, 0.25, 0.3];
        let wanted = (loss * 1.5 + 0.002).min(0.3);
        let planned = STEPS
            .iter()
            .copied()
            .find(|step| *step >= wanted)
            .unwrap_or(0.3);
        Self {
            loss_ppm: ((planned * 1e6).ceil() as u32).max(base.loss_ppm),
            ..base
        }
        .bounded()
    }

    pub fn repair_symbols(self, source_symbols: u32) -> u32 {
        let proportional = (u64::from(source_symbols) * u64::from(self.permille)).div_ceil(1_000);
        let for_loss = repair_for_loss(source_symbols, f64::from(self.loss_ppm) / 1e6);
        (proportional as u32).max(self.min_symbols).max(for_loss)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Control {
    Subscribe {
        stream_id: u64,
        from_part: Option<u64>,
        repair: RepairPolicy,
        token: Option<u64>,
        /// The client takes the fast lane (`F1`).
        fast_lane: bool,
        /// The client takes the compact lane, with this plan (`C...`).
        compact: Option<CompactPlan>,
        /// The nodes of the listener's other legs that deliver now (`o=`),
        /// at most [`MAX_OTHER_LEGS`]. Not empty: this leg is a redundant
        /// one.
        others: Vec<String>,
        /// On a refresh that names a part: send again from that part
        /// (`r=1`).
        resume: bool,
    },
    Unsubscribe {
        stream_id: u64,
        token: u64,
    },
    /// The client asks for parts again (compact lane).
    Nack {
        stream_id: u64,
        token: u64,
        parts: Vec<u64>,
    },
    Token {
        stream_id: u64,
        token: u64,
    },
    Subscribed {
        stream_id: u64,
        next_part: u64,
        /// The edge sends the compact lane (`C`).
        compact: bool,
        /// The stream is not live at the edge (`w=1`, joins): its newest
        /// part is old by the source's clock (a source that stopped, a warm
        /// copy of its last parts). The subscriber is anchored to nothing:
        /// its first part is the stream's next, whatever its number (the
        /// head of the next session), and `next_part` names no part to
        /// judge the leg by.
        waiting: bool,
        /// The edge started the subscription again at a new session of the
        /// stream (`s=1`, joins): its parts are numbered from the new
        /// session's first, which can be the old session's numbers. The
        /// client forgets what it delivered and its decoders' blocks: a
        /// block of the new session with an old number would otherwise be
        /// taken for one decoded already, and never decode.
        restarted: bool,
        /// The source epoch of the session that `restarted` announces
        /// (`e=`): the client drops what is older than it and keeps a flow
        /// of it that its data opened already (an announcement can come
        /// after the data it describes). `None` from an edge older than it,
        /// whose bare `s=1` the client takes as before.
        session: Option<u64>,
        /// rm/place3: the lateness of the stream is upstream of this edge on
        /// every chain that feeds it (`u=1`): both its parents run late (the
        /// edge's late-primary rule, `both_late`), and for 2 s after. Every
        /// edge of a region shares those chains, so a client does not move
        /// for late or missing parts while it holds. An edge that does not
        /// judge its parents never says it; an older client skips the word.
        upstream_late: bool,
    },
    Waiting {
        stream_id: u64,
        next_part: u64,
        /// The newest part of the stream's current session at the edge
        /// (`h=`, stuck4k): a WAIT whose head moves while no part comes is
        /// an edge that does not send a live stream. `None` from an edge
        /// older than it.
        head: Option<u64>,
    },
    Refused {
        stream_id: u64,
        reason: String,
        /// rm/place3: why, for a refusal for load (`c=`: `heavy-cpu`,
        /// `heavy-bytes`, `cpu`, `pending`, `load`), so a client counts its
        /// `edge-busy` refusals by cause. `None` from an older edge; an
        /// older client skips the word.
        cause: Option<String>,
    },
    Move {
        stream_id: u64,
        reason: String,
    },
    /// The client asks for its assignment (wave 9 B). Without a token it
    /// is padded and answered (`ASSIGNED`, and a `TOKEN` for the client's
    /// address) but charges no cache: its source is not proven. With the
    /// node's token (wave 9 review) it is the client's confirmation of the
    /// answer it took: `current` names every cache the listener holds
    /// after the change, which is charged for the session and remembered;
    /// it is not padded and not answered.
    Assign {
        stream_id: u64,
        nonce: u64,
        session: String,
        skip: Vec<String>,
        current: Vec<String>,
        /// Legs wanted (`p=`): 0 to [`MAX_PATHS`], 1 when the word is
        /// absent.
        paths: u8,
        /// A spare is wanted (`s=1`).
        spare: bool,
        /// The legs the client holds and keeps (`h=`): never in the
        /// answer, never counted as edges it left.
        hold: Vec<String>,
        /// The spare the client holds (`k=`, with `s=1`): kept while its
        /// edge stays under the redundant leg's gate, another named
        /// otherwise (the lead's decision after integration 2). An entry
        /// older than the field skips it and names a spare as for any
        /// `s=1`.
        spare_held: Option<String>,
        /// The edge that holds the leg whose place is asked for (`a=`): a
        /// hedge that took a dead leg's place. The entry apportions the
        /// place as a mover's and names this edge while it is under its
        /// share (the lead's decision after integration 2).
        place_at: Option<String>,
        /// rm/place3: the edges that refused the session for load in the
        /// last 30 s (`x=`): the entry names none of them while another
        /// edge of the region fits, and moves the session to another
        /// region only once every edge of its own has refused it. An entry
        /// older than the field skips it.
        refused: Vec<String>,
        token: Option<u64>,
    },
    /// A node's answer to `ASSIGN`: the caches in assignment order (none
    /// when it has none to give) and the caches' client UDP port.
    Assigned {
        stream_id: u64,
        nonce: u64,
        port: Option<u16>,
        caches: Vec<AssignedCache>,
        /// The first `paths` caches are the legs granted (`p=`, 1 when the
        /// word is absent); an answer that names fewer caches grants no
        /// more legs than it names.
        paths: u8,
        /// The cache after the legs is the spare (`s=1`).
        spare: bool,
        /// Why fewer legs than asked were granted (`why=`).
        why: Option<ShortGrant>,
    },
}

impl Control {
    pub fn stream_id(&self) -> u64 {
        match self {
            Self::Subscribe { stream_id, .. }
            | Self::Unsubscribe { stream_id, .. }
            | Self::Nack { stream_id, .. }
            | Self::Token { stream_id, .. }
            | Self::Subscribed { stream_id, .. }
            | Self::Waiting { stream_id, .. }
            | Self::Refused { stream_id, .. }
            | Self::Move { stream_id, .. }
            | Self::Assign { stream_id, .. }
            | Self::Assigned { stream_id, .. } => *stream_id,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let text = match self {
            Self::Subscribe {
                stream_id,
                from_part,
                repair,
                token,
                fast_lane,
                compact,
                others,
                resume,
            } => {
                let mut text = format!(
                    "{CONTROL_PREFIX}SUB {stream_id} {} {} {} {} {}{}{}",
                    from_part.map_or_else(|| "-".to_owned(), |part| part.to_string()),
                    repair.permille,
                    repair.min_symbols,
                    repair.loss_ppm,
                    // A first request carries padding, so that the edge's
                    // answer (a TOKEN) is never larger than the request.
                    token.map_or_else(
                        || format!("- {}", ".".repeat(48)),
                        |token| format!("{token:016x}")
                    ),
                    if *fast_lane { " F1" } else { "" },
                    compact.map_or_else(String::new, |plan| format!(" {}", plan.word())),
                );
                if !others.is_empty() {
                    text.push_str(" o=");
                    text.push_str(&list(&others[..others.len().min(MAX_OTHER_LEGS)]));
                }
                if *resume {
                    text.push_str(" r=1");
                }
                text
            }
            Self::Unsubscribe { stream_id, token } => {
                format!("{CONTROL_PREFIX}UNSUB {stream_id} {token:016x}")
            }
            Self::Nack {
                stream_id,
                token,
                parts,
            } => {
                let mut text = format!("{CONTROL_PREFIX}NACK {stream_id} {token:016x}");
                for part in parts.iter().take(MAX_NACK_PARTS) {
                    text.push(' ');
                    text.push_str(&part.to_string());
                }
                text
            }
            Self::Token { stream_id, token } => {
                format!("{CONTROL_PREFIX}TOKEN {stream_id} {token:016x}")
            }
            Self::Subscribed {
                stream_id,
                next_part,
                compact,
                waiting,
                restarted,
                session,
                upstream_late,
            } => format!(
                "{CONTROL_PREFIX}OK {stream_id} {next_part}{}{}{}{}{}",
                if *compact { " C" } else { "" },
                if *waiting { " w=1" } else { "" },
                if *restarted { " s=1" } else { "" },
                match session {
                    Some(epoch) => format!(" e={epoch}"),
                    None => String::new(),
                },
                if *upstream_late { " u=1" } else { "" },
            ),
            Self::Waiting {
                stream_id,
                next_part,
                head,
            } => match head {
                Some(head) => format!("{CONTROL_PREFIX}WAIT {stream_id} {next_part} h={head}"),
                None => format!("{CONTROL_PREFIX}WAIT {stream_id} {next_part}"),
            },
            Self::Refused {
                stream_id,
                reason,
                cause,
            } => match cause {
                Some(cause) => format!(
                    "{CONTROL_PREFIX}REFUSED {stream_id} {} c={}",
                    reason_word(reason),
                    reason_word(cause)
                ),
                None => format!(
                    "{CONTROL_PREFIX}REFUSED {stream_id} {}",
                    reason_word(reason)
                ),
            },
            Self::Move { stream_id, reason } => {
                format!("{CONTROL_PREFIX}MOVE {stream_id} {}", reason_word(reason))
            }
            Self::Assign {
                stream_id,
                nonce,
                session,
                skip,
                current,
                paths,
                spare,
                hold,
                spare_held,
                place_at,
                refused,
                token,
            } => {
                let mut text = format!(
                    "{CONTROL_PREFIX}ASSIGN {stream_id} {nonce:016x} {} {} {}",
                    word(session),
                    list(skip),
                    list(current),
                );
                if *paths != 1 {
                    text.push_str(&format!(" p={}", (*paths).min(MAX_PATHS)));
                }
                if *spare {
                    text.push_str(" s=1");
                }
                if !hold.is_empty() {
                    text.push_str(" h=");
                    text.push_str(&list(hold));
                }
                if let Some(spare) = spare_held {
                    text.push_str(" k=");
                    text.push_str(&list(std::slice::from_ref(spare)));
                }
                if let Some(place) = place_at {
                    text.push_str(" a=");
                    text.push_str(&list(std::slice::from_ref(place)));
                }
                if !refused.is_empty() {
                    text.push_str(" x=");
                    text.push_str(&list(refused));
                }
                match token {
                    // A confirmation: not answered, so not padded.
                    Some(token) => text.push_str(&format!(" t={token:016x}")),
                    None => {
                        // Padding: the answer is never longer than the
                        // request.
                        let pad = ASSIGN_REQUEST_BYTES.saturating_sub(text.len() + 1).max(1);
                        text.push(' ');
                        text.push_str(&".".repeat(pad));
                    }
                }
                text
            }
            Self::Assigned {
                stream_id,
                nonce,
                port,
                caches,
                paths,
                spare,
                why,
            } => {
                let mut text = format!(
                    "{CONTROL_PREFIX}ASSIGNED {stream_id} {nonce:016x} {}",
                    port.map_or_else(|| "-".to_owned(), |port| port.to_string())
                );
                for cache in caches {
                    text.push_str(&format!(
                        " {}|{}|{}",
                        // No `=` in the node: a cache is never read as a
                        // `key=value` word, which ends the list.
                        word(&cache.node_id).replace(['|', '='], "-"),
                        word(&cache.playback_base_url).replace('|', "-"),
                        u8::from(cache.failover)
                    ));
                }
                if *paths != 1 {
                    text.push_str(&format!(" p={paths}"));
                }
                if *spare {
                    text.push_str(" s=1");
                }
                if let Some(why) = why {
                    text.push_str(" why=");
                    text.push_str(why.word());
                }
                text
            }
        };
        text.into_bytes()
    }

    /// `None` for a datagram that is not a control datagram of this protocol.
    pub fn decode(datagram: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(datagram).ok()?;
        let rest = text.strip_prefix(CONTROL_PREFIX)?;
        let mut words = rest.split_ascii_whitespace();
        let verb = words.next()?;
        let stream_id = words.next()?.parse().ok()?;
        let token = |word: &str| u64::from_str_radix(word, 16).ok();
        let control = match verb {
            "SUB" => {
                let from_part = match words.next()? {
                    "-" => None,
                    part => Some(part.parse().ok()?),
                };
                let permille = words.next()?.parse().ok()?;
                let min_symbols = words.next()?.parse().ok()?;
                let loss_ppm = words.next()?.parse().ok()?;
                let token = match words.next()? {
                    "-" => {
                        // The padding of a first request.
                        if words
                            .clone()
                            .next()
                            .is_some_and(|pad| pad.bytes().all(|b| b == b'.'))
                        {
                            words.next();
                        }
                        None
                    }
                    word => Some(token(word)?),
                };
                // The optional last words of a client that takes the fast
                // lane (`F1`) and the compact lane (`C...`), in this order;
                // a request without them parses as before.
                let fast_lane = words.clone().next() == Some("F1");
                if fast_lane {
                    words.next();
                }
                let compact = words.clone().next().and_then(CompactPlan::parse_word);
                if compact.is_some() {
                    words.next();
                }
                let (mut others, mut resume) = (None, None);
                for word in words.by_ref() {
                    match field(word)? {
                        ("o", value) => {
                            let mut nodes = names(value);
                            nodes.truncate(MAX_OTHER_LEGS);
                            once(&mut others, nodes)?;
                        }
                        ("r", value) => once(&mut resume, flag(value)?)?,
                        _ => {}
                    }
                }
                Self::Subscribe {
                    stream_id,
                    from_part,
                    repair: RepairPolicy {
                        permille,
                        min_symbols,
                        loss_ppm,
                    },
                    token,
                    fast_lane,
                    compact,
                    others: others.unwrap_or_default(),
                    resume: resume.unwrap_or(false),
                }
            }
            "UNSUB" => Self::Unsubscribe {
                stream_id,
                token: token(words.next()?)?,
            },
            "NACK" => {
                let token = token(words.next()?)?;
                let mut parts = Vec::new();
                while let Some(word) = list_word(&mut words) {
                    if parts.len() == MAX_NACK_PARTS {
                        return None;
                    }
                    parts.push(word.parse().ok()?);
                }
                if parts.is_empty() {
                    return None;
                }
                Self::Nack {
                    stream_id,
                    token,
                    parts,
                }
            }
            "TOKEN" => Self::Token {
                stream_id,
                token: token(words.next()?)?,
            },
            "OK" => {
                let next_part = words.next()?.parse().ok()?;
                let compact = words.clone().next() == Some("C");
                if compact {
                    words.next();
                }
                let (mut waiting, mut restarted, mut session) = (None, None, None);
                let mut upstream_late = None;
                for word in words.by_ref() {
                    match field(word)? {
                        ("w", value) => once(&mut waiting, flag(value)?)?,
                        ("s", value) => once(&mut restarted, flag(value)?)?,
                        ("e", value) => once(&mut session, value.parse::<u64>().ok()?)?,
                        ("u", value) => once(&mut upstream_late, flag(value)?)?,
                        _ => {}
                    }
                }
                Self::Subscribed {
                    stream_id,
                    next_part,
                    compact,
                    waiting: waiting.unwrap_or(false),
                    restarted: restarted.unwrap_or(false),
                    session,
                    upstream_late: upstream_late.unwrap_or(false),
                }
            }
            "WAIT" => {
                let next_part = words.next()?.parse().ok()?;
                let mut head = None;
                for word in words.by_ref() {
                    if let ("h", value) = field(word)? {
                        once(&mut head, value.parse().ok()?)?;
                    }
                }
                Self::Waiting {
                    stream_id,
                    next_part,
                    head,
                }
            }
            // A reason has no `=`, so a field after the stream is a later
            // build's field on a datagram that gives no reason.
            "REFUSED" => {
                let reason = list_word(&mut words).unwrap_or("refused").to_owned();
                // The cause, if given; the rest is checked as for any verb.
                let cause = words
                    .clone()
                    .find_map(|word| match field(word) {
                        Some(("c", value)) if !value.is_empty() => Some(value.to_owned()),
                        _ => None,
                    });
                Self::Refused {
                    stream_id,
                    reason,
                    cause,
                }
            }
            "MOVE" => Self::Move {
                stream_id,
                reason: list_word(&mut words).unwrap_or("move").to_owned(),
            },
            "ASSIGN" => {
                let nonce = token(words.next()?)?;
                let session = words.next()?.to_owned();
                let skip = names(words.next()?);
                let current = names(words.next()?);
                let (mut paths, mut spare, mut hold, mut token_word) = (None, None, None, None);
                let (mut spare_held, mut place_at, mut refused) = (None, None, None);
                let mut padded = false;
                for word in words.by_ref() {
                    match field(word) {
                        // More legs than this build gives are asked of it
                        // as the most it gives.
                        Some(("p", value)) => {
                            once(&mut paths, value.parse::<u8>().ok()?.min(MAX_PATHS))?;
                        }
                        Some(("s", value)) => once(&mut spare, flag(value)?)?,
                        Some(("h", value)) => once(&mut hold, names(value))?,
                        Some(("k", value)) => {
                            once(&mut spare_held, names(value).into_iter().next())?;
                        }
                        Some(("a", value)) => {
                            once(&mut place_at, names(value).into_iter().next())?;
                        }
                        Some(("x", value)) => once(&mut refused, names(value))?,
                        Some(("t", value)) => once(&mut token_word, token(value)?)?,
                        Some(_) => {}
                        // The padding of a request.
                        None if !padded && word.bytes().all(|b| b == b'.') => padded = true,
                        None => return None,
                    }
                }
                Self::Assign {
                    stream_id,
                    nonce,
                    session,
                    skip,
                    current,
                    paths: paths.unwrap_or(1),
                    spare: spare.unwrap_or(false),
                    hold: hold.unwrap_or_default(),
                    spare_held: spare_held.flatten(),
                    place_at: place_at.flatten(),
                    refused: refused.unwrap_or_default(),
                    token: token_word,
                }
            }
            "ASSIGNED" => {
                let nonce = token(words.next()?)?;
                let port = match words.next()? {
                    "-" => None,
                    port => Some(port.parse().ok()?),
                };
                let mut caches = Vec::new();
                while let Some(cache) = list_word(&mut words) {
                    let mut fields = cache.split('|');
                    let node_id = fields.next()?.to_owned();
                    let playback_base_url = fields.next()?.to_owned();
                    let failover = match fields.next()? {
                        "0" => false,
                        "1" => true,
                        _ => return None,
                    };
                    if fields.next().is_some() {
                        return None;
                    }
                    caches.push(AssignedCache {
                        node_id,
                        playback_base_url,
                        failover,
                    });
                }
                let (mut paths, mut spare, mut why) = (None, None, None);
                for word in words.by_ref() {
                    match field(word)? {
                        ("p", value) => once(&mut paths, value.parse().ok()?)?,
                        ("s", value) => once(&mut spare, flag(value)?)?,
                        ("why", value) => once(&mut why, ShortGrant::from_word(value))?,
                        _ => {}
                    }
                }
                Self::Assigned {
                    stream_id,
                    nonce,
                    port,
                    caches,
                    paths: paths.unwrap_or(1),
                    spare: spare.unwrap_or(false),
                    why: why.flatten(),
                }
            }
            _ => return None,
        };
        // What is left are fields that this build does not know: skipped. A
        // word of any other form refuses the datagram.
        words.all(|word| field(word).is_some()).then_some(control)
    }
}

/// A `key=value` word, the form of every optional field at the end of a
/// control datagram: the key is one to [`MAX_FIELD_KEY`] lowercase letters.
fn field(word: &str) -> Option<(&str, &str)> {
    let (key, value) = word.split_once('=')?;
    ((1..=MAX_FIELD_KEY).contains(&key.len()) && key.bytes().all(|b| b.is_ascii_lowercase()))
        .then_some((key, value))
}

/// The next word of a list that runs to the end of a datagram; `None` where
/// the list ends, which is at the first `key=value` word if there is one.
fn list_word<'a>(words: &mut std::str::SplitAsciiWhitespace<'a>) -> Option<&'a str> {
    let word = words.clone().next().filter(|word| field(word).is_none())?;
    words.next();
    Some(word)
}

/// Sets a field of a datagram; `None` when the datagram had it already.
fn once<T>(slot: &mut Option<T>, value: T) -> Option<()> {
    slot.replace(value).is_none().then_some(())
}

/// The value of a field that is on or off.
fn flag(value: &str) -> Option<bool> {
    match value {
        "0" => Some(false),
        "1" => Some(true),
        _ => None,
    }
}

/// The names of a list word: `-` for none, else names with commas between.
fn names(list: &str) -> Vec<String> {
    if list == "-" {
        return Vec::new();
    }
    list.split(',')
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect()
}

/// `names` as one word: `-` for none, else the names with commas between.
fn list(names: &[String]) -> String {
    if names.is_empty() {
        return "-".to_owned();
    }
    names
        .iter()
        .map(|name| word(name).replace(',', "-"))
        .collect::<Vec<_>>()
        .join(",")
}

/// A reason as its word, `=` written as `-` so that it never has the form of
/// a field.
fn reason_word(reason: &str) -> String {
    word(reason).replace('=', "-")
}

fn word(reason: &str) -> String {
    let word: String = reason
        .chars()
        .map(|c| if c.is_ascii_graphic() { c } else { '-' })
        .collect();
    if word.is_empty() {
        "-".to_owned()
    } else {
        word
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectKind {
    Part,
    Init,
    /// The edge never received this part and skipped it.
    Gap,
}

impl ObjectKind {
    fn code(self) -> u8 {
        match self {
            Self::Part => 0,
            Self::Init => 1,
            Self::Gap => 2,
        }
    }

    fn from_code(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Part),
            1 => Some(Self::Init),
            2 => Some(Self::Gap),
            _ => None,
        }
    }
}

/// What one RaptorQ object carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartObject {
    pub kind: ObjectKind,
    /// Datagrams that the edge sent for this object: source and repair. A
    /// client measures its loss from it. Set by [`encode_object`].
    pub datagrams: u32,
    pub stream_id: u64,
    /// The part number, as in the playlist (`part<n>`). For an init object,
    /// the part that it was sent before.
    pub part: u64,
    /// When the part became available at the edge, in µs since the epoch,
    /// or 0.
    pub available_unix_us: u64,
    /// When the contributor published it, in µs since the epoch, or 0.
    pub published_unix_us: u64,
    /// The generation of the source epoch of the part's own slot
    /// (`client_compact::generation_of_epoch`), 0 when unknown (an edge
    /// older than it, a gap, an init segment, cut-through, the fast lane,
    /// whose envelope carries the epoch itself). It goes in the object
    /// header's flags byte, which earlier builds wrote 0 and ignore: a part
    /// of the cache-fed lane says which session it is of (stuck4k: an edge
    /// sent a viewer the previous session's last part as the head of the
    /// new one).
    pub generation: u8,
    /// The bytes of the LL-HLS part (or init segment), unchanged.
    pub payload: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectError(&'static str);

impl fmt::Display for ObjectError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl std::error::Error for ObjectError {}

impl PartObject {
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(OBJECT_HEADER_LEN + self.payload.len());
        out.put_slice(OBJECT_MAGIC);
        out.put_u8(self.kind.code());
        out.put_u8(self.generation);
        out.put_u32(self.datagrams);
        out.put_u32(crc32fast::hash(&self.payload));
        out.put_u64(self.stream_id);
        out.put_u64(self.part);
        out.put_u64(self.available_unix_us);
        out.put_u64(self.published_unix_us);
        out.put_slice(&self.payload);
        out.freeze()
    }

    pub fn decode(object: Bytes) -> Result<Self, ObjectError> {
        if object.len() < OBJECT_HEADER_LEN || &object[..4] != OBJECT_MAGIC {
            return Err(ObjectError("not a Needletail part object"));
        }
        let mut header = &object[4..OBJECT_HEADER_LEN];
        let kind = ObjectKind::from_code(header.get_u8()).ok_or(ObjectError("unknown kind"))?;
        let generation = header.get_u8();
        let datagrams = header.get_u32();
        let crc = header.get_u32();
        let stream_id = header.get_u64();
        let part = header.get_u64();
        let available_unix_us = header.get_u64();
        let published_unix_us = header.get_u64();
        let payload = object.slice(OBJECT_HEADER_LEN..);
        if crc32fast::hash(&payload) != crc {
            return Err(ObjectError("payload checksum mismatch"));
        }
        Ok(Self {
            kind,
            datagrams,
            stream_id,
            part,
            available_unix_us,
            published_unix_us,
            generation,
            payload,
        })
    }
}

/// Block id of an object that the edge encodes itself (a part sent from its
/// cache, a gap, an init segment): the part number in its own quarter of the
/// block id space, so that it never shares a block id with the cut-through
/// block of the same part ([`cut_through_block_id`]).
pub fn block_id(kind: ObjectKind, part: u64) -> u32 {
    let low = (part & 0x3fff_ffff) as u32;
    match kind {
        ObjectKind::Init => low | 0x8000_0000,
        ObjectKind::Part | ObjectKind::Gap => low | 0x4000_0000,
    }
}

/// Block id of the cut-through block of a part: the cache-mesh block that
/// carried the part to the edge, forwarded as it arrives.
pub fn cut_through_block_id(part: u64) -> u32 {
    (part & 0x3fff_ffff) as u32
}

/// The bytes of the LL-HLS part, and the init segment if the slot carries
/// one, of a cache slot as the edge stores it: one function with the edge's
/// own slot decoding (see `crate::canonical_slot`).
pub use crate::canonical_slot::slot_media;

/// Block id of a fast-lane block: the contributor's own RaptorQ block of a
/// part, forwarded by the edge as its symbols arrive from the forwarders
/// (RLS1 stripped, block id rewritten, nothing else changed). The fourth
/// quarter of the block id space: init and codec configuration never ride
/// it (they keep the second, on the cache-fed lane), so a completed init
/// block can never make the decoder forget an in-flight media block.
pub fn fast_block_id(part: u64) -> u32 {
    0xC000_0000 | (part & 0x3fff_ffff) as u32
}

/// The quarter of the block id space that a block id is in.
pub const fn block_space(block_id: u32) -> usize {
    (block_id >> 30) as usize
}

/// The quarter of the fast lane.
pub const FAST_SPACE: usize = 3;

/// Rewrap an RQD2 datagram (the one an RLS1 symbol carries) for the fast
/// lane: copied into `out`, its block id replaced by [`fast_block_id`] of
/// `part` and its CRC (if it has one) recomputed. K, T, the transfer length,
/// the packet sequence and the payload id are unchanged, so a client decodes
/// the contributor's own symbols into the canonical envelope. Returns the
/// datagram's length, or `None` when `fec` is not an RQD2 datagram or does
/// not fit `out`.
pub fn rewrap_fast(fec: &[u8], part: u64, out: &mut [u8]) -> Option<usize> {
    const HEADER: usize = raptorq_datagram_fec::HEADER_LEN;
    if fec.len() < HEADER
        || out.len() < fec.len()
        || fec[..4] != raptorq_datagram_fec::DATAGRAM_MAGIC
    {
        return None;
    }
    let out = &mut out[..fec.len()];
    out.copy_from_slice(fec);
    out[8..12].copy_from_slice(&fast_block_id(part).to_le_bytes());
    if out[7] & raptorq_datagram_fec::DATAGRAM_FLAG_PACKET_CRC32 != 0 {
        let crc = raptorq_datagram_fec::packet_crc32(&out[..HEADER - 4], &out[HEADER..]);
        out[HEADER - 4..HEADER].copy_from_slice(&crc.to_le_bytes());
    }
    Some(fec.len())
}

/// [`rewrap_fast`] into a new buffer.
pub fn rewrap_fast_vec(fec: &[u8], part: u64) -> Option<Vec<u8>> {
    let mut out = vec![0_u8; fec.len()];
    rewrap_fast(fec, part, &mut out)?;
    Some(out)
}

/// When the contributor published the part of a cache slot, in µs since
/// the epoch: the `Published` stage timestamp of its media object, if the
/// slot carries one.
pub fn slot_published_unix_us(payload: &Bytes) -> Option<u64> {
    let envelope = if payload.starts_with(b"AVMOBJS1") {
        payload.get(40..)?
    } else if payload.starts_with(&media_object::WIRE_MAGIC) {
        payload.as_ref()
    } else {
        return None;
    };
    let object = media_object::decode(envelope).ok()?;
    object
        .stage_timestamps()
        .iter()
        .find(|timestamp| timestamp.stage() == media_object::Stage::Published)
        .and_then(|timestamp| u64::try_from(timestamp.timestamp().unix_time_ns()).ok())
        .map(|ns| ns / 1_000)
        .filter(|us| *us > 0)
}

/// The part of a cache-mesh chunk frame, as the client of a cut-through
/// block decodes it.
pub fn cut_through_part(frame: &[u8]) -> Option<PartObject> {
    cut_through_object(frame)
}

/// The object of a cut-through block: the cache-mesh chunk frame of a part.
fn cut_through_object(frame: &[u8]) -> Option<PartObject> {
    let (stream_id, slot, payload) = playlists::mesh::chunk_frame_payload(frame)?;
    let (media, _init) = slot_media(&payload, stream_id)?;
    Some(PartObject {
        kind: ObjectKind::Part,
        datagrams: 0,
        stream_id,
        part: slot,
        available_unix_us: 0,
        published_unix_us: slot_published_unix_us(&payload).unwrap_or(0),
        generation: 0,
        payload: media,
    })
}

/// Source symbols and symbol size of an object of `length` bytes: as few
/// symbols as `max_symbol_size` allows, each just large enough. A 5 ms audio
/// part of 120 bytes is one symbol of 120 bytes, not of 1,200.
pub fn geometry(length: usize, max_symbol_size: u16) -> (u32, u16) {
    let max = usize::from(max_symbol_size).max(MIN_SYMBOL_SIZE);
    let sources = length.div_ceil(max).max(1);
    let size = length.div_ceil(sources).max(MIN_SYMBOL_SIZE);
    (sources as u32, size as u16)
}

/// Encode one object into the datagrams that carry it.
pub fn encode_object(
    object: &PartObject,
    max_symbol_size: u16,
    repair: RepairPolicy,
) -> Result<Vec<Vec<u8>>, raptorq_datagram_fec::DatagramFecError> {
    let length = OBJECT_HEADER_LEN + object.payload.len();
    let (sources, symbol_size) = geometry(length, max_symbol_size);
    let repair_symbols = repair.repair_symbols(sources);
    let bytes = PartObject {
        datagrams: sources.saturating_add(repair_symbols),
        ..object.clone()
    }
    .encode();
    let mut encoder = DatagramFecEncoder::new()
        .with_symbol_size(symbol_size)
        .with_source_symbols(u16::try_from(sources).unwrap_or(u16::MAX))
        .with_initial_block_id(block_id(object.kind, object.part));
    encoder.encode_object_with_repair_symbols(&bytes, repair_symbols)
}

/// Datagrams of one block that a client has seen.
#[derive(Debug, Clone, Copy)]
struct BlockCount {
    received: u32,
    /// Its source symbols received (ESI below K, teeperf2): an edge sends
    /// every source of a part it forwards, so these measure the path's
    /// loss whatever repair the edge added.
    received_sources: u32,
    source_symbols: u32,
    /// Known once the block is decoded; 0 for a cut-through block.
    sent: Option<u32>,
    decoded: bool,
    first_seen: Instant,
}

/// What a receiver keeps of one leg's RaptorQ blocks: two edges encode one
/// part into different symbols (and stamp different availability times),
/// so each leg has its own decoders and block counts.
#[derive(Debug, Default)]
struct LegBlocks {
    /// One decoder for each quarter of the block id space (cut-through,
    /// edge-encoded parts, init, fast lane): a decoder forgets blocks far
    /// below the last one it decoded, and the spaces must not prune each
    /// other. Made on the leg's first RaptorQ datagram.
    decoders: Option<Box<[DatagramFecDecoder; 4]>>,
    blocks: HashMap<u32, BlockCount>,
    /// Blocks counted already, so that a late datagram does not count one
    /// again.
    settled: HashSet<u32>,
    settled_order: VecDeque<u32>,
    window_received: u64,
    window_sent: u64,
    /// Small blocks' lost datagrams and the blocks that lost any, since
    /// the last [`ObjectReceiver::take_raptorq_burst`] (teeperf2): the
    /// burst that a lane with no NACK must cover with its repair.
    burst_lost: u64,
    burst_blocks: u64,
}

/// A block of at most this many source symbols counts in the leg's burst
/// measure (a large block loses a datagram almost always at any loss).
const BURST_BLOCK_SYMBOLS: u32 = 4;

impl LegBlocks {
    /// Remember a block as counted, so that a late datagram of it does not
    /// count again.
    fn settle(&mut self, block: u32) {
        if self.settled.insert(block) {
            self.settled_order.push_back(block);
        }
        if self.settled_order.len() > SETTLED_MEMORY {
            if let Some(old) = self.settled_order.pop_front() {
                self.settled.remove(&old);
            }
        }
    }

    /// The blocks of `part` on the lanes other than `except`: they will not
    /// complete, and are not loss.
    fn settle_other_lanes(&mut self, part: u64, except: Option<u32>) {
        for other in [
            cut_through_block_id(part),
            block_id(ObjectKind::Part, part),
            fast_block_id(part),
        ] {
            if Some(other) != except && self.blocks.remove(&other).is_some() {
                self.settle(other);
            }
        }
    }
}

/// The receiving half of a client: datagrams in, objects out. It holds one
/// leg when made ([`LegId::FIRST`]); a listener on two edges opens more.
/// The first arrival of a part number is delivered, whichever leg brought
/// it.
#[derive(Debug, Default)]
pub struct ObjectReceiver {
    legs: [LegBlocks; compact::MAX_LEGS],
    pub datagrams: u64,
    pub source_datagrams: u64,
    pub repair_datagrams: u64,
    pub objects: u64,
    pub recovered_objects: u64,
    /// Blocks seen and never decoded.
    pub lost_objects: u64,
    pub errors: u64,
    pub lost_datagrams: u64,
    pub sent_datagrams: u64,
    /// Source epochs received (a new one starts a new flow).
    pub flows: u64,
    /// Parts that came on the fast lane, and the bytes of their canonical
    /// envelopes.
    pub fast_parts: u64,
    pub fast_envelope_bytes: u64,
    /// The envelope bytes of the part that the last `push` returned, if it
    /// came on the fast lane.
    pub last_fast_envelope_bytes: Option<usize>,
    /// The parts that the last `push` delivered from compact datagrams of
    /// the edge's fast lane (marked by the edge, see
    /// [`compact::set_fast_lane`]).
    pub last_compact_fast_lane: Vec<u64>,
    /// The source epoch of the last fast-lane part, and how often it changed
    /// (a contributor restart: its part numbers start again).
    pub fast_epoch: Option<u64>,
    pub fast_epoch_changes: u64,
    /// The last few epochs before [`Self::fast_epoch`], and the fast-lane
    /// objects of one of them that came late and were dropped (two edges
    /// see a new epoch a moment apart: the late one's objects of the old
    /// epoch must not start the old flow again).
    old_fast_epochs: VecDeque<u64>,
    pub stale_fast_objects: u64,
    /// The compact lane's receiver.
    pub compact: CompactReceiver,
    /// The stream of this receiver, for the objects of the compact lane
    /// (whose datagrams do not carry it): see [`Self::expect`].
    pub stream_id: u64,
    /// Bytes of the media datagrams received, with their IPv4 and UDP
    /// headers ([`compact::IP_UDP_HEADER_BYTES`] each): what they cost on
    /// the wire.
    pub wire_bytes: u64,
    /// Decoded parts that another lane, a copy or another leg had
    /// delivered already, and that `push` did not return again.
    pub duplicate_parts: u64,
    /// Objects that one datagram delivered beyond the one `push` returned
    /// (a window's repair recovers several): see [`Self::next_ready`].
    ready: VecDeque<PartObject>,
    /// The lane of the object that the last `push` returned.
    pub last_lane: Option<Lane>,
    /// RaptorQ objects decoded and not taken, by reason (stuck4k: the
    /// compact lane counts its datagrams so; a RaptorQ lane that took
    /// nothing said nothing).
    pub raptorq_refused: RaptorqRefused,
    /// Each leg's RaptorQ datagrams since it last brought a part that was
    /// taken, and when that was (see [`Self::leg_untaken`]).
    takes: [LegTakes; compact::MAX_LEGS],
    /// The session's generation as RaptorQ objects last showed it, its
    /// objects since it was taken and the leg of the last; another
    /// generation's objects in a row with none of it between (see
    /// [`Self::object_session`]).
    session_seen: Option<(u8, u32, LegId)>,
    /// The newest session an edge announced (`OK … s=1 e=`), by its epoch.
    announced_epoch: Option<u64>,
    /// The part of the challenging session that was refused while the
    /// current one held: delivered first when its session takes over, so
    /// that the new session comes in order (joins).
    challenger_object: Option<PartObject>,
    object_challenger: Option<(u8, u32)>,
}

/// What a receiver makes of a RaptorQ object's session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ObjectSession {
    /// The current session's (or of none known): taken.
    Taken,
    /// A new session: the parts delivered and every leg's blocks are
    /// forgotten, and the object is taken as the new session's.
    NewFlow,
    /// Another session's, while the current one holds: dropped.
    Refused,
}

/// The lane that brought a part to the client.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Lane {
    /// A RaptorQ object that the edge encoded from its cache.
    Cache,
    /// The cache mesh's own symbols, forwarded as they came (cut-through).
    CutThrough,
    /// The contributor's symbols from the edge's fast lane.
    Fast,
    /// A compact datagram from the edge's cache-fed lane.
    Compact,
    /// A compact datagram from the edge's fast lane.
    CompactFast,
}

impl Lane {
    pub fn word(self) -> &'static str {
        match self {
            Self::Cache => "cache",
            Self::CutThrough => "cut-through",
            Self::Fast => "fast",
            Self::Compact => "compact",
            Self::CompactFast => "compact-fast",
        }
    }
}

/// RaptorQ objects (parts, gaps) that a receiver decoded and did not take,
/// by reason.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RaptorqRefused {
    /// Of a source session that the receiver refused (an old epoch of the
    /// fast lane, an old or held-off generation of the cache-fed lane).
    pub stale_generation: u64,
    /// Below the session's first part.
    pub before_start: u64,
    /// Delivered already (another lane, leg or copy).
    pub duplicate: u64,
}

/// A leg's RaptorQ datagrams since it last brought a part that was taken.
#[derive(Debug, Default, Clone, Copy)]
struct LegTakes {
    untaken: u64,
    taken_at: Option<Instant>,
    /// When the first of `untaken` came: a leg judged by how long it has
    /// received and taken nothing, not by how long since it last took a
    /// part (a 4K viewer's leg failed at the new session's first datagrams
    /// after a second's pause between sessions).
    untaken_since: Option<Instant>,
}

/// A session that RaptorQ objects established (two of its objects, or one
/// from another leg) holds against another generation of the cache-fed lane
/// until this many of that one's objects come in a row, none of the current
/// one between: a lone part of another session (the cache's late copy of
/// the previous one) does not take the session over, and a new session
/// takes it at its second part.
pub const OBJECT_CHALLENGE: u32 = 2;

/// A block is counted for loss once its datagrams have had this long to
/// arrive.
const LOSS_SETTLE: Duration = Duration::from_millis(150);
/// The loss that a client plans for until it has measured its path: a new
/// path may already be lossy.
pub const UNMEASURED_LOSS: f64 = 0.02;
const SETTLED_MEMORY: usize = 8_192;
/// Source epochs remembered after they were replaced: a fast-lane object of
/// one of them is late, not a new epoch.
const OLD_FAST_EPOCHS: usize = 4;

impl ObjectReceiver {
    /// A receiver with its first leg open ([`LegId::FIRST`]).
    pub fn new() -> Self {
        let mut receiver = Self {
            flows: 1,
            ..Self::default()
        };
        receiver.open_leg();
        receiver
    }

    /// Another leg (another edge's subscription), if fewer than
    /// [`compact::MAX_LEGS`] are open.
    pub fn open_leg(&mut self) -> Option<LegId> {
        let leg = self.compact.open_leg()?;
        self.legs[leg.index()] = LegBlocks::default();
        self.takes[leg.index()] = LegTakes::default();
        Some(leg)
    }

    /// Forget a leg's blocks and decoders (what it delivered stays
    /// delivered).
    pub fn close_leg(&mut self, leg: LegId) {
        self.compact.close_leg(leg);
        self.legs[leg.index()] = LegBlocks::default();
        self.takes[leg.index()] = LegTakes::default();
    }

    /// Forget the sessions refused (a leg failed for refusing, or for a
    /// stall): the next object or datagram of any generation is judged as
    /// if only the current one had been seen, and none holds.
    pub fn forget_sessions(&mut self) {
        self.compact.forget_generations();
        self.session_seen = None;
        self.object_challenger = None;
    }

    /// A leg's RaptorQ datagrams since it last brought a part (or a gap, or
    /// an init segment) that was taken or had been delivered already, and
    /// when that was: a leg whose datagrams come and decode to nothing that
    /// is taken (refused, or never whole) has failed (see
    /// `client_session::REFUSING_FOR`).
    pub fn leg_untaken(&self, leg: LegId) -> (u64, Option<Instant>, Option<Instant>) {
        let takes = &self.takes[leg.index()];
        (takes.untaken, takes.taken_at, takes.untaken_since)
    }

    /// A new source session that the compact lane or a RaptorQ object
    /// showed: every leg's RaptorQ decoders and blocks are forgotten (the
    /// old session's blocks of the same numbers must not meet the new
    /// ones), the block that showed it staying completed in `space`.
    fn forget_blocks(&mut self, leg: LegId, space: Option<(usize, u32)>) {
        for blocks in &mut self.legs {
            *blocks = LegBlocks::default();
        }
        if let Some((space, block)) = space {
            let blocks = &mut self.legs[leg.index()];
            blocks.decoders.get_or_insert_with(Default::default)[space].expire_block(block);
            blocks.settle(block);
        }
        self.flows += 1;
    }

    /// An edge's announcement that `leg` starts again at the session of
    /// source epoch `epoch` (`OK … s=1 e=`). It means "drop what is older
    /// than this session", and is idempotent, whatever its order against
    /// the session's data (over UDP it can come after them, and the fast
    /// lane forwards them before the edge's commit that announces): a flow
    /// of this session that its data opened already is kept, with its
    /// blocks and the parts it delivered (no part is taken twice when the
    /// cache-fed lane sends the session from its first part); one of an
    /// older session is dropped and a flow of this one begun, which the
    /// session's data then join; an announcement of a session older than
    /// the current one, or announced already, changes nothing. `true` when
    /// it began a flow.
    pub fn announce_session(&mut self, leg: LegId, epoch: u64, now: Instant) -> bool {
        if self.announced_epoch.is_some_and(|announced| epoch <= announced)
            || self.fast_epoch.is_some_and(|current| epoch <= current)
        {
            return false;
        }
        self.announced_epoch = Some(epoch);
        let generation = compact::generation_of_epoch(epoch);
        let same = self.compact.generation() == Some(generation);
        if !same {
            self.new_flow();
            self.compact.adopt_generation(generation, true, now);
        }
        if let Some(current) = self.fast_epoch.replace(epoch) {
            self.old_fast_epochs.push_back(current);
            if self.old_fast_epochs.len() > OLD_FAST_EPOCHS {
                self.old_fast_epochs.pop_front();
            }
        }
        // Held against a stray part of the old session (two objects).
        self.session_seen = Some((generation, 2, leg));
        self.object_challenger = None;
        !same
    }

    /// A new source epoch (its part numbers count again): every leg's
    /// decoders and blocks, and the compact lane's parts, are forgotten.
    pub fn new_flow(&mut self) {
        for leg in &mut self.legs {
            *leg = LegBlocks::default();
        }
        self.compact.new_flow();
        self.flows += 1;
    }

    /// A leg's `OK`: the stream, the part that its edge sends first (the
    /// reference for the compact lane's 32-bit part numbers) and whether it
    /// sends the compact lane (holes are then asked for with NACK).
    pub fn expect(
        &mut self,
        leg: LegId,
        stream_id: u64,
        next_part: u64,
        compact: bool,
    ) -> LegStart {
        self.stream_id = stream_id;
        let start = self.compact.leg_expect(leg, next_part, compact);
        if start == LegStart::Stale {
            return start;
        }
        // The short-form parts that came before the OK, read now (their
        // objects wait in `ready`, in the order they came: `push_compact`
        // returns the oldest object ready, which goes back to the front).
        for datagram in self.compact.take_early(leg) {
            if let Some(object) = self.push_compact(leg, &datagram) {
                self.ready.push_front(object);
            }
        }
        start
    }

    /// A leg's `OK` that names no part (`w=1`, joins): the stream, and the
    /// short-form parts that came before it, read now; no part of it is a
    /// reference or a start, so no leg is judged stale by it.
    pub fn expect_waiting(&mut self, leg: LegId, stream_id: u64, compact: bool) {
        self.stream_id = stream_id;
        self.compact.leg_waiting(compact);
        for datagram in self.compact.take_early(leg) {
            if let Some(object) = self.push_compact(leg, &datagram) {
                self.ready.push_front(object);
            }
        }
    }

    /// Whether objects wait in `ready` (see [`Self::next_ready`]).
    pub fn has_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    /// The next object that the last `push` delivered besides the one it
    /// returned.
    pub fn next_ready(&mut self) -> Option<PartObject> {
        self.ready.pop_front()
    }

    /// Push one datagram of `leg` and take every object that it delivered.
    pub fn push_all(&mut self, leg: LegId, datagram: &[u8]) -> Vec<PartObject> {
        let mut objects: Vec<PartObject> = self.push(leg, datagram).into_iter().collect();
        objects.extend(self.ready.drain(..));
        objects
    }

    /// Parts to ask the legs' edges for again now (compact lane), at most
    /// [`MAX_NACK_PARTS`].
    pub fn nacks_due(&mut self, now: Instant) -> compact::NacksDue {
        self.compact.nacks_due(now, MAX_NACK_PARTS)
    }

    /// The compact lane: push one compact datagram of `leg`.
    fn push_compact(&mut self, leg: LegId, datagram: &[u8]) -> Option<PartObject> {
        let now_unix_us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_micros() as u64);
        let before = self.compact.stats;
        let parts = self
            .compact
            .push(leg, datagram, Instant::now(), now_unix_us);
        let after = self.compact.stats;
        if after.generation_changes != before.generation_changes {
            // A new session on the compact lane: the RaptorQ lane's blocks
            // of the old one go too.
            self.forget_blocks(leg, None);
        }
        self.errors += after.errors - before.errors;
        self.duplicate_parts += after.duplicates - before.duplicates;
        for part in parts {
            self.objects += 1;
            if part.recovered {
                self.recovered_objects += 1;
            }
            if part.fast_lane && part.kind == compact::Kind::Part {
                self.last_compact_fast_lane.push(part.part);
            }
            // The leg's other lanes' blocks of the part will not complete,
            // and are not loss.
            self.legs[leg.index()].settle_other_lanes(part.part, None);
            self.ready.push_back(PartObject {
                kind: match part.kind {
                    compact::Kind::Gap => ObjectKind::Gap,
                    _ => ObjectKind::Part,
                },
                datagrams: 0,
                stream_id: self.stream_id,
                part: part.part,
                available_unix_us: 0,
                published_unix_us: part.published_unix_us,
                generation: 0,
                payload: Bytes::from(part.payload),
            });
        }
        self.ready.pop_front()
    }

    /// Push one media datagram of `leg`. Returns the object that it
    /// completed, unless another leg or lane delivered that part first.
    pub fn push(&mut self, leg: LegId, datagram: &[u8]) -> Option<PartObject> {
        self.datagrams += 1;
        self.wire_bytes += (datagram.len() + compact::IP_UDP_HEADER_BYTES) as u64;
        self.last_fast_envelope_bytes = None;
        self.last_compact_fast_lane.clear();
        self.last_lane = None;
        if compact::is_compact(datagram) || compact::is_short(datagram) {
            let object = self.push_compact(leg, datagram);
            if let Some(object) = &object {
                self.last_lane = Some(if self.last_compact_fast_lane.contains(&object.part) {
                    Lane::CompactFast
                } else {
                    Lane::Compact
                });
            }
            return object;
        }
        let header = match DatagramFecHeader::decode(datagram) {
            Ok(header) => header,
            Err(_) => {
                self.errors += 1;
                return None;
            }
        };
        let source_symbol = is_source_symbol(datagram, header.source_symbols);
        if source_symbol {
            self.source_datagrams += 1;
        } else {
            self.repair_datagrams += 1;
        }
        let blocks = &mut self.legs[leg.index()];
        if !blocks.settled.contains(&header.block_id) {
            let count = blocks.blocks.entry(header.block_id).or_insert(BlockCount {
                received: 0,
                received_sources: 0,
                source_symbols: u32::from(header.source_symbols),
                sent: None,
                decoded: false,
                first_seen: Instant::now(),
            });
            count.received += 1;
            if source_symbol {
                count.received_sources += 1;
            }
            // A datagram of a block not yet decoded waits for a part to be
            // taken; one of a decoded block (a repair symbol after its
            // sources) or a settled one does not.
            if !count.decoded {
                let takes = &mut self.takes[leg.index()];
                takes.untaken += 1;
                if takes.untaken_since.is_none() {
                    takes.untaken_since = Some(Instant::now());
                }
            }
        }
        let seen = blocks
            .blocks
            .get(&header.block_id)
            .map_or(0, |count| count.received);
        let space = block_space(header.block_id);
        let decoders = blocks.decoders.get_or_insert_with(Default::default);
        match decoders[space].push_datagram(datagram) {
            Ok(Some(bytes)) => match decode_any_object(bytes) {
                Ok((object, lane, fast)) => {
                    let now = Instant::now();
                    // The object's session: the fast lane's epoch, the
                    // cache-fed lane's generation (stuck4k), none for
                    // cut-through.
                    let session = match fast {
                        Some(fast) => self.fast_decoded(leg, fast, now),
                        None if object.kind == ObjectKind::Part => {
                            self.object_session(leg, object.generation, false, false, now)
                        }
                        None => ObjectSession::Taken,
                    };
                    // The refused part of a session that now takes over goes
                    // first; any other is forgotten.
                    let challenger = self.challenger_object.take().filter(|first| {
                        session == ObjectSession::NewFlow
                            && first.generation == object.generation
                            && first.part < object.part
                    });
                    if session == ObjectSession::NewFlow {
                        self.forget_blocks(leg, Some((space, header.block_id)));
                    }
                    let blocks = &mut self.legs[leg.index()];
                    if let Some(count) = blocks.blocks.get_mut(&header.block_id) {
                        // A cut-through or fast-lane object does not say how
                        // many datagrams were sent (0): its source symbols and
                        // the repair of the client's own policy.
                        count.sent = Some(object.datagrams);
                        count.decoded = true;
                    }
                    if session == ObjectSession::Refused {
                        self.raptorq_refused.stale_generation += 1;
                        if object.kind == ObjectKind::Part && object.generation != 0 {
                            self.challenger_object = Some(object);
                        }
                        return None;
                    }
                    let first = challenger.filter(|first| {
                        self.compact.delivered_elsewhere(leg, first.part, now)
                    });
                    self.objects += 1;
                    let blocks = &mut self.legs[leg.index()];
                    if seen < u32::from(header.source_symbols) || !source_symbol {
                        // Decoded with fewer than all source symbols, or
                        // completed by a repair symbol.
                        self.recovered_objects += 1;
                    }
                    if object.kind == ObjectKind::Part {
                        // The part came on one lane: the leg's blocks on the
                        // other lanes (another parent's block decoded first,
                        // or the edge sent the whole part again) will not
                        // complete, and are not loss.
                        blocks.settle_other_lanes(object.part, Some(header.block_id));
                    }
                    if matches!(object.kind, ObjectKind::Part | ObjectKind::Gap) {
                        let before_start = self.compact.stats.before_start;
                        if !self.compact.delivered_elsewhere(leg, object.part, now) {
                            if self.compact.stats.before_start != before_start {
                                self.raptorq_refused.before_start += 1;
                                return first;
                            }
                            // A part that the compact lane, another block or
                            // another leg delivered already: the leg is on
                            // the session.
                            self.raptorq_refused.duplicate += 1;
                            self.duplicate_parts += 1;
                            self.takes[leg.index()] = LegTakes {
                                untaken: 0,
                                taken_at: Some(now),
                                untaken_since: None,
                            };
                            return first;
                        }
                    }
                    self.takes[leg.index()] = LegTakes {
                        untaken: 0,
                        taken_at: Some(now),
                        untaken_since: None,
                    };
                    self.last_lane = Some(lane);
                    match first {
                        Some(first) => {
                            self.objects += 1;
                            self.ready.push_front(object);
                            Some(first)
                        }
                        None => Some(object),
                    }
                }
                Err(_) => {
                    self.errors += 1;
                    None
                }
            },
            Ok(None) => None,
            Err(_) => {
                self.errors += 1;
                None
            }
        }
    }

    /// A fast-lane block decoded. A new source epoch (the contributor
    /// restarted, and counts its parts from 0 again) starts a new flow: the
    /// old epoch's blocks of the same numbers must not meet the new ones in
    /// a decoder, nor its completed blocks hide them (the caller forgets the
    /// blocks; the block that showed the new epoch stays completed in the new
    /// flow). An object of one of the last few epochs is late (another leg's
    /// edge saw the new epoch first): refused. The epoch's generation is the
    /// session's for the other lanes too (stuck4k): a cache-fed part of
    /// another session is judged against it.
    fn fast_decoded(&mut self, leg: LegId, fast: FastObject, now: Instant) -> ObjectSession {
        // A source epoch is its session's start time: an older one than the
        // current is late.
        if self.old_fast_epochs.contains(&fast.epoch)
            || self.fast_epoch.is_some_and(|epoch| fast.epoch < epoch)
        {
            self.stale_fast_objects += 1;
            return ObjectSession::Refused;
        }
        let new_epoch = self.fast_epoch.is_some_and(|epoch| epoch != fast.epoch);
        // Its epoch is the session's once the fast lane has brought one;
        // its first object is judged as a cache-fed object is.
        let session = self.object_session(
            leg,
            compact::generation_of_epoch(fast.epoch),
            self.fast_epoch.is_some(),
            new_epoch,
            now,
        );
        if let Some(epoch) = self.fast_epoch.filter(|_| new_epoch) {
            self.old_fast_epochs.push_back(epoch);
            if self.old_fast_epochs.len() > OLD_FAST_EPOCHS {
                self.old_fast_epochs.pop_front();
            }
            self.fast_epoch_changes += 1;
        }
        self.fast_epoch = Some(fast.epoch);
        self.fast_parts += 1;
        self.fast_envelope_bytes += fast.envelope_bytes as u64;
        self.last_fast_envelope_bytes = Some(fast.envelope_bytes);
        session
    }

    /// The session of a RaptorQ object of `generation` (0: unknown, taken).
    /// A part object of the cache-fed lane carries its slot's own epoch's
    /// generation, a fast-lane envelope its exact epoch (stuck4k).
    ///
    /// The fast lane's epochs are exact, and the older ones are refused
    /// before this: once it has brought one (`exact`), its object's
    /// generation is the session's (`new_epoch`: an epoch it had not
    /// brought, a new flow even if the digests are alike). Otherwise (the
    /// cache-fed lane), a generation other than the current one is refused
    /// while the current one holds (two of its objects have come, or its
    /// last came by another leg), until [`OBJECT_CHALLENGE`] of it come in a
    /// row; it starts a new flow at once when the current one came only
    /// once, by this leg (that edge changed its mind). Whatever the
    /// order of the two sessions' objects, the receiver ends on the session
    /// whose objects keep coming, and one late part of another session
    /// never takes it over.
    fn object_session(
        &mut self,
        leg: LegId,
        generation: u8,
        exact: bool,
        new_epoch: bool,
        now: Instant,
    ) -> ObjectSession {
        if generation == 0 {
            return ObjectSession::Taken;
        }
        let current = self.compact.generation();
        let other = current.is_some_and(|current| current != generation);
        if other && !exact {
            let holds = self.session_seen.is_some_and(|(seen, run, seen_leg)| {
                Some(seen) == current && (run >= 2 || seen_leg != leg)
            });
            let run = match self.object_challenger {
                Some((challenger, run)) if challenger == generation => run + 1,
                _ => 1,
            };
            if holds && run < OBJECT_CHALLENGE {
                self.object_challenger = Some((generation, run));
                return ObjectSession::Refused;
            }
        }
        self.object_challenger = None;
        let new_flow = if new_epoch && !other {
            // A new exact epoch whose digest is the current one's.
            self.compact.new_flow();
            self.compact.stats.generation_changes += 1;
            true
        } else {
            self.compact.adopt_generation(generation, exact, now)
        };
        self.session_seen = Some(match self.session_seen {
            Some((seen, run, _)) if seen == generation && !new_flow => {
                (seen, run.saturating_add(1), leg)
            }
            _ => (generation, 1, leg),
        });
        if new_flow {
            ObjectSession::NewFlow
        } else {
            ObjectSession::Taken
        }
    }

    /// The mean datagrams lost from a small block that lost any, that a
    /// leg measured since the last call (teeperf2): about 1 for random
    /// loss, more for bursts.
    pub fn take_raptorq_burst(&mut self, leg: LegId) -> Option<f64> {
        let blocks = &mut self.legs[leg.index()];
        let burst = (blocks.burst_blocks > 0)
            .then(|| blocks.burst_lost as f64 / blocks.burst_blocks as f64);
        blocks.burst_lost = 0;
        blocks.burst_blocks = 0;
        burst
    }

    /// Count a leg's blocks that have settled, and return the datagram loss
    /// that it measured since the last call, if any datagram was due. A
    /// decoded block whose sent count is not on the wire (the fast lane,
    /// cut-through) is measured by its source symbols (teeperf2); a block
    /// never decoded counts as sent with the repair of `policy`.
    pub fn take_loss(&mut self, leg: LegId, policy: RepairPolicy) -> Option<f64> {
        let now = Instant::now();
        let blocks = &mut self.legs[leg.index()];
        let settled: Vec<u32> = blocks
            .blocks
            .iter()
            .filter(|(_, count)| now.duration_since(count.first_seen) >= LOSS_SETTLE)
            .map(|(block, _)| *block)
            .collect();
        // A decoded small block (K <= 4) that says nothing of its repair
        // was sent as many datagrams as the most any of its size brought
        // in this window: an edge sends each part of a stream alike.
        let mut small_sent = [0_u32; BURST_BLOCK_SYMBOLS as usize + 1];
        for block in &settled {
            if let Some(count) = blocks.blocks.get(block) {
                if count.sent == Some(0) && count.source_symbols <= BURST_BLOCK_SYMBOLS {
                    let size = count.source_symbols as usize;
                    small_sent[size] = small_sent[size].max(count.received);
                }
            }
        }
        for block in settled {
            let count = blocks.blocks.remove(&block).unwrap();
            blocks.settle(block);
            if count.sent.is_none() && !count.decoded {
                self.lost_objects += 1;
            }
            // What was sent: the count a cache-fed object carries; else
            // (the fast lane, cut-through: they say nothing of their
            // repair) the block's source symbols, which the edge sends
            // all of, against those received (teeperf2: this counted the
            // repair the client asked for as sent, and an edge sends at
            // most 64 symbols more than its parents' repair, so the
            // shortfall read as loss and held the request at its cap).
            let (sent, received) = match count.sent {
                Some(sent) if sent > 0 => (sent, count.received.min(sent)),
                Some(_) if count.source_symbols <= BURST_BLOCK_SYMBOLS => {
                    let sent = small_sent[count.source_symbols as usize].max(count.source_symbols);
                    (sent, count.received.min(sent))
                }
                // Decoded, its sent count not on the wire: its sources.
                Some(_) => (
                    count.source_symbols,
                    count.received_sources.min(count.source_symbols),
                ),
                // Never decoded: a part lost, its repair beaten (a burst on
                // a lane with no NACK). It counts as sent with the repair
                // asked, as before: its loss must raise the request.
                None => {
                    let expected =
                        count.source_symbols + policy.repair_symbols(count.source_symbols);
                    (expected, count.received.min(expected))
                }
            };
            // What a small block lost, as one burst of the lane's.
            if count.source_symbols <= BURST_BLOCK_SYMBOLS && received < sent {
                blocks.burst_lost += u64::from(sent - received);
                blocks.burst_blocks += 1;
            }
            blocks.window_received += u64::from(received);
            blocks.window_sent += u64::from(sent);
            self.sent_datagrams += u64::from(sent);
            self.lost_datagrams += u64::from(sent - received);
        }
        // The compact lane's parts and window repair.
        let (received, sent) = self.compact.take_counts(leg, now);
        let blocks = &mut self.legs[leg.index()];
        blocks.window_received += received;
        blocks.window_sent += sent;
        self.sent_datagrams += sent;
        self.lost_datagrams += sent - received;
        if blocks.window_sent == 0 {
            return None;
        }
        let loss = 1.0 - blocks.window_received as f64 / blocks.window_sent as f64;
        blocks.window_received = 0;
        blocks.window_sent = 0;
        Some(loss)
    }
}

/// What a fast-lane block carried besides its part.
#[derive(Debug, Clone, Copy)]
struct FastObject {
    epoch: u64,
    envelope_bytes: usize,
}

/// The object of a decoded block: a part object the edge encoded, a
/// cache-mesh chunk frame (cut-through), or a canonical media-object
/// envelope (the fast lane).
fn decode_any_object(
    bytes: Vec<u8>,
) -> Result<(PartObject, Lane, Option<FastObject>), ObjectError> {
    if bytes.starts_with(OBJECT_MAGIC) {
        return PartObject::decode(Bytes::from(bytes)).map(|object| (object, Lane::Cache, None));
    }
    if bytes.starts_with(&media_object::WIRE_MAGIC) {
        let (object, fast) = fast_object(Bytes::from(bytes))?;
        return Ok((object, Lane::Fast, Some(fast)));
    }
    cut_through_object(&bytes)
        .map(|object| (object, Lane::CutThrough, None))
        .ok_or(ObjectError(
            "not a part object, a chunk frame or an envelope",
        ))
}

/// The part of a canonical envelope: the slot that every node's commit
/// stores for it (the same function), then the LL-HLS part bytes of that
/// slot (the same function as the edge's part responses).
fn fast_object(envelope: Bytes) -> Result<(PartObject, FastObject), ObjectError> {
    let envelope_bytes = envelope.len();
    let part = crate::canonical_slot::canonical_part_from_envelope(envelope)
        .map_err(|error| ObjectError(error.reason()))?;
    let (media, _init) =
        slot_media(&part.slot, part.stream_id).ok_or(ObjectError("unreadable canonical slot"))?;
    let key = part.object.key();
    Ok((
        PartObject {
            kind: ObjectKind::Part,
            datagrams: 0,
            stream_id: part.stream_id,
            part: key.object(),
            available_unix_us: 0,
            published_unix_us: crate::canonical_slot::object_published_unix_us(&part.object)
                .unwrap_or(0),
            generation: 0,
            payload: media,
        },
        FastObject {
            epoch: key.epoch(),
            envelope_bytes,
        },
    ))
}

/// Client symbol size of a cut-through block: the largest divisor of the
/// mesh symbol size that fits `max`, so that each mesh source symbol is
/// forwarded at once as a whole number of client symbols. `None` when no
/// divisor of at least 256 bytes fits.
pub fn cut_through_symbol_size(mesh_symbol_size: u16, max: u16) -> Option<u16> {
    let mesh = u32::from(mesh_symbol_size);
    if mesh <= u32::from(max) {
        return Some(mesh_symbol_size);
    }
    (1..=mesh)
        .filter(|parts| mesh % parts == 0)
        .map(|parts| mesh / parts)
        .find(|size| *size <= u32::from(max))
        .filter(|size| *size >= 256)
        .map(|size| size as u16)
}

/// One client source datagram of a cut-through block: source symbol `esi`
/// of a block of `transfer_length` bytes in symbols of `symbol_size`. `data`
/// is the symbol's bytes, padded with zeros to the symbol size as RaptorQ
/// pads the end of a block.
pub fn source_datagram(
    block_id: u32,
    transfer_length: u32,
    packet_sequence: u32,
    symbol_size: u16,
    esi: u32,
    data: &[u8],
) -> Option<Vec<u8>> {
    let source_symbols = u16::try_from(transfer_length.div_ceil(u32::from(symbol_size))).ok()?;
    let mut payload = Vec::with_capacity(4 + usize::from(symbol_size));
    payload.push(0);
    payload.extend_from_slice(&esi.to_be_bytes()[1..]);
    payload.extend_from_slice(&data[..data.len().min(usize::from(symbol_size))]);
    payload.resize(4 + usize::from(symbol_size), 0);
    let header = DatagramFecHeader::raptorq(
        block_id,
        transfer_length,
        packet_sequence,
        source_symbols,
        symbol_size,
        &payload,
    )
    .ok()?;
    let mut datagram = vec![0_u8; raptorq_datagram_fec::HEADER_LEN];
    header.encode(&mut datagram).ok()?;
    datagram.extend_from_slice(&payload);
    Some(datagram)
}

/// Encode a whole block exactly as a cut-through block is cut: `frame` in
/// symbols of `symbol_size`, under `block_id`, with `repair` repair symbols.
/// Its source datagrams carry the same symbols as [`source_datagram`].
pub fn encode_block(
    frame: &[u8],
    block_id: u32,
    symbol_size: u16,
    repair: u32,
) -> Result<Vec<Vec<u8>>, raptorq_datagram_fec::DatagramFecError> {
    let sources = frame.len().div_ceil(usize::from(symbol_size)).max(1);
    DatagramFecEncoder::new()
        .with_symbol_size(symbol_size)
        .with_source_symbols(u16::try_from(sources).unwrap_or(u16::MAX))
        .with_initial_block_id(block_id)
        .encode_object_with_repair_symbols(frame, repair)
}

/// Whether a datagram carries a source symbol: the RaptorQ encoding symbol
/// id (the last three bytes of the payload id after the header) is below
/// the number of source symbols.
fn is_source_symbol(datagram: &[u8], source_symbols: u16) -> bool {
    let header_len = raptorq_datagram_fec::HEADER_LEN;
    match datagram.get(header_len..header_len + 4) {
        Some(id) => {
            let esi = u32::from_be_bytes([0, id[1], id[2], id[3]]);
            esi < u32::from(source_symbols)
        }
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_datagrams_round_trip() {
        for control in [
            Control::Subscribe {
                stream_id: 3001,
                from_part: Some(42),
                repair: RepairPolicy::default(),
                token: Some(0xdead_beef_0123_4567),
                fast_lane: false,
                compact: None,
                others: Vec::new(),
                resume: false,
            },
            Control::Subscribe {
                stream_id: 1,
                from_part: None,
                repair: RepairPolicy {
                    permille: 500,
                    min_symbols: 4,
                    loss_ppm: 52_000,
                },
                token: None,
                fast_lane: false,
                compact: None,
                others: Vec::new(),
                resume: false,
            },
            Control::Subscribe {
                stream_id: 4001,
                from_part: Some(7),
                repair: RepairPolicy::default(),
                token: Some(3),
                fast_lane: true,
                compact: Some(CompactPlan::CLEAN),
                others: Vec::new(),
                resume: false,
            },
            Control::Subscribe {
                stream_id: 4001,
                from_part: None,
                repair: RepairPolicy::default(),
                token: None,
                fast_lane: false,
                compact: Some(CompactPlan {
                    copies: 1,
                    window: 16,
                    window_repair: 2,
                    short_header: true,
                }),
                others: Vec::new(),
                resume: false,
            },
            Control::Nack {
                stream_id: 4001,
                token: 0xfeed,
                parts: vec![12, 13, 900_000_000_001],
            },
            Control::Unsubscribe {
                stream_id: 9,
                token: 7,
            },
            Control::Token {
                stream_id: 9,
                token: u64::MAX,
            },
            Control::Subscribed {
                stream_id: 9,
                next_part: 77,
                compact: false,
                waiting: false,
                restarted: false,
                session: None,
                upstream_late: false,
            },
            Control::Subscribed {
                stream_id: 9,
                next_part: 78,
                compact: true,
                waiting: false,
                restarted: false,
                session: None,
                upstream_late: false,
            },
            Control::Waiting {
                stream_id: 9,
                next_part: 78,
                head: None,
            },
            Control::Waiting {
                stream_id: 9,
                next_part: 78,
                head: Some(1_233),
            },
            Control::Refused {
                stream_id: 9,
                reason: "no-playlist-slot".into(),
                cause: None,
            },
            Control::Move {
                stream_id: 9,
                reason: "draining".into(),
            },
        ] {
            assert_eq!(Control::decode(&control.encode()), Some(control));
        }
        assert_eq!(Control::decode(b"WAVEY-DAW-SUBSCRIBE/2 5"), None);
        assert_eq!(Control::decode(b"NTU/1 SUB 5 - 1"), None);
        assert_eq!(Control::decode(b"NTU/1 SUB 5 - 1 2 3 - x"), None);
        // A NACK names at least one part and at most MAX_NACK_PARTS.
        assert_eq!(Control::decode(b"NTU/1 NACK 5 00ff"), None);
        let many: String = (0..=MAX_NACK_PARTS)
            .map(|part| format!(" {part}"))
            .collect();
        assert_eq!(
            Control::decode(format!("NTU/1 NACK 5 00ff{many}").as_bytes()),
            None
        );
        // An OK from an edge without the compact lane parses as before.
        assert_eq!(
            Control::decode(b"NTU/1 OK 5 9"),
            Some(Control::Subscribed {
                stream_id: 5,
                next_part: 9,
                compact: false,
                waiting: false,
                restarted: false,
                session: None,
                upstream_late: false,
            })
        );
        // The compact word comes after F1, once.
        assert_eq!(
            Control::decode(b"NTU/1 SUB 5 - 0 1 0 00ff C0.32.1 F1"),
            None
        );
        assert_eq!(
            Control::decode(b"NTU/1 SUB 5 - 0 1 0 00ff C0.32.1 C0.32.1"),
            None
        );
    }

    /// Wave 9 B: the assignment over UDP, padded so that the answer is never
    /// longer than the request.
    #[test]
    fn assignment_datagrams_round_trip_and_the_request_is_padded() {
        let request = Control::Assign {
            stream_id: 3001,
            nonce: 0x0123_4567_89ab_cdef,
            session: "bench-uc-0".into(),
            skip: vec!["lon-edge-1".into(), "lon-edge-2".into()],
            current: vec!["lon-edge-3".into()],
            paths: 1,
            spare: false,
            hold: Vec::new(),
            spare_held: None,
            place_at: None,
            token: None,
            refused: Vec::new(),
        };
        let bytes = request.encode();
        assert_eq!(bytes.len(), ASSIGN_REQUEST_BYTES);
        assert_eq!(Control::decode(&bytes), Some(request));
        let bare = Control::Assign {
            stream_id: 1,
            nonce: 9,
            session: "s".into(),
            skip: Vec::new(),
            current: Vec::new(),
            paths: 1,
            spare: false,
            hold: Vec::new(),
            spare_held: None,
            place_at: None,
            token: None,
            refused: Vec::new(),
        };
        assert_eq!(Control::decode(&bare.encode()), Some(bare));
        // The fields of a request for two legs and a spare come out of its
        // padding: the request is as long as before.
        let two_paths = Control::Assign {
            stream_id: 3001,
            nonce: 0x0123_4567_89ab_cdef,
            session: "bench-uc-0".into(),
            skip: vec!["lon-edge-1".into()],
            current: Vec::new(),
            paths: 2,
            spare: true,
            hold: vec!["lon-edge-2".into()],
            spare_held: None,
            place_at: None,
            token: None,
            refused: Vec::new(),
        };
        let bytes = two_paths.encode();
        assert_eq!(bytes.len(), ASSIGN_REQUEST_BYTES);
        assert_eq!(bytes.last(), Some(&b'.'));
        assert_eq!(Control::decode(&bytes), Some(two_paths));
        // The confirmation (wave 9 review): the node's token, the cache
        // taken, no padding.
        let confirm = Control::Assign {
            stream_id: 3001,
            nonce: 9,
            session: "bench-uc-0".into(),
            skip: vec!["lon-edge-1".into()],
            current: vec!["lon-edge-3".into()],
            paths: 1,
            spare: false,
            hold: Vec::new(),
            spare_held: None,
            place_at: None,
            token: Some(0xfeed_0000_0000_0001),
            refused: Vec::new(),
        };
        let bytes = confirm.encode();
        assert!(bytes.len() < 128, "{}", bytes.len());
        assert_eq!(Control::decode(&bytes), Some(confirm));
        // The confirmation of a listener on two edges names both.
        let confirm = Control::Assign {
            stream_id: 3001,
            nonce: 9,
            session: "bench-uc-0".into(),
            skip: vec!["lon-edge-1".into()],
            current: vec!["lon-edge-3".into(), "lon-edge-4".into()],
            paths: 1,
            spare: false,
            hold: Vec::new(),
            spare_held: None,
            place_at: None,
            token: Some(0xfeed_0000_0000_0001),
            refused: Vec::new(),
        };
        let bytes = confirm.encode();
        assert!(bytes.len() < 128, "{}", bytes.len());
        assert_eq!(Control::decode(&bytes), Some(confirm));
        assert_eq!(Control::decode(b"NTU/1 ASSIGN 5 09 s - - t=zz"), None);
        let cache = |node: &str, failover| AssignedCache {
            node_id: node.into(),
            playback_base_url: format!("https://{node}.example:19444/live"),
            failover,
        };
        for answer in [
            Control::Assigned {
                stream_id: 3001,
                nonce: 9,
                port: Some(19_446),
                caches: vec![
                    AssignedCache {
                        node_id: "lon-edge-1".into(),
                        playback_base_url: "https://10.90.0.21:19444/live".into(),
                        failover: false,
                    },
                    AssignedCache {
                        node_id: "new-dist-a".into(),
                        playback_base_url: "https://10.90.2.11:19444".into(),
                        failover: true,
                    },
                ],
                paths: 1,
                spare: false,
                why: None,
            },
            Control::Assigned {
                stream_id: 3001,
                nonce: 9,
                port: None,
                caches: Vec::new(),
                paths: 1,
                spare: false,
                why: None,
            },
            Control::Assigned {
                stream_id: 3001,
                nonce: 9,
                port: Some(19_446),
                caches: vec![
                    cache("lon-edge-1", false),
                    cache("lon-edge-2", false),
                    cache("lon-edge-3", false),
                    cache("lon-edge-4", false),
                    cache("new-dist-a", true),
                ],
                paths: 2,
                spare: true,
                why: None,
            },
        ] {
            assert!(answer.encode().len() < ASSIGN_REQUEST_BYTES);
            assert_eq!(Control::decode(&answer.encode()), Some(answer));
        }
        assert_eq!(Control::decode(b"NTU/1 ASSIGNED 5 09 - a|b"), None);
        assert_eq!(Control::decode(b"NTU/1 ASSIGNED 5 09 - a|b|2"), None);
        assert_eq!(Control::decode(b"NTU/1 ASSIGN 5 09 s -"), None);
    }

    fn text(control: &Control) -> String {
        String::from_utf8(control.encode()).unwrap()
    }

    /// An `ASSIGN` as its fields are after the session, the skip list and
    /// the current list; `token` makes it a confirmation.
    fn assign(
        skip: &[&str],
        current: &[&str],
        paths: u8,
        spare: bool,
        hold: &[&str],
        token: Option<u64>,
    ) -> Control {
        let owned = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
        Control::Assign {
            stream_id: 3001,
            nonce: 9,
            session: "s-1".into(),
            skip: owned(skip),
            current: owned(current),
            paths,
            spare,
            hold: owned(hold),
            spare_held: None,
            place_at: None,
            token,
            refused: Vec::new(),
        }
    }

    /// The legs wanted, the spare and the legs kept of an `ASSIGN`: written
    /// as `p=`, `s=1` and `h=` before the token or the padding, and only
    /// when they are not the default.
    #[test]
    fn assign_with_paths_spare_and_hold_round_trips() {
        const HEAD: &str = "NTU/1 ASSIGN 3001 0000000000000009 s-1";
        // A join: two legs and a spare.
        let join = assign(&[], &[], 2, true, &[], None);
        let sent = text(&join);
        assert!(
            sent.starts_with(&format!("{HEAD} - - p=2 s=1 ...")),
            "{sent}"
        );
        assert_eq!(sent.len(), ASSIGN_REQUEST_BYTES);
        assert_eq!(Control::decode(sent.as_bytes()), Some(join));
        // A leg is replaced beside the one that is kept: one leg (the
        // default, not written), the edge left in `skip`, the other in `h=`.
        let replace = assign(&["lon-edge-1"], &[], 1, false, &["lon-edge-2"], None);
        let sent = text(&replace);
        assert!(
            sent.starts_with(&format!("{HEAD} lon-edge-1 - h=lon-edge-2 ...")),
            "{sent}"
        );
        assert_eq!(Control::decode(sent.as_bytes()), Some(replace));
        // Only a spare is missing: no leg is asked for.
        let spare = assign(&[], &[], 0, true, &["lon-edge-1", "lon-edge-2"], None);
        let sent = text(&spare);
        assert!(
            sent.starts_with(&format!("{HEAD} - - p=0 s=1 h=lon-edge-1,lon-edge-2 ...")),
            "{sent}"
        );
        assert_eq!(Control::decode(sent.as_bytes()), Some(spare));
        // The confirmation names every leg held after the change.
        let confirm = assign(
            &["lon-edge-1"],
            &["lon-edge-2", "lon-edge-3"],
            1,
            false,
            &[],
            Some(0xfeed),
        );
        assert_eq!(
            text(&confirm),
            format!("{HEAD} lon-edge-1 lon-edge-2,lon-edge-3 t=000000000000feed")
        );
        assert_eq!(Control::decode(&confirm.encode()), Some(confirm));
        // The fields are read in any order, with the padding or without.
        let all = assign(&[], &["a", "b"], 2, true, &["c"], Some(0xff));
        assert_eq!(
            text(&all),
            format!("{HEAD} - a,b p=2 s=1 h=c t=00000000000000ff")
        );
        for sent in [
            format!("{HEAD} - a,b t=00ff h=c s=1 p=2"),
            format!("{HEAD} - a,b h=c .... t=00ff p=2 s=1"),
        ] {
            assert_eq!(
                Control::decode(sent.as_bytes()),
                Some(all.clone()),
                "{sent}"
            );
        }
        // Absent, and written out at their defaults: one leg, no spare,
        // nothing held.
        let plain = assign(&[], &[], 1, false, &[], None);
        assert!(text(&plain).starts_with(&format!("{HEAD} - - ...")));
        for sent in [format!("{HEAD} - -"), format!("{HEAD} - - p=1 s=0 h=-")] {
            assert_eq!(
                Control::decode(sent.as_bytes()),
                Some(plain.clone()),
                "{sent}"
            );
        }
        // More legs than a build gives are asked of it as the most it
        // gives, and never written.
        assert_eq!(
            Control::decode(format!("{HEAD} - - p=3").as_bytes()),
            Some(assign(&[], &[], MAX_PATHS, false, &[], None))
        );
        assert!(text(&assign(&[], &[], 9, false, &[], None)).contains(" p=2 "));
        // A name is one word of its list.
        assert!(text(&assign(&[], &[], 1, false, &["a,b", "c d"], None)).contains(" h=a-b,c-d "));
        // A field of the verb that is malformed or given twice refuses the
        // datagram, as does a second padding or any other word.
        for tail in [
            "p=",
            "p=x",
            "p=-1",
            "p=256",
            "s=",
            "s=2",
            "s=yes",
            "t=",
            "t=zz",
            "p=1 p=2",
            "s=1 s=1",
            "h=a h=b",
            "t=01 t=01",
            ".... ....",
            "x",
            "p",
            "P=2",
        ] {
            let sent = format!("{HEAD} - - {tail}");
            assert_eq!(Control::decode(sent.as_bytes()), None, "{sent}");
        }
    }

    /// The legs granted and the spare of an `ASSIGNED`: `p=` and `s=1` after
    /// the caches, only when they are not the default.
    #[test]
    fn assigned_with_paths_and_spare_round_trips() {
        const HEAD: &str = "NTU/1 ASSIGNED 3001 0000000000000009 19446";
        let cache = |node: &str, failover| AssignedCache {
            node_id: node.into(),
            playback_base_url: format!("https://{node}:19444"),
            failover,
        };
        let answer = |caches: Vec<AssignedCache>, paths, spare| Control::Assigned {
            stream_id: 3001,
            nonce: 9,
            port: Some(19_446),
            caches,
            paths,
            spare,
            why: None,
        };
        const LEG_A: &str = "lon-edge-1|https://lon-edge-1:19444|0";
        const LEG_B: &str = "lon-edge-2|https://lon-edge-2:19444|0";
        const SPARE: &str = "lon-edge-3|https://lon-edge-3:19444|0";
        const FAILOVER: &str = "new-dist-a|https://new-dist-a:19444|1";
        // Two legs, the spare, then the failover entry as before.
        let two = answer(
            vec![
                cache("lon-edge-1", false),
                cache("lon-edge-2", false),
                cache("lon-edge-3", false),
                cache("new-dist-a", true),
            ],
            2,
            true,
        );
        assert_eq!(
            text(&two),
            format!("{HEAD} {LEG_A} {LEG_B} {SPARE} {FAILOVER} p=2 s=1")
        );
        assert_eq!(Control::decode(&two.encode()), Some(two.clone()));
        assert_eq!(
            Control::decode(
                format!("{HEAD} {LEG_A} {LEG_B} {SPARE} {FAILOVER} s=1 p=2").as_bytes()
            ),
            Some(two)
        );
        // No leg granted, only the spare.
        let spare = answer(vec![cache("lon-edge-3", false)], 0, true);
        assert_eq!(text(&spare), format!("{HEAD} {SPARE} p=0 s=1"));
        assert_eq!(Control::decode(&spare.encode()), Some(spare));
        // One leg and no spare is the default: the answer of before, and
        // what an answer without the words means.
        let one = answer(
            vec![cache("lon-edge-1", false), cache("new-dist-a", true)],
            1,
            false,
        );
        assert_eq!(text(&one), format!("{HEAD} {LEG_A} {FAILOVER}"));
        for sent in [
            format!("{HEAD} {LEG_A} {FAILOVER}"),
            format!("{HEAD} {LEG_A} {FAILOVER} p=1 s=0"),
        ] {
            assert_eq!(
                Control::decode(sent.as_bytes()),
                Some(one.clone()),
                "{sent}"
            );
        }
        // No cache to give, and that said in so many words.
        assert_eq!(
            Control::decode(format!("{HEAD} p=0").as_bytes()),
            Some(answer(Vec::new(), 0, false))
        );
        // A node whose name has the form of a field would end the list of
        // caches: it is never written so.
        let odd = answer(vec![cache("p=1", false)], 1, false);
        assert_eq!(text(&odd), format!("{HEAD} p-1|https://p=1:19444|0"));
        // A cache after a field, a malformed field and one given twice
        // refuse the datagram.
        for tail in [
            format!("p=1 {LEG_A}"),
            format!("{LEG_A} p=x"),
            format!("{LEG_A} p="),
            format!("{LEG_A} p=256"),
            format!("{LEG_A} s=2"),
            format!("{LEG_A} p=1 p=1"),
            format!("{LEG_A} s=0 s=1"),
        ] {
            let sent = format!("{HEAD} {tail}");
            assert_eq!(Control::decode(sent.as_bytes()), None, "{sent}");
        }
    }

    /// B Y2 (the lead's decision): an answer that grants fewer legs than
    /// asked says why (`why=`), after `p=` and `s=`; a reason this build
    /// does not know reads as none, and a reason given twice refuses it.
    #[test]
    fn a_short_grant_says_why() {
        const HEAD: &str = "NTU/1 ASSIGNED 3001 0000000000000009 19446";
        const LEG: &str = "lon-edge-1|https://lon-edge-1:19444|0";
        const SPARE: &str = "lon-edge-2|https://lon-edge-2:19444|0";
        let cache = |node: &str| AssignedCache {
            node_id: node.into(),
            playback_base_url: format!("https://{node}:19444"),
            failover: false,
        };
        for why in [ShortGrant::OneEdge, ShortGrant::Bitrate, ShortGrant::Gate] {
            let answer = Control::Assigned {
                stream_id: 3001,
                nonce: 9,
                port: Some(19_446),
                caches: vec![cache("lon-edge-1"), cache("lon-edge-2")],
                paths: 1,
                spare: true,
                why: Some(why),
            };
            assert_eq!(
                text(&answer),
                format!("{HEAD} {LEG} {SPARE} s=1 why={}", why.word())
            );
            assert_eq!(Control::decode(&answer.encode()), Some(answer));
            assert_eq!(ShortGrant::from_word(why.word()), Some(why));
        }
        let unknown = format!("{HEAD} {LEG} why=later-reason");
        assert!(matches!(
            Control::decode(unknown.as_bytes()),
            Some(Control::Assigned {
                why: None,
                paths: 1,
                ..
            })
        ));
        let twice = format!("{HEAD} {LEG} why=gate why=gate");
        assert_eq!(Control::decode(twice.as_bytes()), None);
    }

    /// `o=`, the listener's other legs, and `r=1` on a `SUB`: after the
    /// words of the lanes, only when there is something to say.
    #[test]
    fn sub_with_others_round_trips() {
        let sub = |token: Option<u64>, lanes: bool, others: &[&str], resume| Control::Subscribe {
            stream_id: 3001,
            from_part: token.map(|_| 100),
            repair: RepairPolicy::default(),
            token,
            fast_lane: lanes,
            compact: lanes.then_some(CompactPlan::CLEAN),
            others: others.iter().map(|node| (*node).to_owned()).collect(),
            resume,
        };
        const HEAD: &str = "NTU/1 SUB 3001 100 0 1 0 00000000000000aa";
        // A redundant leg names the legs that deliver beside it, on every
        // SUB.
        let leg = sub(Some(0xaa), true, &["lon-edge-2"], false);
        assert_eq!(text(&leg), format!("{HEAD} F1 C0.32.1 o=lon-edge-2"));
        assert_eq!(Control::decode(&leg.encode()), Some(leg));
        let third = sub(Some(0xaa), true, &["lon-edge-2", "lon-edge-3"], false);
        assert_eq!(
            text(&third),
            format!("{HEAD} F1 C0.32.1 o=lon-edge-2,lon-edge-3")
        );
        assert_eq!(Control::decode(&third.encode()), Some(third.clone()));
        // A client of neither lane.
        let plain = sub(Some(0xaa), false, &["lon-edge-2"], false);
        assert_eq!(text(&plain), format!("{HEAD} o=lon-edge-2"));
        assert_eq!(Control::decode(&plain.encode()), Some(plain));
        // The first request of a leg, without a token and padded.
        let first = sub(None, true, &["lon-edge-2"], false);
        assert_eq!(
            text(&first),
            format!(
                "NTU/1 SUB 3001 - 0 1 0 - {} F1 C0.32.1 o=lon-edge-2",
                ".".repeat(48)
            )
        );
        assert_eq!(Control::decode(&first.encode()), Some(first));
        // Every leg went silent: send again from the part, and no other leg
        // delivers.
        let resume = sub(Some(0xaa), true, &[], true);
        assert_eq!(text(&resume), format!("{HEAD} F1 C0.32.1 r=1"));
        assert_eq!(Control::decode(&resume.encode()), Some(resume));
        let both = sub(Some(0xaa), true, &["lon-edge-2"], true);
        assert_eq!(text(&both), format!("{HEAD} F1 C0.32.1 o=lon-edge-2 r=1"));
        assert_eq!(Control::decode(&both.encode()), Some(both.clone()));
        assert_eq!(
            Control::decode(format!("{HEAD} F1 C0.32.1 r=1 o=lon-edge-2").as_bytes()),
            Some(both)
        );
        // A leg with no other is the SUB of before; no other leg and no
        // resume may also be said in so many words.
        let lone = sub(Some(0xaa), true, &[], false);
        assert_eq!(text(&lone), format!("{HEAD} F1 C0.32.1"));
        for sent in [
            format!("{HEAD} F1 C0.32.1"),
            format!("{HEAD} F1 C0.32.1 o= r=0"),
        ] {
            assert_eq!(
                Control::decode(sent.as_bytes()),
                Some(lone.clone()),
                "{sent}"
            );
        }
        // No more than MAX_OTHER_LEGS, written or read.
        let many = sub(
            Some(0xaa),
            true,
            &["lon-edge-2", "lon-edge-3", "lon-edge-4"],
            false,
        );
        assert_eq!(text(&many), text(&third));
        assert_eq!(
            Control::decode(
                format!("{HEAD} F1 C0.32.1 o=lon-edge-2,lon-edge-3,lon-edge-4").as_bytes()
            ),
            Some(third)
        );
        // The fields come after the words of the lanes, each once and well
        // formed.
        for tail in [
            "o=lon-edge-2 F1",
            "o=lon-edge-2 C0.32.1",
            "o=lon-edge-2 o=lon-edge-3",
            "r=1 r=1",
            "r=",
            "r=2",
            "o=lon-edge-2 lon-edge-3",
        ] {
            let sent = format!("{HEAD} {tail}");
            assert_eq!(Control::decode(sent.as_bytes()), None, "{sent}");
        }
    }

    /// The rule that lets two builds talk for the length of a roll: a
    /// `key=value` word that a build does not know, at the end of any
    /// datagram, is skipped.
    #[test]
    fn unknown_trailing_words_are_skipped_on_every_verb() {
        let leg = Control::Subscribe {
            stream_id: 3001,
            from_part: Some(42),
            repair: RepairPolicy::default(),
            token: Some(0xaa),
            fast_lane: true,
            compact: Some(CompactPlan::CLEAN),
            others: vec!["lon-edge-2".into()],
            resume: true,
        };
        let request = assign(&["lon-edge-1"], &[], 2, true, &["lon-edge-2"], None);
        let controls = [
            leg.clone(),
            // A first request: padded, with neither lane.
            Control::Subscribe {
                stream_id: 3001,
                from_part: None,
                repair: RepairPolicy::default(),
                token: None,
                fast_lane: false,
                compact: None,
                others: Vec::new(),
                resume: false,
            },
            Control::Unsubscribe {
                stream_id: 9,
                token: 7,
            },
            Control::Nack {
                stream_id: 9,
                token: 7,
                parts: vec![12, 13],
            },
            Control::Token {
                stream_id: 9,
                token: 7,
            },
            Control::Subscribed {
                stream_id: 9,
                next_part: 77,
                compact: true,
                waiting: false,
                restarted: false,
                session: None,
                upstream_late: false,
            },
            Control::Subscribed {
                stream_id: 9,
                next_part: 77,
                compact: false,
                waiting: false,
                restarted: false,
                session: None,
                upstream_late: false,
            },
            Control::Waiting {
                stream_id: 9,
                next_part: 78,
                head: Some(77),
            },
            Control::Refused {
                stream_id: 9,
                reason: "edge-busy".into(),
                cause: None,
            },
            Control::Move {
                stream_id: 9,
                reason: "rebalance".into(),
            },
            // A request, padded, and a confirmation.
            request.clone(),
            assign(
                &[],
                &["lon-edge-2", "lon-edge-3"],
                1,
                false,
                &[],
                Some(0xfeed),
            ),
            Control::Assigned {
                stream_id: 9,
                nonce: 9,
                port: Some(19_446),
                caches: vec![AssignedCache {
                    node_id: "lon-edge-1".into(),
                    playback_base_url: "https://10.90.0.21:19444/live?a=b".into(),
                    failover: false,
                }],
                paths: 2,
                spare: true,
                why: None,
            },
            Control::Assigned {
                stream_id: 9,
                nonce: 9,
                port: None,
                caches: Vec::new(),
                paths: 1,
                spare: false,
                why: None,
            },
        ];
        let with = |control: &Control, tail: &str| {
            Control::decode(format!("{} {tail}", text(control)).as_bytes())
        };
        for control in &controls {
            // One field, several, an empty value, a value with any graphic
            // character, the longest key.
            for tail in ["z=1", "zz=1 future=a,b|c=d", "k=", "abcdefgh=-"] {
                assert_eq!(
                    with(control, tail).as_ref(),
                    Some(control),
                    "{control:?} {tail}"
                );
            }
            // Not of the form (a key of nine letters, a capital, a digit, no
            // key, no `=`), alone or after a field: refused as before.
            for tail in ["abcdefghi=1", "K=1", "k2=1", "=1", "x", "z=1 x"] {
                assert_eq!(with(control, tail), None, "{control:?} {tail}");
            }
        }
        // A field ends a list that runs to the end of its datagram: what
        // follows it is no part and no cache.
        assert_eq!(Control::decode(b"NTU/1 NACK 9 07 12 z=1 13"), None);
        assert_eq!(Control::decode(b"NTU/1 NACK 9 07 z=1"), None);
        assert_eq!(
            Control::decode(b"NTU/1 ASSIGNED 9 09 - a|b|0 z=1 c|d|0"),
            None
        );
        // A datagram that gives no reason: the field is no reason.
        assert_eq!(
            Control::decode(b"NTU/1 MOVE 9 z=1"),
            Some(Control::Move {
                stream_id: 9,
                reason: "move".into(),
            })
        );
        assert_eq!(
            Control::decode(b"NTU/1 REFUSED 9 z=1 y=2"),
            Some(Control::Refused {
                stream_id: 9,
                reason: "refused".into(),
                cause: None,
            })
        );
        // rm/place3: a refusal's cause, and an older client's reading.
        let busy = Control::Refused {
            stream_id: 9,
            reason: "edge-busy".into(),
            cause: Some("heavy-cpu".into()),
        };
        assert_eq!(busy.encode(), b"NTU/1 REFUSED 9 edge-busy c=heavy-cpu".to_vec());
        assert_eq!(Control::decode(&busy.encode()), Some(busy));
        // A reason with `=` is sent as a reason, never as a field.
        let odd = Control::Move {
            stream_id: 9,
            reason: "a=b".into(),
        };
        assert_eq!(text(&odd), "NTU/1 MOVE 9 a-b");
        assert_eq!(
            Control::decode(&odd.encode()),
            Some(Control::Move {
                stream_id: 9,
                reason: "a-b".into(),
            })
        );
        // A field of another verb is one more unknown word.
        assert_eq!(
            Control::decode(b"NTU/1 OK 9 77 C o=lon-edge-2 p=2 t=zz"),
            Some(Control::Subscribed {
                stream_id: 9,
                next_part: 77,
                compact: true,
                waiting: false,
                restarted: false,
                session: None,
                upstream_late: false,
            })
        );
        // An unknown field stands among the known ones.
        assert_eq!(
            Control::decode(b"NTU/1 SUB 3001 42 0 1 0 00aa F1 C0.32.1 z=1 o=lon-edge-2 y=2 r=1"),
            Some(leg)
        );
        // The padding of an ASSIGN may come after a field of a later build.
        assert_eq!(
            Control::decode(b"NTU/1 ASSIGN 3001 09 s-1 lon-edge-1 - p=2 s=1 h=lon-edge-2 z=1 ...."),
            Some(request)
        );
    }

    #[test]
    fn the_raptorq_lane_keeps_the_repair_of_before_the_compact_lane() {
        let compact = RepairPolicy::base_for_lane(true, None, None);
        assert_eq!((compact.permille, compact.min_symbols), (0, 1));
        let raptorq = RepairPolicy::base_for_lane(false, None, None);
        assert_eq!((raptorq.permille, raptorq.min_symbols), (250, 3));
        // A one-symbol part on the RaptorQ lane: three repair symbols, as
        // in wave 4, whatever the measured loss adds.
        assert_eq!(raptorq.repair_symbols(1), 3);
        assert_eq!(compact.repair_symbols(1), 1);
        // What the user sets stands on either lane.
        let set = RepairPolicy::base_for_lane(false, Some(100), Some(2));
        assert_eq!((set.permille, set.min_symbols), (100, 2));
        let set = RepairPolicy::base_for_lane(true, Some(250), None);
        assert_eq!((set.permille, set.min_symbols), (250, 1));
    }

    #[test]
    fn a_sub_may_ask_for_the_fast_lane_and_an_old_one_still_parses() {
        for token in [None, Some(0xdead_beef_u64)] {
            for fast_lane in [false, true] {
                let control = Control::Subscribe {
                    stream_id: 4001,
                    from_part: Some(9),
                    repair: RepairPolicy::default(),
                    token,
                    fast_lane,
                    compact: None,
                    others: Vec::new(),
                    resume: false,
                };
                let encoded = control.encode();
                assert_eq!(encoded.ends_with(b" F1"), fast_lane);
                assert_eq!(Control::decode(&encoded), Some(control));
            }
        }
        // A request of a client from before the fast lane.
        let old = b"NTU/1 SUB 4001 12 250 3 0 00000000deadbeef";
        assert_eq!(
            Control::decode(old),
            Some(Control::Subscribe {
                stream_id: 4001,
                from_part: Some(12),
                repair: RepairPolicy {
                    permille: 250,
                    min_symbols: 3,
                    loss_ppm: 0
                },
                token: Some(0xdead_beef),
                fast_lane: false,
                compact: None,
                others: Vec::new(),
                resume: false,
            })
        );
        let first = format!("NTU/1 SUB 4001 - 250 3 0 - {}", ".".repeat(48));
        assert!(matches!(
            Control::decode(first.as_bytes()),
            Some(Control::Subscribe {
                token: None,
                fast_lane: false,
                ..
            })
        ));
        // Only F1, and only once, after the token.
        assert_eq!(Control::decode(b"NTU/1 SUB 4001 - 250 3 0 00ff F2"), None);
        assert_eq!(
            Control::decode(b"NTU/1 SUB 4001 - 250 3 0 00ff F1 F1"),
            None
        );
        // A first request that is padded still takes F1 after its padding.
        let first = format!("NTU/1 SUB 4001 - 250 3 0 - {} F1", ".".repeat(48));
        assert!(matches!(
            Control::decode(first.as_bytes()),
            Some(Control::Subscribe {
                fast_lane: true,
                ..
            })
        ));
    }

    /// A canonical opaque envelope of `part` in `epoch`, of `len` bytes.
    fn envelope(epoch: u64, part: u64, len: usize) -> Vec<u8> {
        let payload: Vec<u8> = (0..len).map(|i| (i as u64 * 13 + part) as u8).collect();
        let key = media_object::ObjectKey::for_payload(
            "default", "4001", "audio", epoch, 0, part, 1, &payload,
        )
        .unwrap();
        let object =
            media_object::MediaObject::builder(key, media_object::ObjectKind::Media, payload)
                .with_metadata("container", b"opaque".to_vec())
                .with_metadata("payload-format", b"opaque-part-v1".to_vec())
                .build()
                .unwrap();
        media_object::encode(&object).unwrap()
    }

    /// The fast-lane datagrams of an envelope, as a contributor encodes it
    /// (`symbol_size`, with `repair` repair symbols) and an edge rewraps it.
    fn fast_datagrams(envelope: &[u8], part: u64, symbol_size: u16, repair: u32) -> Vec<Vec<u8>> {
        let sources = envelope.len().div_ceil(usize::from(symbol_size)).max(1);
        DatagramFecEncoder::new()
            .with_symbol_size(symbol_size)
            .with_source_symbols(sources as u16)
            .with_initial_block_id(17)
            .encode_object_with_repair_symbols(envelope, repair)
            .unwrap()
            .iter()
            .map(|datagram| rewrap_fast_vec(datagram, part).unwrap())
            .collect()
    }

    #[test]
    fn a_rewrapped_datagram_keeps_everything_but_its_block_id() {
        let datagrams = DatagramFecEncoder::new()
            .with_symbol_size(100)
            .with_source_symbols(3)
            .with_initial_block_id(17)
            .encode_object_with_repair_symbols(&envelope(0, 5, 250), 2)
            .unwrap();
        for original in &datagrams {
            let fast = rewrap_fast_vec(original, 0x4000_0005).unwrap();
            let (a, b) = (
                DatagramFecHeader::decode(original).unwrap(),
                DatagramFecHeader::decode(&fast).unwrap(),
            );
            assert_eq!(b.block_id, fast_block_id(0x4000_0005));
            assert_eq!(b.block_id, 0xC000_0005);
            assert_eq!(block_space(b.block_id), FAST_SPACE);
            assert_eq!(
                (
                    a.transfer_length,
                    a.packet_sequence,
                    a.source_symbols,
                    a.symbol_size
                ),
                (
                    b.transfer_length,
                    b.packet_sequence,
                    b.source_symbols,
                    b.symbol_size
                )
            );
            // The CRC is right for the new block id.
            assert_eq!(b.payload(&fast).unwrap(), a.payload(original).unwrap());
            assert_eq!(fast[32..], original[32..]);
        }
        assert!(rewrap_fast_vec(b"too short", 1).is_none());
        let mut small = [0_u8; 8];
        assert!(rewrap_fast(&datagrams[0], 1, &mut small).is_none());
    }

    /// teeperf2 (cmpd9: every far 4K viewer read datagram_loss 0.30): a
    /// fast-lane client that asks for more repair than its edge sends (an
    /// edge tops up at most 64 symbols past its parents' repair) measures
    /// no loss when none is lost, and the loss of its sources when some are.
    #[test]
    fn a_fast_lane_block_s_loss_is_its_lost_sources_not_the_repair_it_asked_for() {
        let asked = RepairPolicy {
            loss_ppm: MAX_LOSS_PPM,
            ..RepairPolicy::default()
        };
        let mut receiver = ObjectReceiver::new();
        // 30 % asked of K = 20: 6 more; the edge sent 2.
        for part in 0..100_u64 {
            for datagram in fast_datagrams(&envelope(0, part, 2_000), part, 100, 2) {
                receiver.push(LegId::FIRST, &datagram);
            }
        }
        std::thread::sleep(LOSS_SETTLE);
        assert_eq!(receiver.take_loss(LegId::FIRST, asked), Some(0.0));
        assert_eq!(receiver.lost_datagrams, 0);
        // One source in ten lost (and repaired by the edge's 4 symbols): a
        // loss of a tenth.
        for part in 100..200_u64 {
            for (index, datagram) in fast_datagrams(&envelope(0, part, 2_000), part, 100, 4)
                .iter()
                .enumerate()
            {
                if index < 20 && index % 10 == 3 {
                    continue;
                }
                receiver.push(LegId::FIRST, datagram);
            }
        }
        std::thread::sleep(LOSS_SETTLE);
        let loss = receiver.take_loss(LegId::FIRST, asked).unwrap();
        assert!((0.09..0.11).contains(&loss), "{loss}");
        assert_eq!(receiver.lost_objects, 0);
    }

    #[test]
    fn an_init_block_never_prunes_an_in_flight_fast_lane_block() {
        // Part 500 rides the fast lane in 21 symbols; half of them are in
        // when the inits of a hundred later parts and the cache-fed parts
        // around it complete. Part 500 still decodes.
        let envelope = envelope(0, 500, 20_000);
        let fast = fast_datagrams(&envelope, 500, 1_000, 2);
        let mut receiver = ObjectReceiver::new();
        for datagram in &fast[..10] {
            assert!(receiver.push(LegId::FIRST, datagram).is_none());
        }
        for part in 501..600 {
            let init = PartObject {
                kind: ObjectKind::Init,
                ..object(part, 300)
            };
            assert!(
                encode_object(&init, DEFAULT_SYMBOL_SIZE, RepairPolicy::default())
                    .unwrap()
                    .iter()
                    .any(|datagram| receiver.push(LegId::FIRST, datagram).is_some())
            );
        }
        assert!(encode_object(
            &object(499, 900),
            DEFAULT_SYMBOL_SIZE,
            RepairPolicy::default()
        )
        .unwrap()
        .iter()
        .any(|datagram| receiver.push(LegId::FIRST, datagram).is_some()));
        let decoded = fast[10..]
            .iter()
            .find_map(|datagram| receiver.push(LegId::FIRST, datagram))
            .expect("the fast-lane block completes");
        assert_eq!(decoded.part, 500);
        assert_eq!(receiver.fast_parts, 1);
        assert_eq!(receiver.last_fast_envelope_bytes, Some(envelope.len()));
    }

    /// B X4 review: two legs see a new source epoch a moment apart. The
    /// first object of the new epoch starts one new flow; an object of the
    /// old epoch that the other leg decodes later is dropped, and the flow
    /// does not go back to it.
    #[test]
    fn a_late_object_of_the_old_epoch_on_another_leg_is_dropped() {
        let mut receiver = ObjectReceiver::new();
        let b = receiver.open_leg().expect("a second leg");
        let decode = |receiver: &mut ObjectReceiver, leg: LegId, epoch: u64, part: u64| {
            fast_datagrams(&envelope(epoch, part, 300), part, 400, 1)
                .iter()
                .find_map(|datagram| receiver.push(leg, datagram))
        };
        for part in 1_000..1_004 {
            assert_eq!(
                decode(&mut receiver, LegId::FIRST, 1, part).unwrap().part,
                part
            );
        }
        let flows = receiver.flows;
        // Leg A's edge has the new epoch, counting from 0.
        for part in 0..4 {
            assert_eq!(
                decode(&mut receiver, LegId::FIRST, 2, part).unwrap().part,
                part
            );
        }
        assert_eq!(receiver.flows, flows + 1);
        // Leg B's edge, a moment behind, still sends the old epoch.
        assert!(decode(&mut receiver, b, 1, 1_004).is_none());
        assert_eq!(receiver.stale_fast_objects, 1);
        assert_eq!(receiver.fast_epoch, Some(2));
        assert_eq!(receiver.fast_epoch_changes, 1);
        assert_eq!(receiver.flows, flows + 1, "no flow back to the old epoch");
        // Then B has the new epoch too: its parts are the new flow's, and
        // those A delivered already are not delivered again.
        assert!(decode(&mut receiver, b, 2, 3).is_none());
        assert_eq!(decode(&mut receiver, b, 2, 4).unwrap().part, 4);
        assert_eq!(receiver.flows, flows + 1);
    }

    #[test]
    fn an_epoch_reset_with_lower_part_numbers_decodes_after_a_new_flow() {
        let mut receiver = ObjectReceiver::new();
        let decode = |receiver: &mut ObjectReceiver, epoch: u64, part: u64| {
            fast_datagrams(&envelope(epoch, part, 300), part, 400, 1)
                .iter()
                .find_map(|datagram| receiver.push(LegId::FIRST, datagram))
        };
        for part in 1_000..1_010 {
            assert_eq!(decode(&mut receiver, 1, part).unwrap().part, part);
        }
        assert_eq!(receiver.fast_epoch, Some(1));
        let flows = receiver.flows;
        // The contributor restarts: epoch 2 counts its parts from 0.
        for part in 0..10 {
            let decoded = decode(&mut receiver, 2, part).expect("the new epoch's part decodes");
            assert_eq!(decoded.part, part);
        }
        assert_eq!(receiver.fast_epoch, Some(2));
        assert_eq!(receiver.fast_epoch_changes, 1);
        assert_eq!(
            receiver.flows,
            flows + 1,
            "the epoch change started a new flow"
        );
        // A late symbol of the part that showed the change does not decode
        // it again.
        let late = fast_datagrams(&envelope(2, 0, 300), 0, 400, 1);
        assert!(late
            .iter()
            .all(|datagram| receiver.push(LegId::FIRST, datagram).is_none()));
        assert_eq!(receiver.fast_parts, 20);
    }

    /// Stuck4k in the receiver: a 4K viewer (one leg, the RaptorQ lane)
    /// joins as a source session restarts. Its edge's `OK` names the
    /// previous session's last part (1233) or the new head (197); the
    /// previous session's part 1233 comes as a cache-fed object (its
    /// generation stamped from its own slot) or a fast-lane envelope of the
    /// old epoch; the new session's first parts come on the cache-fed lane
    /// or the fast lane. Every order of the `OK`, the stale part and the new
    /// session's first two parts is run: in each the receiver ends on the
    /// new session (every part from 197 on comes out once, nothing of the
    /// old session after it), and refuses at most the one stale object.
    #[test]
    fn a_4k_join_at_a_session_start_converges_whatever_the_order() {
        use crate::client_compact::generation_of_epoch;
        const OLD: u64 = 1_795_553_276_846_835;
        const NEW: u64 = 1_795_553_340_807_636;
        const OLD_LEN: usize = 2_400;
        const NEW_LEN: usize = 3_000;
        #[derive(Debug, Clone, Copy)]
        enum Step {
            Ok,
            Stale,
            New(u64),
        }
        fn orders(steps: &mut Vec<Step>, k: usize, out: &mut Vec<Vec<Step>>) {
            if k <= 1 {
                out.push(steps.clone());
                return;
            }
            for i in 0..k {
                orders(steps, k - 1, out);
                let j = if k % 2 == 0 { i } else { 0 };
                steps.swap(j, k - 1);
            }
        }
        let cached = |epoch: u64, part: u64, len: usize| {
            let object = PartObject {
                generation: generation_of_epoch(epoch),
                ..object(part, len)
            };
            encode_object(&object, DEFAULT_SYMBOL_SIZE, RepairPolicy::default()).unwrap()
        };
        let fast = |epoch: u64, part: u64, len: usize| {
            fast_datagrams(&envelope(epoch, part, len), part, DEFAULT_SYMBOL_SIZE, 1)
        };
        let mut runs = 0;
        for named in [1_233_u64, 197] {
            for stale_fast in [false, true] {
                for new_fast in [false, true] {
                    let mut steps = vec![Step::Ok, Step::Stale, Step::New(197), Step::New(198)];
                    let mut all = Vec::new();
                    orders(&mut steps, 4, &mut all);
                    for order in all {
                        runs += 1;
                        let name = format!("OK {named}, stale fast {stale_fast}, new fast {new_fast}, {order:?}");
                        let mut receiver = ObjectReceiver::new();
                        let mut out: Vec<(u64, usize)> = Vec::new();
                        let mut push = |receiver: &mut ObjectReceiver, datagrams: Vec<Vec<u8>>| {
                            for datagram in &datagrams {
                                for object in receiver.push_all(LegId::FIRST, datagram) {
                                    if object.kind == ObjectKind::Part {
                                        out.push((object.part, object.payload.len()));
                                    }
                                }
                            }
                        };
                        for step in &order {
                            match *step {
                                Step::Ok => {
                                    receiver.expect(LegId::FIRST, 1, named, false);
                                }
                                Step::Stale if stale_fast => push(&mut receiver, fast(OLD, 1_233, OLD_LEN)),
                                Step::Stale => push(&mut receiver, cached(OLD, 1_233, OLD_LEN)),
                                Step::New(part) if new_fast => push(&mut receiver, fast(NEW, part, NEW_LEN)),
                                Step::New(part) => push(&mut receiver, cached(NEW, part, NEW_LEN)),
                            }
                        }
                        // Then the stream: the cache-fed lane, and the fast
                        // lane too when it carries the new session.
                        for part in 199..260 {
                            if new_fast && part % 2 == 0 {
                                push(&mut receiver, fast(NEW, part, NEW_LEN));
                            }
                            push(&mut receiver, cached(NEW, part, NEW_LEN));
                        }
                        let first_new = out
                            .iter()
                            .position(|(part, _)| *part == 197 || *part == 198)
                            .unwrap_or_else(|| panic!("{name}: no new part: {out:?}"));
                        let after: Vec<(u64, usize)> = out[first_new..]
                            .iter()
                            .copied()
                            .filter(|(_, len)| *len == NEW_LEN)
                            .collect();
                        let parts: Vec<u64> = after.iter().map(|(part, _)| *part).collect();
                        let mut sorted = parts.clone();
                        sorted.sort_unstable();
                        sorted.dedup();
                        assert_eq!(sorted.len(), parts.len(), "{name}: a part came out twice: {out:?}");
                        assert_eq!(sorted, (197..260).collect::<Vec<_>>(), "{name}: {out:?}");
                        // Nothing of the old session once the tail runs.
                        let tail_from = out.iter().position(|(part, _)| *part == 199).unwrap();
                        assert!(
                            out[tail_from..].iter().all(|(_, len)| *len == NEW_LEN),
                            "{name}: {out:?}"
                        );
                        assert!(
                            receiver.raptorq_refused.stale_generation <= 1,
                            "{name}: {:?}",
                            receiver.raptorq_refused,
                        );
                        assert_eq!(receiver.raptorq_refused.before_start, 0, "{name}");
                    }
                }
            }
        }
        assert_eq!(runs, 8 * 24);
    }

    /// Stuck4k: once two parts of the new session have come, a late part of
    /// the previous session (a stale slot of the edge's cache) is refused and
    /// counted, and the session goes on; two in a row (an edge that sends
    /// the old session) take the session, and two of the new one take it
    /// back.
    #[test]
    fn a_late_part_of_the_previous_session_is_refused_and_counted() {
        use crate::client_compact::generation_of_epoch;
        let cached = |epoch: u64, part: u64| {
            let object = PartObject {
                generation: generation_of_epoch(epoch),
                ..object(part, 2_000)
            };
            encode_object(&object, DEFAULT_SYMBOL_SIZE, RepairPolicy::default()).unwrap()
        };
        let mut receiver = ObjectReceiver::new();
        let mut take = |receiver: &mut ObjectReceiver, epoch: u64, part: u64| {
            cached(epoch, part)
                .iter()
                .flat_map(|datagram| receiver.push_all(LegId::FIRST, datagram))
                .map(|object| object.part)
                .collect::<Vec<_>>()
        };
        assert_eq!(take(&mut receiver, 2, 10), vec![10]);
        assert_eq!(take(&mut receiver, 2, 11), vec![11]);
        assert!(take(&mut receiver, 1, 1_145).is_empty());
        assert_eq!(receiver.raptorq_refused.stale_generation, 1);
        assert_eq!(take(&mut receiver, 2, 12), vec![12]);
        let flows = receiver.flows;
        assert!(take(&mut receiver, 1, 1_146).is_empty());
        // The session that takes over comes whole: its refused part first.
        assert_eq!(take(&mut receiver, 1, 1_147), vec![1_146, 1_147]);
        assert_eq!(receiver.flows, flows + 1);
        assert_eq!(take(&mut receiver, 2, 13), vec![13]);
        assert_eq!(receiver.flows, flows + 2);
        assert_eq!(take(&mut receiver, 2, 14), vec![14]);
        assert_eq!(receiver.compact.generation(), Some(generation_of_epoch(2)));
    }

    #[test]
    fn a_token_answer_is_shorter_than_the_request() {
        let request = Control::Subscribe {
            stream_id: 1,
            from_part: None,
            repair: RepairPolicy::default(),
            token: None,
            fast_lane: true,
            compact: Some(CompactPlan::CLEAN),
            others: Vec::new(),
            resume: false,
        };
        let answer = Control::Token {
            stream_id: 1,
            token: u64::MAX,
        };
        assert!(answer.encode().len() <= request.encode().len());
        assert!(answer.encode().len() <= MIN_FIRST_REQUEST_BYTES);
        assert!(request.encode().len() >= MIN_FIRST_REQUEST_BYTES);
    }

    /// The probability that a part of `k` symbols with `r` repair symbols is
    /// lost at loss `p`, with the decode margin of `repair_for_loss`.
    fn part_loss(k: u32, r: u32, p: f64) -> f64 {
        let n = k + r;
        let margin = u32::from(k > 1);
        let mut delivered = 0.0;
        for lost in 0..=(r.saturating_sub(margin)) {
            let mut c = 1.0_f64;
            for i in 0..lost {
                c *= f64::from(n - i) / f64::from(i + 1);
            }
            delivered += c * p.powi(lost as i32) * (1.0 - p).powi((n - lost) as i32);
        }
        1.0 - delivered
    }

    #[test]
    fn repair_keeps_every_part_size_below_the_target() {
        for p in [0.001, 0.01, 0.05, 0.1] {
            for k in [1_u32, 2, 3, 10, 30, 60, 340] {
                let r = repair_for_loss(k, p);
                assert!(
                    part_loss(k, r, p) <= TARGET_PART_LOSS * 1.01,
                    "k {k} p {p} r {r}"
                );
                if r > u32::from(k > 1) {
                    assert!(
                        part_loss(k, r - 1, p) > TARGET_PART_LOSS,
                        "k {k} p {p}: {r} is not least"
                    );
                }
            }
        }
        // The planned loss of a 5 % path covers a part of 30 symbols, which
        // the earlier proportional rule did not.
        let policy = RepairPolicy::for_loss(0.05, RepairPolicy::default());
        assert!(part_loss(30, policy.repair_symbols(30), 0.05) <= TARGET_PART_LOSS);
        assert_eq!(
            RepairPolicy::for_loss(0.0, RepairPolicy::default()),
            RepairPolicy::default()
        );
    }

    #[test]
    fn a_small_part_is_sent_in_a_symbol_of_its_own_size() {
        assert_eq!(geometry(120, 1_200), (1, 120));
        assert_eq!(geometry(1_500, 1_200), (2, 750));
        assert_eq!(geometry(400_000, 1_200), (334, 1_198));
        assert_eq!(geometry(3, 1_200), (1, 16));
    }

    fn object(part: u64, len: usize) -> PartObject {
        PartObject {
            kind: ObjectKind::Part,
            datagrams: 0,
            stream_id: 1,
            part,
            available_unix_us: 7,
            published_unix_us: 5,
            generation: 0,
            payload: Bytes::from(
                (0..len)
                    .map(|i| (i * 31 + part as usize) as u8)
                    .collect::<Vec<_>>(),
            ),
        }
    }

    #[test]
    fn a_part_is_recovered_bit_for_bit_with_any_loss_within_its_repair() {
        // A 4K video part of 400 kB, and 5 ms audio parts of 80 and 1,440
        // bytes.
        for (part, len) in [(10_u64, 400_000_usize), (11, 80), (12, 1_440)] {
            let original = object(part, len);
            let datagrams =
                encode_object(&original, DEFAULT_SYMBOL_SIZE, RepairPolicy::default()).unwrap();
            let (sources, _) = geometry(OBJECT_HEADER_LEN + len, DEFAULT_SYMBOL_SIZE);
            let repair = datagrams.len() - sources as usize;
            assert_eq!(
                repair as u32,
                RepairPolicy::default().repair_symbols(sources)
            );
            // Lose one datagram fewer than there are repair symbols (a block
            // of more than one symbol is decoded with one to spare), spread
            // over the source symbols.
            let lose = repair - usize::from(sources > 1);
            let stride = (datagrams.len() / lose.max(1)).max(1);
            let mut receiver = ObjectReceiver::new();
            let mut decoded = None;
            for (index, datagram) in datagrams.iter().enumerate() {
                if index % stride == 0 && index / stride < lose {
                    continue;
                }
                if let Some(object) = receiver.push(LegId::FIRST, datagram) {
                    decoded = Some(object);
                }
            }
            let decoded = decoded.expect("object decoded");
            assert_eq!(decoded.datagrams as usize, datagrams.len());
            assert_eq!(
                PartObject {
                    datagrams: 0,
                    ..decoded
                },
                original
            );
        }
    }

    #[test]
    fn symbols_of_one_part_from_two_edges_never_make_a_wrong_object() {
        // Two edges stamp different availability times, so their symbols of
        // one part differ. A decoder fed both either decodes one of them or
        // rejects the result by its checksum; it never yields other bytes.
        let mut a = object(20, 6_000);
        a.available_unix_us = 1;
        let mut b = a.clone();
        b.available_unix_us = 2;
        let policy = RepairPolicy::default();
        let from_a = encode_object(&a, DEFAULT_SYMBOL_SIZE, policy).unwrap();
        let from_b = encode_object(&b, DEFAULT_SYMBOL_SIZE, policy).unwrap();
        let mut receiver = ObjectReceiver::new();
        let mut decoded = None;
        for (index, datagram) in from_a
            .iter()
            .take(3)
            .chain(from_b.iter().skip(3))
            .enumerate()
        {
            let _ = index;
            if let Some(object) = receiver.push(LegId::FIRST, datagram) {
                decoded = Some(object);
            }
        }
        if let Some(decoded) = decoded {
            assert_eq!(decoded.payload, a.payload);
        }
        // The second edge is another leg, with decoders of its own: it
        // decodes its part.
        let mut receiver = ObjectReceiver::new();
        for datagram in from_a.iter().take(3) {
            receiver.push(LegId::FIRST, datagram);
        }
        let second = receiver.open_leg().unwrap();
        let decoded = from_b
            .iter()
            .find_map(|datagram| receiver.push(second, datagram))
            .unwrap();
        assert_eq!(decoded.payload, b.payload);
        assert_eq!(decoded.available_unix_us, 2);
    }

    /// B X4: each leg decodes its own edge's symbols of a part: two edges'
    /// symbols never meet in one decoder, no new flow is needed for the
    /// second edge, and the part is delivered once.
    #[test]
    fn two_legs_blocks_of_one_part_use_two_decoders_and_deliver_once() {
        let mut a = object(20, 6_000);
        a.available_unix_us = 1;
        let mut b = a.clone();
        b.available_unix_us = 2;
        let policy = RepairPolicy::default();
        let from_a = encode_object(&a, DEFAULT_SYMBOL_SIZE, policy).unwrap();
        let from_b = encode_object(&b, DEFAULT_SYMBOL_SIZE, policy).unwrap();
        assert_eq!(from_a.len(), 7);
        let mut receiver = ObjectReceiver::new();
        let first = LegId::FIRST;
        let second = receiver.open_leg().unwrap();
        // Three of one edge's symbols and four of the other's would be
        // enough for one decoder; each leg alone has too few.
        for datagram in &from_a[..3] {
            assert!(receiver.push(first, datagram).is_none());
        }
        for datagram in &from_b[3..] {
            assert!(receiver.push(second, datagram).is_none());
        }
        let decoded = from_a[3..]
            .iter()
            .find_map(|datagram| receiver.push(first, datagram))
            .expect("the first leg decodes its edge's part");
        assert_eq!(decoded.payload, a.payload);
        assert_eq!(decoded.available_unix_us, 1);
        // The second leg completes its own block: a duplicate, not returned.
        assert!(from_b[..3]
            .iter()
            .all(|datagram| receiver.push(second, datagram).is_none()));
        assert_eq!(receiver.objects, 2);
        assert_eq!(receiver.duplicate_parts, 1);
        assert_eq!(receiver.errors, 0);
        assert_eq!(receiver.compact.leg_stats(first).parts_first, 1);
        assert_eq!(receiver.compact.leg_stats(second).parts_first, 0);
        assert_eq!(receiver.flows, 1);
    }

    #[test]
    fn a_receiver_measures_the_loss_of_its_path() {
        let mut receiver = ObjectReceiver::new();
        for part in 0..200_u64 {
            let datagrams = encode_object(
                &object(part, 3_000),
                DEFAULT_SYMBOL_SIZE,
                RepairPolicy::default(),
            )
            .unwrap();
            for (index, datagram) in datagrams.iter().enumerate() {
                // Every tenth datagram of the path is lost.
                if (part as usize * datagrams.len() + index) % 10 == 0 {
                    continue;
                }
                receiver.push(LegId::FIRST, datagram);
            }
        }
        std::thread::sleep(LOSS_SETTLE);
        let loss = receiver
            .take_loss(LegId::FIRST, RepairPolicy::default())
            .unwrap();
        assert!((0.08..0.12).contains(&loss), "{loss}");
        assert_eq!(receiver.objects, 200);
        // A late datagram of a counted block is not counted again.
        let late = encode_object(
            &object(0, 3_000),
            DEFAULT_SYMBOL_SIZE,
            RepairPolicy::default(),
        )
        .unwrap();
        receiver.push(LegId::FIRST, &late[0]);
        std::thread::sleep(LOSS_SETTLE);
        assert_eq!(
            receiver.take_loss(LegId::FIRST, RepairPolicy::default()),
            None
        );
        assert_eq!(receiver.lost_objects, 0);
    }

    /// A cache-mesh chunk frame as a parent sends it (playlists `MeshFrame`).
    fn chunk_frame(stream: u64, slot: u64, payload: &[u8]) -> Vec<u8> {
        let node = b"lon-dist-a";
        let mut frame = Vec::new();
        frame.extend_from_slice(b"PLMESH1\0");
        frame.push(2);
        frame.push(2);
        frame.extend_from_slice(&(node.len() as u16).to_be_bytes());
        frame.extend_from_slice(node);
        frame.extend_from_slice(&stream.to_be_bytes());
        frame.extend_from_slice(&slot.to_be_bytes());
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(payload);
        frame
    }

    fn fmp4_slot_payload(init: &[u8], media: &[u8]) -> Vec<u8> {
        let mut slot = b"AVFMP4S1".to_vec();
        slot.extend_from_slice(&(init.len() as u32).to_be_bytes());
        slot.extend_from_slice(&(media.len() as u32).to_be_bytes());
        slot.extend_from_slice(init);
        slot.extend_from_slice(media);
        slot
    }

    #[test]
    fn the_symbols_cut_from_a_frame_are_the_symbols_the_encoder_makes() {
        let frame = chunk_frame(1, 9, &vec![7_u8; 50_000]);
        for size in [900_u16, 1_000, 1_200] {
            let encoded = encode_block(&frame, 33, size, 4).unwrap();
            let sources = frame.len().div_ceil(usize::from(size));
            for esi in 0..sources {
                let start = esi * usize::from(size);
                let end = (start + usize::from(size)).min(frame.len());
                let cut = source_datagram(
                    33,
                    frame.len() as u32,
                    0,
                    size,
                    esi as u32,
                    &frame[start..end],
                )
                .unwrap();
                assert_eq!(
                    cut[HEADER_LEN_FOR_TESTS..],
                    encoded[esi][HEADER_LEN_FOR_TESTS..],
                    "esi {esi}"
                );
            }
        }
        assert_eq!(cut_through_symbol_size(16_000, 1_200), Some(1_000));
        assert_eq!(cut_through_symbol_size(900, 1_200), Some(900));
        assert_eq!(cut_through_symbol_size(1_801, 1_200), None);
    }

    #[test]
    fn a_cut_through_part_decodes_to_its_ll_hls_bytes_with_loss() {
        // A 4K part in 16 kB mesh symbols, cut into 1,000-byte client
        // symbols as they arrive; a fifth of them lost; the edge's repair
        // after the block decodes completes it.
        let media: Vec<u8> = (0..400_000_u32).map(|i| (i * 7) as u8).collect();
        let frame = chunk_frame(1, 812, &fmp4_slot_payload(b"ftyp-moov", &media));
        let mesh_symbol = 16_000_usize;
        let client = cut_through_symbol_size(mesh_symbol as u16, 1_200).unwrap();
        let block = cut_through_block_id(812);
        let mut receiver = ObjectReceiver::new();
        let mut sent = 0_u32;
        let mut decoded = None;
        for mesh_esi in 0..frame.len().div_ceil(mesh_symbol) {
            let start = mesh_esi * mesh_symbol;
            let symbol = &frame[start..(start + mesh_symbol).min(frame.len())];
            for (index, piece) in symbol.chunks(usize::from(client)).enumerate() {
                let esi = (mesh_esi * mesh_symbol / usize::from(client) + index) as u32;
                let datagram =
                    source_datagram(block, frame.len() as u32, sent, client, esi, piece).unwrap();
                sent += 1;
                if sent % 5 == 0 {
                    continue;
                }
                decoded = decoded.or(receiver.push(LegId::FIRST, &datagram));
            }
        }
        assert!(
            decoded.is_none(),
            "a fifth of the source symbols is missing"
        );
        let sources = frame.len().div_ceil(usize::from(client)) as u32;
        let repair = RepairPolicy::for_loss(0.2, RepairPolicy::default()).repair_symbols(sources);
        let encoded = encode_block(&frame, block, client, repair).unwrap();
        for datagram in &encoded[sources as usize..] {
            decoded = decoded.or(receiver.push(LegId::FIRST, datagram));
        }
        let decoded = decoded.expect("the repair completes the block");
        assert_eq!(decoded.part, 812);
        assert_eq!(decoded.stream_id, 1);
        assert_eq!(decoded.payload.as_ref(), media.as_slice());
    }

    #[test]
    fn slot_media_reads_every_slot_form() {
        let fmp4 = Bytes::from(fmp4_slot_payload(b"init", b"media"));
        assert_eq!(
            slot_media(&fmp4, 1),
            Some((
                Bytes::from_static(b"media"),
                Some(Bytes::from_static(b"init"))
            ))
        );
        let ts = Bytes::from_static(b"\x47raw-ts");
        assert_eq!(slot_media(&ts, 1), Some((ts.clone(), None)));
    }

    #[test]
    fn a_block_of_another_space_does_not_make_the_client_forget_a_cut_through_block() {
        // Part 500 is being cut through (high block ids are far above it);
        // an init (block 0x8000_0000 | 501) and a part sent whole
        // (0x4000_0000 | 499) complete meanwhile. Part 500 still decodes.
        let frame = chunk_frame(1, 500, &fmp4_slot_payload(b"", &vec![9_u8; 20_000]));
        let cut = encode_block(&frame, cut_through_block_id(500), 1_000, 4).unwrap();
        let mut receiver = ObjectReceiver::new();
        for datagram in &cut[..10] {
            assert!(receiver.push(LegId::FIRST, datagram).is_none());
        }
        let init = PartObject {
            kind: ObjectKind::Init,
            ..object(501, 900)
        };
        assert!(
            encode_object(&init, DEFAULT_SYMBOL_SIZE, RepairPolicy::default())
                .unwrap()
                .iter()
                .any(|datagram| receiver.push(LegId::FIRST, datagram).is_some())
        );
        assert!(encode_object(
            &object(499, 900),
            DEFAULT_SYMBOL_SIZE,
            RepairPolicy::default()
        )
        .unwrap()
        .iter()
        .any(|datagram| receiver.push(LegId::FIRST, datagram).is_some()));
        let decoded = cut[10..]
            .iter()
            .find_map(|datagram| receiver.push(LegId::FIRST, datagram));
        assert_eq!(decoded.expect("the cut-through block completes").part, 500);
    }

    const HEADER_LEN_FOR_TESTS: usize = raptorq_datagram_fec::HEADER_LEN;

    #[test]
    fn init_and_part_objects_do_not_share_a_block() {
        assert_ne!(block_id(ObjectKind::Init, 5), block_id(ObjectKind::Part, 5));
        assert_eq!(block_id(ObjectKind::Gap, 5), block_id(ObjectKind::Part, 5));
        assert_ne!(block_id(ObjectKind::Part, 5), cut_through_block_id(5));
    }
}
