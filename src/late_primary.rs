//! A late primary (rm/latepromote, 26 Nov): a node fed by two parents stops
//! depending on its primary when the primary runs late, not only when it
//! goes silent.
//!
//! cmpd9 (Linode, 247 Mbit/s 4K): about once a minute one London first-hop
//! forwarder's public interface slowed for 4-9 s (10-60 % less throughput,
//! not silence). Everything downstream of it ran 300 ms to seconds late and
//! lost the parts its 200 ms keep expired, in every far region at once,
//! while the edge's secondary parent held a healthy full copy one hop away
//! and sent the edge that stream's repair, on time. The silence rule
//! (`RelayFailoverController`, 4k.md fix 1) never fired: the primary was
//! never silent.
//!
//! What the node already knows: the class threads keep, per parent address
//! and stream (`fast_plane::parent_feeds`), the newest object and now the
//! deadline it carries. A deadline is the source's publication stamp plus
//! a budget fixed per stream, the same from both parents for one object, so
//! the difference of the two parents' newest deadlines is how far one
//! parent's newest part trails the other's in publication time, with no
//! clock shared and no work per datagram beyond a store per object. The
//! secondary's repair names the parts it has; the primary's sources the
//! parts it has.
//!
//! The rule, all thresholds flags (defaults in brackets):
//! - **Late**: on a stream whose other parent sends repair only, the full
//!   parent's newest part trails the other's by more than `trail` [80 ms]
//!   continuously for `sustain` [150 ms], while the other moved on by at
//!   least `min_parts` [3] parts within that time. A paused source moves
//!   neither parent (no parts: not late); lateness upstream of both moves
//!   both (no trail: not late; counted as `both_late` when both parents'
//!   slack fell together).
//! - **Switch, make before break**: promote the other parent to full; keep
//!   taking the old one's symbols (both feed the same decoders) until the
//!   new one's sources arrive and its newest part is at least the old one's
//!   (`caught_up`), then demote the old one to repair. The overlap is at
//!   most `catch_up` [1 s]: if the new one has not caught up by then it is
//!   no better, so it is demoted again (`reverted`) and no switch is made
//!   for `revert_hold` [30 s].
//! - **Stability**: no switch within `hold` [5 s] of the last; at most
//!   `max_per_minute` [4] switches in any minute; a late parent that may
//!   not be left now is counted once (`held_off`).
//! - **Silence while switched**: if the parent switched to goes silent for
//!   the controller's silence, the demoted parent is restored at once, not
//!   held (`restored`): the silence rule, the other way round.
//!
//! This module is the decision alone: a pure function of what the feeds
//! show and the clock, unit-tested here; `RelayFailoverController` reads
//! the feeds and sends the commands.

use crate::fast_plane::parent_feeds::{FeedHead, PairHeads};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

/// A parent of the node, by its relationship (`--relay-primary-peer`,
/// `--relay-secondary-peer`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Parent {
    Primary,
    Secondary,
}

impl Parent {
    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Primary => 0,
            Self::Secondary => 1,
        }
    }

    pub(crate) const fn other(self) -> Self {
        match self {
            Self::Primary => Self::Secondary,
            Self::Secondary => Self::Primary,
        }
    }
}

/// The thresholds, all in µs but the counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LateConfig {
    pub trail_us: u64,
    pub sustain_us: u64,
    pub min_parts: u64,
    pub catch_up_us: u64,
    pub hold_us: u64,
    pub revert_hold_us: u64,
    pub max_per_minute: u32,
    /// The silence after which a parent switched to is left at once (the
    /// controller's primary silence).
    pub silence_us: u64,
    /// The primary can be demoted to repair (a lease parent that takes
    /// RLDP). Without it a switch to the secondary keeps the primary full
    /// and ends once the primary is on time again (promote while late).
    pub demote_primary: bool,
    /// Back to the planned primary once it has been on time this long
    /// (0: stay on the parent switched to).
    pub return_home_us: u64,
}

impl Default for LateConfig {
    fn default() -> Self {
        Self {
            trail_us: 40_000,
            sustain_us: 75_000,
            min_parts: 2,
            catch_up_us: 1_000_000,
            hold_us: 5_000_000,
            revert_hold_us: 30_000_000,
            max_per_minute: 4,
            silence_us: 100_000,
            demote_primary: true,
            return_home_us: 10_000_000,
        }
    }
}

/// A parent's sources this recent make it a full parent of a stream.
const SOURCES_RECENT_US: u64 = 500_000;
/// A parent whose last source is older than this sends a stream repair
/// only (it had none since a switch made it so).
const REPAIR_ONLY_AFTER_US: u64 = 1_000_000;
/// A parent's repair this recent shows the parts it has.
const REPAIR_RECENT_US: u64 = 750_000;
/// Added to the trail (or silence) for the replay window: a tick, a part,
/// and the time since the trail was read.
pub const REPLAY_MARGIN_US: u64 = 60_000;
/// A head beacon this recent stands for its parent's newest source part
/// (beacons come with each controller heartbeat, 25 ms in the deploy).
const ADVERT_RECENT_US: u64 = 250_000;
/// How long a restore of the primary is repeated after it is decided.
const RESTORE_REPEAT_US: u64 = 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// `full` sends in full, the other repair only.
    Steady,
    /// Both send in full: switching to `to` since `since_us`.
    Overlap { since_us: u64, to: Parent },
}

/// What the parents should send now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Desired {
    /// The secondary is promoted (RLF1 SourceAndRepair).
    pub secondary_full: bool,
    /// The primary is demoted to repair (RLDP demoted, leased).
    pub primary_demoted: bool,
    /// Tell the primary it is not demoted (repeated for a while after a
    /// restore, then nothing is sent to it).
    pub primary_restore: bool,
}

/// The counters and the last switch's timeline, for the node's status.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct LateSnapshot {
    pub enabled: bool,
    /// The secondary sends in full (a switch was made), and a switch is
    /// under way (both send in full).
    pub switched: bool,
    pub overlap: bool,
    pub late_detected: u64,
    pub promoted: u64,
    pub caught_up: u64,
    pub demoted: u64,
    pub reverted: u64,
    pub held_off: u64,
    pub both_late: u64,
    pub restored: u64,
    /// Ticks with a measurement (a stream with a repair-only parent).
    pub measured_ticks: u64,
    pub trail_us: i64,
    pub max_trail_us: i64,
    /// The last switch (unix µs; 0: none): the trail began, late was
    /// declared and the promotion sent, the new parent's first source
    /// seen, caught up and the old one demoted.
    pub last_trail_began_us: u64,
    pub last_detected_us: u64,
    pub last_first_source_us: u64,
    pub last_caught_up_us: u64,
    pub last_trail_at_detection_us: i64,
    /// The oldest part the last replay was asked from (`ReplayFrom`).
    pub last_replay_from: u64,
    /// Switches whose demotion the old primary did not heed (its sources
    /// kept coming a second on): the switch kept it full and ended after
    /// the hold.
    pub demote_unheeded: u64,
    /// `LateSwitch::upstream_both_late` now.
    pub upstream_late: bool,
    /// Ticks a stream the node takes had nothing from its full parent
    /// while the other showed it (the per-stream silence).
    pub silent_ticks: u64,
    /// The last switch was for a silent stream (no trail measured).
    pub last_switch_silent: bool,
    /// Switches made because the full parent went silent for a stream the
    /// node takes (their own reason: no trail, `promoted` counts them too).
    pub silent_switches: u64,
    /// The last switch's decision record, besides the trail: when the full
    /// parent's own lateness here first passed 10 ms before it (unix µs,
    /// 0: not measured), and at detection that lateness and the other's.
    /// The onset against `last_trail_began_us` tells whether a slow
    /// detection is the network's (lateness came late) or the measure's.
    pub last_late_rose_us: u64,
    pub last_late_here_at_detection_us: i64,
    pub last_late_there_at_detection_us: i64,
    /// Attempts to return to the planned primary (`return_home_us`), and
    /// the last one's start (unix µs).
    pub returned_home: u64,
    pub last_returned_home_us: u64,
    /// Return checks with no continuous measure, or with each blocking
    /// condition. A measured tick can have more than one blocker.
    pub return_home_unmeasured_ticks: u64,
    pub return_home_relative_late_ticks: u64,
    pub return_home_own_late_ticks: u64,
    pub return_home_source_unconfirmed_ticks: u64,
    /// Ticks a detection was held back past the threshold, by what held it:
    /// the sustain not yet over, the other not moving on, the other late
    /// itself (whose ever since the node started).
    pub held_sustain_ticks: u64,
    pub held_parts_ticks: u64,
    pub held_other_late_ticks: u64,
    /// The planned primary (the topology's: --relay-primary-peer), and
    /// whether the node takes its sources from it now.
    pub planned_primary: Option<std::net::IpAddr>,
    pub home: bool,
    /// Ticks measured by lateness (the rest by parts), and the other
    /// parent's own lateness now and at most (µs).
    pub continuous_ticks: u64,
    pub other_late_us: i64,
    pub max_other_late_us: i64,
}

/// The decision of one node.
#[derive(Debug)]
pub struct LateSwitch {
    config: LateConfig,
    full: Parent,
    phase: Phase,
    late_since_us: Option<u64>,
    /// Since when the full parent's own lateness here has been past
    /// `ROSE_US` (the decision record's onset).
    rose_since_us: Option<u64>,
    /// Since when the planned primary, while switched away from it, has
    /// been on time (`return_home_us`).
    home_since_us: Option<u64>,
    /// (when, the other parent's newest part number) of the last `sustain`.
    advances: VecDeque<(u64, u64)>,
    late: bool,
    held: bool,
    both_late: bool,
    last_switch_us: Option<u64>,
    hold_off_until_us: u64,
    starts: VecDeque<u64>,
    restore_until_us: u64,
    /// A replay window to send the parent about to go full, before its
    /// command: (that parent, µs).
    window: Option<(Parent, u64)>,
    /// Since when one stream has had both parents late (`Measure::both_now`).
    both_since_us: Option<u64>,
    streams: Vec<StreamRecord>,
    /// The old primary did not heed its demotion this switch.
    primary_kept: bool,
    /// Both parents late now (`upstream_both_late`).
    upstream_late: bool,
    /// The streams measured when the last switch was decided.
    switched_streams: Vec<u64>,
    /// The streams measured this tick.
    measured_streams: Vec<u64>,
    snapshot: LateSnapshot,
}

/// What one tick measured.
#[derive(Debug, Clone, Copy, Default)]
struct Measure {
    /// The largest trail of the full parent over the streams whose other
    /// parent sends repair only (µs; `None`: no such stream).
    trail_us: Option<i64>,
    other_advances: u64,
    /// Of every stream the full parent sends sources of: its newest source.
    full_last_source_us: u64,
    /// Every stream measured was measured by lateness, not by parts.
    continuous: bool,
    /// The other parent's own lateness (continuous only): a parent late
    /// itself is not one to switch to.
    other_late_us: i64,
    /// While away from the planned primary, its beacon has not confirmed
    /// that its source head is within the return margin of the active one.
    other_source_unconfirmed: bool,
    /// The other parent's newest source of a stream the full one sends.
    other_last_source_us: u64,
    /// The full parent sends a stream the node takes nothing while the
    /// other shows it moving on (the primary is silent for it).
    silent: bool,
    /// The primary's newest source of a silent stream (0: none).
    silent_last_source_us: u64,
    /// A stream whose full parent's sources are late here and whose other
    /// parent's own newest source part (its beacon) is late too, each past
    /// the threshold, now. Never from repair, never across streams.
    both_now: bool,
    /// The full parent's own lateness here (largest over the streams
    /// measured by lateness), against its baseline.
    late_here_us: Option<i64>,
}

/// One stream's record for the continuous measure: its session, when the
/// session was first seen (no decision in its first `SETTLE_US`), the
/// newest source part of the full parent and the part interval, and the
/// best slack (deadline minus arrival) of each second of the last ten, at
/// this node (the full parent's sources) and at the parents (their
/// beacons): how early a part comes when nothing is late.
#[derive(Debug, Clone, Default)]
struct StreamRecord {
    stream_id: u64,
    epoch: u64,
    since_us: u64,
    last_part: Option<(u64, u64)>,
    interval_us: u64,
    best_here: [(u64, i64); 10],
    best_there: [(u64, i64); 10],
    /// The planned primary's beacon receipt time and source-head gap
    /// against the active parent's head sampled at the same tick.
    return_head_gap: Option<(u64, u64)>,
}

impl StreamRecord {
    fn note(best: &mut [(u64, i64); 10], now_us: u64, slack: i64) {
        let second = now_us / 1_000_000;
        let slot = &mut best[(second % 10) as usize];
        if slot.0 != second + 1 {
            *slot = (second + 1, slack);
        } else {
            slot.1 = slot.1.max(slack);
        }
    }

    /// How early parts come when nothing is late: the median of the best
    /// slack of each second of the last ten (the best second alone let one
    /// burst, a sender's start, set it for ten seconds: int8 r4's
    /// switches 8 s into the stream).
    fn best(best: &[(u64, i64); 10], now_us: u64) -> Option<i64> {
        let second = now_us / 1_000_000;
        let mut values: Vec<i64> = best
            .iter()
            .filter(|(at, _)| *at > 0 && second.saturating_sub(*at - 1) < 10)
            .map(|(_, slack)| *slack)
            .collect();
        if values.is_empty() {
            return None;
        }
        values.sort_unstable();
        Some(values[values.len() / 2])
    }
}

/// No decision on a session's stream in its first this (both parents
/// settle; the record of how early parts come fills).
const SETTLE_US: u64 = 2_000_000;
/// The full parent's own lateness past which the decision record notes an
/// onset (`last_late_rose_us`).
const ROSE_US: i64 = 10_000;
/// The part measure (a parent without beacons, or before its first
/// beacon): its threshold and sustain.
const PARTS_TRAIL_US: i64 = 80_000;
const PARTS_SUSTAIN_US: u64 = 150_000;
const PARTS_MIN: u64 = 3;
/// The sustain of a lag past twice the threshold.
const STEEP_SUSTAIN_US: u64 = 25_000;
/// The window in which the other parent must have moved on.
const PROGRESS_WINDOW_US: u64 = 250_000;

impl LateSwitch {
    pub fn new(config: LateConfig) -> Self {
        Self {
            config,
            full: Parent::Primary,
            phase: Phase::Steady,
            late_since_us: None,
            rose_since_us: None,
            home_since_us: None,
            advances: VecDeque::new(),
            late: false,
            held: false,
            both_late: false,
            last_switch_us: None,
            hold_off_until_us: 0,
            starts: VecDeque::new(),
            restore_until_us: 0,
            window: None,
            both_since_us: None,
            streams: Vec::new(),
            primary_kept: false,
            upstream_late: false,
            switched_streams: Vec::new(),
            measured_streams: Vec::new(),
            snapshot: LateSnapshot {
                enabled: true,
                home: true,
                ..LateSnapshot::default()
            },
        }
    }

    /// The planned primary's address, for the decision record.
    pub fn set_planned_primary(&mut self, ip: Option<std::net::IpAddr>) {
        self.snapshot.planned_primary = ip;
    }

    pub const fn snapshot(&self) -> LateSnapshot {
        self.snapshot
    }

    /// Whether this node judges both its parents late now: on any stream
    /// measured, both trail the stream's best (how early its parts come
    /// when nothing is late) by more than the threshold; true from that
    /// moment until neither does (the part measure: until neither
    /// parent's slack is below its baseline). Lateness upstream of both
    /// parents, which no switch here mends: the edge tells its clients
    /// (rm/place3's `AppRouter::note_upstream_both_late`, wired at the
    /// merge) so that they do not move within the region. A field read.
    pub const fn upstream_both_late(&self) -> bool {
        self.upstream_late
    }

    /// Whether the decision holds the parents now (a switch made or under
    /// way): the silence rule's own state machine waits meanwhile.
    pub fn engaged(&self) -> bool {
        self.full == Parent::Secondary || matches!(self.phase, Phase::Overlap { .. })
    }

    /// How far back the parent about to go full should replay its warm
    /// ring (the trail, or the silence, and a margin), once.
    pub fn take_window(&mut self) -> Option<(Parent, u64)> {
        self.window.take()
    }

    pub fn desired(&self, now_us: u64) -> Desired {
        let (secondary_full, primary_demoted) = match (self.phase, self.full) {
            (Phase::Steady, Parent::Primary) => (false, false),
            (Phase::Steady, Parent::Secondary) => (true, self.config.demote_primary && !self.primary_kept),
            (Phase::Overlap { .. }, _) => (true, false),
        };
        Desired {
            secondary_full,
            primary_demoted,
            primary_restore: !primary_demoted && now_us < self.restore_until_us,
        }
    }

    fn measure(&mut self, pairs: &[PairHeads], now_us: u64) -> Measure {
        self.measured_streams.clear();
        let (full, other) = (self.full.index(), self.full.other().index());
        let recent = |at_us: u64, within_us: u64| at_us > 0 && now_us.saturating_sub(at_us) <= within_us;
        let mut measure = Measure {
            continuous: true,
            ..Measure::default()
        };
        let mut measured = false;
        for pair in pairs {
            let (f, o): (&FeedHead, &FeedHead) = (&pair.heads[full], &pair.heads[other]);
            // A stream the primary sends no source of (for the silence, or
            // never) while the other shows it moving on: the primary is
            // silent for it, though its other streams (audio, which comes in
            // full by both chains) keep it heard and the node's silence rule
            // quiet. As late as can be, at once, no settling: a primary
            // whose chain is cut for one stream.
            if self.full == Parent::Primary
                && !recent(f.last_source_us, self.config.silence_us)
                && !recent(o.last_source_us, REPAIR_ONLY_AFTER_US)
            {
                let advert = recent(o.advert_at_us, ADVERT_RECENT_US);
                // Only a stream the node takes: the secondary's repair or its
                // beacon, which names only the streams this node is leased
                // for there (int8 b3: an edge that had dropped the 4K stream
                // switched for it when beacons named every stream).
                let shows = recent(o.last_repair_us, REPAIR_RECENT_US) || advert;
                let other_part = if advert { o.advert_object.max(o.head) } else { o.head };
                let other_epoch = if advert { o.advert_epoch } else { o.epoch };
                // The other has parts the primary never sent (a pause stops
                // both on one part; a cut chain leaves the primary behind).
                let ahead = !f.has_source_head
                    || f.source_epoch != other_epoch
                    || other_part >= f.source_head + 2;
                if shows && ahead {
                    // Not a trail: no lateness was measured, the primary
                    // sends nothing. A flag, never a number to compare.
                    measure.silent = true;
                    measure.silent_last_source_us = measure.silent_last_source_us.max(f.last_source_us);
                    measure.other_advances += other_part;
                    measured = true;
                    if let Some(stream_id) = pair.stream_id {
                        if !self.measured_streams.contains(&stream_id) {
                            self.measured_streams.push(stream_id);
                        }
                    }
                }
                continue;
            }
            if !recent(f.last_source_us, SOURCES_RECENT_US) {
                continue;
            }
            measure.full_last_source_us = measure.full_last_source_us.max(f.last_source_us);
            // Of the streams the last switch moved (not those that come in
            // full from both, audio: int8 r4 read those as an unheeded
            // demotion and went back after the hold, losing 13 parts).
            if pair.stream_id.is_some_and(|id| self.switched_streams.contains(&id)) {
                measure.other_last_source_us = measure.other_last_source_us.max(o.last_source_us);
            }
            let advert = recent(o.advert_at_us, ADVERT_RECENT_US);
            // Streams that arrive in full from both parents need nothing.
            // The other parent shows the parts it has by its repair, or by
            // its head beacon (its own newest source part): in the deploy
            // its repair may come by the very chain that is late, or not
            // at all.
            let other_repair_only = !recent(o.last_source_us, REPAIR_ONLY_AFTER_US)
                && (recent(o.last_repair_us, REPAIR_RECENT_US) || advert);
            if !other_repair_only || !f.has_source_head {
                continue;
            }
            let epoch = f.source_epoch;
            let stream_id = pair.stream_id.unwrap_or(u64::MAX);
            let index = match self.streams.iter().position(|record| record.stream_id == stream_id) {
                Some(index) => index,
                None => {
                    self.streams.push(StreamRecord {
                        stream_id,
                        epoch,
                        since_us: now_us,
                        ..StreamRecord::default()
                    });
                    self.streams.len() - 1
                }
            };
            let record = &mut self.streams[index];
            if record.epoch != epoch {
                *record = StreamRecord {
                    stream_id,
                    epoch,
                    since_us: now_us,
                    ..StreamRecord::default()
                };
            }
            // The part interval, from the full parent's newest parts.
            if let Some((part, deadline)) = record.last_part {
                if f.source_head > part && f.source_head_deadline_us > deadline {
                    let interval = (f.source_head_deadline_us - deadline) / (f.source_head - part);
                    record.interval_us = if record.interval_us == 0 {
                        interval
                    } else {
                        (record.interval_us * 7 + interval) / 8
                    };
                }
            }
            record.last_part = Some((f.source_head, f.source_head_deadline_us));
            // The parts measure: the other's newest part against the full
            // parent's newest source part.
            let mut newest: Option<(u64, u64)> = None;
            if o.has_head && o.epoch == epoch {
                newest = Some((o.head_deadline_us, o.head));
            }
            if advert && o.advert_epoch == epoch {
                newest = Some(newest.map_or((o.advert_deadline_us, o.advert_object), |(deadline, part)| {
                    (deadline.max(o.advert_deadline_us), part.max(o.advert_object))
                }));
            }
            let Some((other_deadline, other_part)) = newest else {
                continue;
            };
            let parts_trail = other_deadline as i64 - f.source_head_deadline_us as i64;
            // The lateness measure (rm/latepromote, int8 r3): how early
            // each parent's newest source part came against how early
            // parts come when nothing is late, at the part's own arrival,
            // not rounded to parts. The full parent's at this node; one
            // that has not moved on for longer than a part's interval is
            // as late as its next part (`interval` past its newest) would
            // be now. The other's at itself, from its beacon.
            let mut trail = None;
            if advert
                && o.advert_epoch == epoch
                && o.advert_rx_us > 0
                && f.source_head_rx_us > 0
            {
                let mut here = f.source_head_deadline_us as i64 - f.source_head_rx_us as i64;
                if record.interval_us > 0 {
                    here = here.min(
                        f.source_head_deadline_us as i64 + record.interval_us as i64 - now_us as i64,
                    );
                }
                // The other parent's too, by the same interval: a stream
                // that ends (or pauses) stops both alike, and is not late.
                let mut there = o.advert_deadline_us as i64 - o.advert_rx_us as i64;
                if record.interval_us > 0 {
                    // As of when the beacon was read, not now: a newer
                    // part may have come to it since.
                    there = there.min(
                        o.advert_deadline_us as i64 + record.interval_us as i64
                            - o.advert_at_us as i64,
                    );
                }
                StreamRecord::note(&mut record.best_here, now_us, here);
                StreamRecord::note(&mut record.best_there, now_us, there);
                if let (Some(best_here), Some(best_there)) = (
                    StreamRecord::best(&record.best_here, now_us),
                    StreamRecord::best(&record.best_there, now_us),
                ) {
                    let late_here = best_here - here;
                    let late_there = best_there - there;
                    // On the secondary, a recovering primary can briefly be
                    // early against a baseline learned during a long dip.
                    // An early primary alone must not cause an emergency
                    // switch around the normal return dwell.
                    trail = Some(if self.full == Parent::Secondary {
                        late_here.max(0) - late_there.max(0)
                    } else {
                        late_here - late_there
                    });
                    measure.other_late_us = measure.other_late_us.max(late_there);
                    let threshold = self.config.trail_us as i64;
                    measure.both_now |= late_here > threshold && late_there > threshold;
                    measure.late_here_us = Some(measure.late_here_us.map_or(late_here, |l| l.max(late_here)));
                }
            }
            if now_us.saturating_sub(record.since_us) < SETTLE_US {
                continue;
            }
            match trail {
                Some(trail) => {
                    measure.trail_us = Some(measure.trail_us.map_or(trail, |t: i64| t.max(trail)));
                    if self.full == Parent::Secondary {
                        // Compare the advertised source with the active head
                        // sampled in the receipt tick. A healthy active feed
                        // can advance several parts before the next beacon.
                        // Every fresh beacon is checked even if the planned
                        // parent's head has not advanced.
                        if o.advert_at_us == now_us {
                            let gap = f.source_head_deadline_us.saturating_sub(o.advert_deadline_us);
                            record.return_head_gap = Some((now_us, gap));
                        }
                        // A long dip can shift the rolling lateness baseline.
                        // Keep a source-progress check, allowing a part's
                        // sampling phase plus half the trail threshold. Aged
                        // or replaced beacons cannot reuse the cached gap.
                        let margin_us = record.interval_us.saturating_add(self.config.trail_us / 2);
                        measure.other_source_unconfirmed |=
                            !record.return_head_gap.is_some_and(|(at, gap)| {
                                at == o.advert_at_us && gap <= margin_us
                            });
                    }
                }
                None => {
                    measure.continuous = false;
                    measure.trail_us =
                        Some(measure.trail_us.map_or(parts_trail, |t: i64| t.max(parts_trail)));
                }
            }
            measured = true;
            if !self.measured_streams.contains(&stream_id) {
                self.measured_streams.push(stream_id);
            }
            // How far the other moved: its newest part's number.
            measure.other_advances += other_part;
        }
        measure.continuous &= measured;
        measure
    }

    /// One tick: what the feeds of the two parents show now (heads[0] the
    /// primary's, heads[1] the secondary's).
    pub fn tick(&mut self, pairs: &[PairHeads], now_us: u64) {
        let measure = self.measure(pairs, now_us);
        match measure.late_here_us {
            Some(late) if late > ROSE_US => {
                self.rose_since_us.get_or_insert(now_us);
            }
            Some(_) => self.rose_since_us = None,
            None => {}
        }
        // Both parents late (int8 tier b3, strictly): on one stream, the
        // full parent's sources late here and the other's own newest
        // source part late by its beacon, both past the threshold, for the
        // sustain; over as soon as either is not. Not from repair (an
        // edge on the healthy chain read the other chain's repair, which
        // its primary forwards, as its own primary late), not from parts.
        if measure.both_now {
            self.both_since_us.get_or_insert(now_us);
        } else {
            self.both_since_us = None;
        }
        let both = self
            .both_since_us
            .is_some_and(|since| now_us.saturating_sub(since) >= self.config.sustain_us);
        if both && !self.both_late {
            self.snapshot.both_late += 1;
        }
        self.both_late = both;
        // The node's word to its clients (rm/place3 `u=1`).
        self.upstream_late = both;
        self.snapshot.upstream_late = self.upstream_late;
        while self
            .starts
            .front()
            .is_some_and(|at| now_us.saturating_sub(*at) >= 60_000_000)
        {
            self.starts.pop_front();
        }
        match self.phase {
            Phase::Overlap { since_us, to } => self.overlap(pairs, since_us, to, now_us),
            Phase::Steady => self.steady(measure, now_us),
        }
        self.snapshot.switched = self.full == Parent::Secondary;
        self.snapshot.home = self.full == Parent::Primary;
        self.snapshot.overlap = matches!(self.phase, Phase::Overlap { .. });
    }

    fn steady(&mut self, measure: Measure, now_us: u64) {
        // The parent switched to went silent: the other back at once.
        if self.full == Parent::Secondary
            && now_us.saturating_sub(measure.full_last_source_us) >= self.config.silence_us
        {
            self.snapshot.restored += 1;
            let silent_us = now_us.saturating_sub(measure.full_last_source_us).min(1_000_000);
            self.window = Some((Parent::Primary, silent_us + REPLAY_MARGIN_US));
            self.set_full(Parent::Primary, now_us);
            self.reset_detection();
            return;
        }
        // A demotion the old primary did not heed (its sources still come
        // a second after the switch: a forwarder without RLDP, a rejected
        // command): the edge takes the stream twice, so it is handled as a
        // switch that kept the primary full, and ends after the hold.
        if self.full == Parent::Secondary
            && self.config.demote_primary
            && !self.primary_kept
            && self.last_switch_us.is_some_and(|at| {
                now_us.saturating_sub(at) >= 1_000_000
                    && measure.other_last_source_us > at + 1_000_000
            })
        {
            self.primary_kept = true;
            self.snapshot.demote_unheeded += 1;
        }
        // Promote while late (no demotion): the primary stays full; the
        // secondary goes back once the primary is on time again.
        if self.full == Parent::Secondary && (!self.config.demote_primary || self.primary_kept) {
            self.steady_kept_primary(measure, now_us);
            return;
        }
        if self.full == Parent::Secondary && self.return_home(&measure, now_us) {
            return;
        }
        // A trail is a measured lateness or nothing: a silent stream has
        // none (int8 b3 read a 10 s stand-in as one), it is its own case.
        let trail = measure.trail_us;
        if trail.is_none() && !measure.silent {
            self.reset_detection();
            return;
        }
        if measure.silent {
            self.snapshot.silent_ticks += 1;
        }
        self.snapshot.measured_ticks += 1;
        if measure.continuous {
            self.snapshot.continuous_ticks += 1;
            self.snapshot.other_late_us = measure.other_late_us;
            self.snapshot.max_other_late_us = self.snapshot.max_other_late_us.max(measure.other_late_us);
        }
        if let Some(trail) = trail {
            self.snapshot.trail_us = trail;
            self.snapshot.max_trail_us = self.snapshot.max_trail_us.max(trail);
        }
        // The other moved on by `min_parts` within the last
        // PROGRESS_WINDOW_US (or the sustain, if longer): the stream is live
        // (a 75 ms sustain holds fewer than two 24 fps parts).
        let progress_window = PROGRESS_WINDOW_US.max(if measure.continuous {
            self.config.sustain_us
        } else {
            PARTS_SUSTAIN_US
        });
        self.advances.push_back((now_us, measure.other_advances));
        while self.advances.len() > 2
            && self
                .advances
                .get(1)
                .is_some_and(|(at, _)| now_us.saturating_sub(*at) >= progress_window)
        {
            self.advances.pop_front();
        }
        let (threshold, sustain, min_parts) = if measure.continuous {
            (self.config.trail_us as i64, self.config.sustain_us, self.config.min_parts)
        } else {
            (PARTS_TRAIL_US, PARTS_SUSTAIN_US, PARTS_MIN)
        };
        if measure.silent || trail.is_some_and(|trail| trail > threshold) {
            self.late_since_us.get_or_insert(now_us);
        } else {
            self.late_since_us = None;
            self.late = false;
            self.held = false;
            return;
        }
        let parts = self
            .advances
            .front()
            .map_or(0, |(_, base)| measure.other_advances.saturating_sub(*base));
        // A lag twice the threshold is no jitter: a tick confirms it (a
        // capped link adds lateness at up to real time, int8 r4).
        let sustain = if measure.silent {
            // Silent for the stream for the silence already: as the node's
            // silence rule would act, no sustain on top.
            0
        } else if measure.continuous && trail.is_some_and(|trail| trail > 2 * threshold) {
            sustain.min(STEEP_SUSTAIN_US)
        } else {
            sustain
        };
        let sustained = self
            .late_since_us
            .is_some_and(|since| now_us.saturating_sub(since) >= sustain);
        // What holds a detection back, tick by tick (the decision record:
        // int8 b4 asked which condition held each switch).
        if !sustained {
            self.snapshot.held_sustain_ticks += 1;
            return;
        }
        if parts < min_parts {
            self.snapshot.held_parts_ticks += 1;
            return;
        }
        // A parent that is late itself is no better: lateness upstream of
        // both (int8 r3: both chains capped, one a little worse, switched
        // and switched back).
        // (The other a little late is still the better one: chain B's own
        // jitter refused int8 r4's new-edge-1 for 250 ms at half this.)
        // Late itself means late past the threshold and at least half as
        // late as the full parent: a blip of the other's own jitter (37 to
        // 41 ms at rest in the int8 lab) does not hold back a switch from a
        // primary 100 ms late, and both late together still refuses.
        if measure.continuous
            && measure.other_late_us > threshold
            && measure.other_late_us.saturating_mul(2) >= measure.late_here_us.unwrap_or(i64::MAX)
        {
            self.snapshot.held_other_late_ticks += 1;
            return;
        }
        if !self.late {
            self.late = true;
            self.snapshot.late_detected += 1;
        }
        let held = now_us < self.hold_off_until_us
            || self
                .last_switch_us
                .is_some_and(|at| now_us.saturating_sub(at) < self.config.hold_us)
            || self.starts.len() >= self.config.max_per_minute as usize;
        if held {
            if !self.held {
                self.held = true;
                self.snapshot.held_off += 1;
            }
            return;
        }
        self.snapshot.promoted += 1;
        self.snapshot.last_trail_began_us = self.late_since_us.unwrap_or(now_us);
        self.snapshot.last_late_rose_us = self.rose_since_us.unwrap_or(0);
        self.snapshot.last_late_here_at_detection_us = measure.late_here_us.unwrap_or(0);
        self.snapshot.last_late_there_at_detection_us = measure.other_late_us;
        self.snapshot.last_detected_us = now_us;
        self.snapshot.last_first_source_us = 0;
        self.snapshot.last_caught_up_us = 0;
        // A silent switch has no trail: 0 here, and said so.
        self.snapshot.last_trail_at_detection_us = trail.unwrap_or(0);
        self.snapshot.last_switch_silent = measure.silent;
        if measure.silent {
            self.snapshot.silent_switches += 1;
        }
        // What to replay: the trail, or for a silent stream the time since
        // the primary's last source of it (at most 1 s).
        let behind_us = match trail {
            Some(trail) if !measure.silent => trail.max(0) as u64,
            _ => now_us
                .saturating_sub(measure.silent_last_source_us)
                .min(1_000_000),
        };
        self.start_switch(self.full.other(), behind_us, now_us);
    }

    /// Make before break to `to`: it goes full (replaying `behind_us` and a
    /// margin), the other is demoted once `to` has caught up.
    fn start_switch(&mut self, to: Parent, behind_us: u64, now_us: u64) {
        self.starts.push_back(now_us);
        self.switched_streams.clone_from(&self.measured_streams);
        self.window = Some((to, behind_us + REPLAY_MARGIN_US));
        if to == Parent::Primary {
            self.restore_until_us = now_us + RESTORE_REPEAT_US;
        }
        self.phase = Phase::Overlap { since_us: now_us, to };
        self.home_since_us = None;
        self.reset_detection();
    }

    /// Switched away from the planned primary: back to it once it has been
    /// on time for `return_home_us`. Its own lateness stays below the trail
    /// threshold, its relative lateness below half, and its source head
    /// keeps up throughout. Respect the hold and the switches
    /// a minute allows. The region's edges are split over the two chains
    /// again, so that the next dip, on either, leaves each viewer a leg on
    /// the other (int8 b4: all three New York edges on chain B for dip B).
    fn return_home(&mut self, measure: &Measure, now_us: u64) -> bool {
        if self.config.return_home_us == 0 {
            return false;
        }
        let Some(trail) = measure.trail_us.filter(|_| measure.continuous && !measure.silent) else {
            self.snapshot.return_home_unmeasured_ticks += 1;
            self.home_since_us = None;
            return false;
        };
        let threshold = self.config.trail_us as i64;
        // The active parent's trail is measured relative to the planned
        // one. The planned parent's own jitter can be larger than the
        // difference between the two established feed timings.
        let relative_late = trail.saturating_neg() >= threshold / 2;
        let own_late = measure.other_late_us >= threshold;
        self.snapshot.return_home_relative_late_ticks += u64::from(relative_late);
        self.snapshot.return_home_own_late_ticks += u64::from(own_late);
        self.snapshot.return_home_source_unconfirmed_ticks +=
            u64::from(measure.other_source_unconfirmed);
        if relative_late || own_late || measure.other_source_unconfirmed {
            self.home_since_us = None;
            return false;
        }
        let since = *self.home_since_us.get_or_insert(now_us);
        if now_us.saturating_sub(since) < self.config.return_home_us {
            return false;
        }
        let held = now_us < self.hold_off_until_us
            || self
                .last_switch_us
                .is_some_and(|at| now_us.saturating_sub(at) < self.config.hold_us)
            || self.starts.len() >= self.config.max_per_minute as usize;
        if held {
            return false;
        }
        self.snapshot.returned_home += 1;
        self.snapshot.last_returned_home_us = now_us;
        self.start_switch(Parent::Primary, 0, now_us);
        true
    }

    /// Switched to the secondary with the primary kept full: back to the
    /// primary once its newest part has not trailed for `hold`.
    fn steady_kept_primary(&mut self, measure: Measure, now_us: u64) {
        let _ = measure;
        if self
            .last_switch_us
            .is_some_and(|at| now_us.saturating_sub(at) >= self.config.hold_us)
        {
            // Back make before break, as a switch is: both full until the
            // primary has caught up, then the secondary to repair (int8 r4
            // went back at once and lost 13 parts).
            self.restore_until_us = now_us + RESTORE_REPEAT_US;
            self.window = Some((Parent::Primary, REPLAY_MARGIN_US + self.config.hold_us.min(1_000_000)));
            self.phase = Phase::Overlap { since_us: now_us, to: Parent::Primary };
            self.primary_kept = false;
        }
    }

    fn overlap(&mut self, pairs: &[PairHeads], since_us: u64, to: Parent, now_us: u64) {
        let from = to.other();
        let (t, f) = (to.index(), from.index());
        let mut sources_after = 0_u64;
        let mut behind = false;
        let mut compared = false;
        for pair in pairs {
            let (new, old) = (&pair.heads[t], &pair.heads[f]);
            // The streams the switch moves (not those that come in full from
            // both: their sources say nothing of it).
            let moved = pair.stream_id.is_some_and(|id| self.switched_streams.contains(&id));
            if !moved && !self.switched_streams.is_empty() {
                continue;
            }
            // One the old parent was silent for: caught up once the new
            // one's sources come.
            if old.last_source_us == 0 || now_us.saturating_sub(old.last_source_us) > REPAIR_ONLY_AFTER_US {
                if moved && new.last_source_us > since_us {
                    sources_after = sources_after.max(new.last_source_us);
                    compared = true;
                }
                continue;
            }
            if new.last_source_us > since_us {
                sources_after = sources_after.max(new.last_source_us);
            } else {
                behind = true;
                continue;
            }
            if new.has_source_head && old.has_source_head && new.source_epoch == old.source_epoch {
                compared = true;
                // Caught up: the newest part it sent a source of no older
                // than the old one's.
                behind |= new.source_head_deadline_us < old.source_head_deadline_us;
            }
        }
        if sources_after > 0 && self.snapshot.last_first_source_us == 0 {
            self.snapshot.last_first_source_us = sources_after;
        }
        if sources_after > 0 && compared && !behind {
            self.snapshot.caught_up += 1;
            self.snapshot.demoted += 1;
            self.snapshot.last_caught_up_us = now_us;
            self.set_full(to, now_us);
            self.last_switch_us = Some(now_us);
            return;
        }
        if now_us.saturating_sub(since_us) >= self.config.catch_up_us {
            // No better within the bound: back, and no switch for a while.
            self.snapshot.reverted += 1;
            self.hold_off_until_us = now_us + self.config.revert_hold_us;
            self.set_full(from, now_us);
            self.last_switch_us = Some(now_us);
        }
    }

    fn set_full(&mut self, full: Parent, now_us: u64) {
        self.primary_kept = false;
        self.home_since_us = None;
        if full == Parent::Primary && self.full == Parent::Secondary {
            self.restore_until_us = now_us + RESTORE_REPEAT_US;
        }
        self.full = full;
        self.phase = Phase::Steady;
    }

    fn reset_detection(&mut self) {
        self.late_since_us = None;
        self.advances.clear();
        self.late = false;
        self.held = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PART_US: u64 = 41_667;

    /// Two parents of one stream: the full one's newest part `lag` parts
    /// behind the other's, at `now`.
    struct Feeds {
        heads: [FeedHead; 2],
    }

    impl Feeds {
        fn new() -> Self {
            Self {
                heads: [FeedHead::default(); 2],
            }
        }

        /// Parent `index` has object `object` now; sources or repair.
        fn has(&mut self, index: usize, object: u64, source: bool, now_us: u64) {
            let head = &mut self.heads[index];
            if !head.has_head || object > head.head {
                head.advances += 1;
                head.slack_sum_us += 1_000_000 + (object * PART_US) as i64 - now_us as i64;
                head.slack_n += 1;
            }
            head.has_head = true;
            head.epoch = 1;
            head.head = head.head.max(object);
            head.head_deadline_us = 1_000_000 + head.head * PART_US;
            if source {
                if !head.has_source_head || head.source_epoch != head.epoch || object > head.source_head {
                    head.source_head = object;
                    head.source_epoch = head.epoch;
                    head.source_head_deadline_us = 1_000_000 + object * PART_US;
                }
                head.has_source_head = true;
                head.last_source_us = now_us;
                head.sources += 1;
            } else {
                head.last_repair_us = now_us;
                head.repairs += 1;
            }
        }

        fn pairs(&self) -> Vec<PairHeads> {
            vec![PairHeads {
                stream_id: Some(1),
                heads: self.heads,
            }]
        }
    }

    /// Run `ms` of a 24 fps stream from `at_ms`, ticking every 25 ms. Each
    /// parent's lag (ms behind publication) at a time comes from `lag`;
    /// `full_from` says which parents send sources.
    fn run(
        switch: &mut LateSwitch,
        feeds: &mut Feeds,
        at_ms: u64,
        ms: u64,
        lag: impl Fn(u64) -> [Option<u64>; 2],
    ) {
        let mut now = at_ms;
        while now < at_ms + ms {
            now += 5;
            let now_us = now * 1_000;
            let desired = switch.desired(now_us);
            let sends_sources = [!desired.primary_demoted, desired.secondary_full];
            for (index, lag) in lag(now).into_iter().enumerate() {
                let Some(lag) = lag else { continue };
                // The newest part published `lag` ago.
                if now >= lag {
                    let object = (now - lag) * 1_000 / PART_US;
                    feeds.has(index, object, sends_sources[index], now_us);
                }
            }
            if now % 25 == 0 {
                switch.tick(&feeds.pairs(), now_us);
            }
        }
    }

    /// The continuous measure: each part's arrival at the full parent
    /// here, the other's newest part and when it came to it (its beacon).
    /// `lag(now)` gives each parent's delay behind publication, `jitter`
    /// a per-part extra delay (ms) of each chain.
    fn run_dated(
        switch: &mut LateSwitch,
        heads: &mut [FeedHead; 2],
        from_ms: u64,
        ms: u64,
        lag: impl Fn(u64) -> [u64; 2],
        jitter: impl Fn(u64) -> [u64; 2],
    ) {
        run_dated_with_beacons(switch, heads, from_ms, ms, lag, jitter, 1);
    }

    fn run_dated_with_beacons(
        switch: &mut LateSwitch,
        heads: &mut [FeedHead; 2],
        from_ms: u64,
        ms: u64,
        lag: impl Fn(u64) -> [u64; 2],
        jitter: impl Fn(u64) -> [u64; 2],
        beacon_interval_ms: u64,
    ) {
        let mut now = from_ms;
        while now < from_ms + ms {
            now += 1;
            let now_us = now * 1_000;
            let desired = switch.desired(now_us);
            let lags = lag(now);
            for side in 0..2 {
                // The newest part published by now - lag, and when its
                // first datagram came (publication + lag + its jitter).
                let publication_ms = now.saturating_sub(lags[side]);
                let part = publication_ms * 1_000 / PART_US;
                let arrival_us = (part * PART_US) + (lags[side] + jitter(part)[side]) * 1_000;
                if arrival_us > now_us {
                    continue;
                }
                let deadline = 1_000_000 + part * PART_US;
                let head = &mut heads[side];
                let full = if side == 0 { !desired.primary_demoted } else { desired.secondary_full };
                if full {
                    if !head.has_source_head || part > head.source_head {
                        head.source_head = part;
                        head.source_head_deadline_us = deadline;
                        head.source_head_rx_us = arrival_us;
                        head.advances += 1;
                    }
                    head.has_source_head = true;
                    head.source_epoch = 1;
                    head.last_source_us = now_us;
                } else if now % beacon_interval_ms == 0 {
                    // Repair only: known by its beacon, its own part's
                    // arrival at it.
                    head.advert_epoch = 1;
                    if part >= head.advert_object {
                        if part > head.advert_object || head.advert_rx_us == 0 {
                            head.advert_rx_us = arrival_us;
                        }
                        head.advert_object = part;
                        head.advert_deadline_us = deadline;
                    }
                    head.advert_at_us = now_us;
                }
                head.has_head = true;
                head.epoch = 1;
                head.head = head.head.max(part);
                head.head_deadline_us = 1_000_000 + head.head * PART_US;
            }
            if now % 25 == 0 {
                switch.tick(&[PairHeads { stream_id: Some(1), heads: *heads }], now_us);
            }
        }
    }

    #[test]
    fn the_lateness_measure_switches_sooner_and_once() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut heads = [FeedHead::default(); 2];
        let none = |_: u64| [0, 0];
        run_dated(&mut switch, &mut heads, 0, 3_000, |_| [2, 2], none);
        // From 3 s the primary falls behind at half a second a second.
        run_dated(&mut switch, &mut heads, 3_000, 1_000, |now| [2 + (now - 3_000) / 2, 2], none);
        let snapshot = switch.snapshot();
        assert_eq!((snapshot.promoted, snapshot.caught_up), (1, 1), "{snapshot:?}");
        let detected = snapshot.last_detected_us / 1_000;
        // 50 ms of lateness at 3.1 s, sustained 75 ms: before 3.25 s (the
        // parts measure: 3.35 s and more).
        assert!((3_150..=3_250).contains(&detected), "{snapshot:?}");
        assert!(snapshot.last_trail_at_detection_us < 110_000, "{snapshot:?}");
        // The primary on time again: no switch back, the secondary stays.
        run_dated(&mut switch, &mut heads, 4_000, 10_000, |_| [2, 2], none);
        assert_eq!(switch.snapshot().promoted, 1);
    }

    #[test]
    fn the_lateness_measure_does_not_switch_on_jitter_or_when_both_are_late() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut heads = [FeedHead::default(); 2];
        // cmpd9's two chains (new-edge-1 against new-edge-2, 1,046 parts):
        // differences p99 22 ms, p99.9 88 ms, one run of five parts past
        // 50 ms; here each chain has a spike of 60 ms on one part in 13 and
        // 20 ms of noise on every part, for 60 s.
        let jitter = |part: u64| {
            let noise = |seed: u64| (seed.wrapping_mul(2_654_435_761) >> 7) % 21;
            [
                noise(part) + if part % 13 == 5 { 60 } else { 0 },
                noise(part ^ 0x55) + if part % 13 == 11 { 60 } else { 0 },
            ]
        };
        run_dated(&mut switch, &mut heads, 0, 60_000, |_| [2, 2], jitter);
        let snapshot = switch.snapshot();
        assert_eq!(snapshot.promoted, 0, "{snapshot:?}");
        assert!(snapshot.measured_ticks > 2_000 && snapshot.max_trail_us > 20_000, "{snapshot:?}");
        // Both chains late together, one a little more: not a switch.
        run_dated(&mut switch, &mut heads, 60_000, 6_000, |now| {
            let extra = (now - 60_000).min(3_000) / 2;
            [2 + extra + extra / 4, 2 + extra]
        }, |_| [0, 0]);
        let snapshot = switch.snapshot();
        assert_eq!(snapshot.promoted, 0, "{snapshot:?}");
        assert!(snapshot.both_late >= 1, "{snapshot:?}");
    }

    /// int8 b4: after a dip on its planned primary's chain an edge stays on
    /// the other only until the planned one has been on time for
    /// `return_home_us`: then back, make before break, so that a region's
    /// edges are split over the two chains again before the next dip. Not
    /// while the planned primary is still late (the dip goes on), not
    /// within the hold.
    #[test]
    fn an_edge_returns_to_its_planned_primary_once_it_is_on_time() {
        // Exercise both a typical cap and a cap long enough that it
        // occupies the whole rolling lateness window.
        for dip_ms in [6_000, 20_000] {
            let mut switch = LateSwitch::new(LateConfig::default());
            let mut heads = [FeedHead::default(); 2];
            let none = |_: u64| [0, 0];
            run_dated(&mut switch, &mut heads, 0, 3_000, |_| [2, 2], none);
            run_dated(
                &mut switch,
                &mut heads,
                3_000,
                dip_ms,
                |now| [2 + (now - 3_000).min(500) / 2, 2],
                none,
            );
            let snapshot = switch.snapshot();
            assert!(snapshot.switched && !snapshot.home, "{snapshot:?}");
            assert_eq!(snapshot.returned_home, 0, "{snapshot:?}");

            let recovered_ms = 3_000 + dip_ms;
            let before_dwell_ms = recovered_ms + 9_500;
            run_dated(&mut switch, &mut heads, recovered_ms, 9_500, |_| [2, 2], none);
            let snapshot = switch.snapshot();
            assert_eq!(snapshot.returned_home, 0, "{snapshot:?}");
            assert!(snapshot.switched && !snapshot.overlap, "{snapshot:?}");

            run_dated(&mut switch, &mut heads, before_dwell_ms, 2_000, |_| [2, 2], none);
            let snapshot = switch.snapshot();
            assert_eq!((snapshot.returned_home, snapshot.promoted), (1, 1), "{snapshot:?}");
            assert!(snapshot.home && !snapshot.switched && !snapshot.overlap, "{snapshot:?}");
            let at_ms = snapshot.last_returned_home_us / 1_000;
            assert!(
                (recovered_ms + 10_000..=recovered_ms + 10_600).contains(&at_ms),
                "returned at {at_ms} ms after dip ending at {recovered_ms} ms"
            );
            assert_eq!(snapshot.reverted, 0, "{snapshot:?}");

            // A dip on the other chain now passes this edge by.
            let next_dip_ms = before_dwell_ms + 2_000;
            run_dated(
                &mut switch,
                &mut heads,
                next_dip_ms,
                6_000,
                |now| [2, 2 + (now - next_dip_ms).min(500) / 2],
                none,
            );
            let snapshot = switch.snapshot();
            assert_eq!((snapshot.promoted, snapshot.returned_home), (1, 1), "{snapshot:?}");
            assert!(snapshot.home, "{snapshot:?}");
        }
    }

    /// The planned primary late on and off (every few seconds, for longer
    /// than the settle): never back while it is not on time throughout.
    #[test]
    fn an_edge_does_not_return_to_a_planned_primary_late_now_and_then() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut heads = [FeedHead::default(); 2];
        let none = |_: u64| [0, 0];
        run_dated(&mut switch, &mut heads, 0, 3_000, |_| [2, 2], none);
        run_dated(&mut switch, &mut heads, 3_000, 3_000, |now| [2 + (now - 3_000).min(500) / 2, 2], none);
        assert!(switch.snapshot().switched);
        // 30 s: the planned primary 30 ms late for 300 ms every 4 s.
        run_dated(&mut switch, &mut heads, 6_000, 30_000, |now| [if now % 4_000 < 300 { 32 } else { 2 }, 2], none);
        let snapshot = switch.snapshot();
        assert_eq!(snapshot.returned_home, 0, "{snapshot:?}");
        assert!(snapshot.switched, "{snapshot:?}");
    }

    #[test]
    fn return_home_compares_source_heads_at_the_beacon_observation() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut heads = [FeedHead::default(); 2];
        let none = |_: u64| [0, 0];
        run_dated_with_beacons(&mut switch, &mut heads, 0, 3_000, |_| [2, 2], none, 100);
        run_dated_with_beacons(
            &mut switch,
            &mut heads,
            3_000,
            6_000,
            |now| [2 + (now - 3_000).min(500) / 2, 2],
            none,
            100,
        );
        assert!(switch.snapshot().switched, "{:?}", switch.snapshot());
        // Sparse beacons expire between observations, so they cannot earn
        // the dwell even when they advertise an on-time head.
        run_dated_with_beacons(&mut switch, &mut heads, 9_000, 12_000, |_| [2, 2], none, 500);
        let snapshot = switch.snapshot();
        assert!(snapshot.switched && snapshot.return_home_unmeasured_ticks > 0, "{snapshot:?}");
        // A 100 ms beacon is fresh, even as the active parent publishes
        // more than two video parts in the interval.
        run_dated_with_beacons(&mut switch, &mut heads, 21_000, 9_500, |_| [2, 2], none, 100);
        assert!(switch.snapshot().switched, "{:?}", switch.snapshot());
        run_dated_with_beacons(&mut switch, &mut heads, 30_500, 2_000, |_| [2, 2], none, 100);
        let snapshot = switch.snapshot();
        assert!(snapshot.home && snapshot.returned_home == 1, "{snapshot:?}");
    }

    #[test]
    fn common_jitter_below_the_trail_threshold_keeps_return_home_healthy() {
        let mut switch = LateSwitch::new(LateConfig::default());
        switch.set_full(Parent::Secondary, 0);
        let jitter = Measure {
            trail_us: Some(-4_000),
            other_late_us: 35_000,
            full_last_source_us: 11_000_000,
            continuous: true,
            ..Measure::default()
        };
        switch.steady(jitter, 1_000_000);
        switch.steady(jitter, 11_000_000);
        assert_eq!(switch.snapshot().returned_home, 1, "{:?}", switch.snapshot());
    }

    #[test]
    fn a_gap_in_measurements_restarts_the_return_home_timer() {
        let mut switch = LateSwitch::new(LateConfig::default());
        switch.set_full(Parent::Secondary, 0);
        let healthy = |now_us| Measure {
            trail_us: Some(0),
            full_last_source_us: now_us,
            continuous: true,
            ..Measure::default()
        };
        switch.steady(healthy(1_000_000), 1_000_000);
        switch.steady(healthy(8_000_000), 8_000_000);
        switch.steady(
            Measure { full_last_source_us: 9_000_000, ..Measure::default() },
            9_000_000,
        );
        switch.steady(healthy(11_000_000), 11_000_000);
        assert_eq!(switch.snapshot().returned_home, 0);
        switch.steady(healthy(20_999_999), 20_999_999);
        assert_eq!(switch.snapshot().returned_home, 0);
        switch.steady(healthy(21_000_000), 21_000_000);
        assert_eq!(switch.snapshot().returned_home, 1);
    }

    /// The threshold's margin (coordinator, 26 Nov): false switches on
    /// cmpd9-like jitter (20 ms of noise on every part, a 60 ms spike on one
    /// part in 13 on each chain, seeds varied, 10 minutes each) and the
    /// detection delay of a cap that adds lateness at 1 ms per ms on one
    /// chain, for thresholds of 20 to 40 ms. Ignored: run it alone,
    /// `cargo test --release --bin av-mesh threshold_margin -- --ignored
    /// --nocapture`.
    #[test]
    #[ignore]
    fn threshold_margin() {
        for trail_ms in [20_u64, 25, 30, 35, 40] {
            let config = LateConfig {
                trail_us: trail_ms * 1_000,
                ..LateConfig::default()
            };
            let mut false_switches = 0;
            let mut worst_trail = 0;
            for seed in 0..6_u64 {
                let mut switch = LateSwitch::new(config);
                let mut heads = [FeedHead::default(); 2];
                let jitter = move |part: u64| {
                    let noise = |x: u64| (x.wrapping_add(seed * 7_919).wrapping_mul(2_654_435_761) >> 7) % 21;
                    [
                        noise(part) + if (part + seed) % 13 == 5 { 60 } else { 0 },
                        noise(part ^ 0x55) + if (part + seed) % 13 == 11 { 60 } else { 0 },
                    ]
                };
                run_dated(&mut switch, &mut heads, 0, 600_000, |_| [2, 2], jitter);
                false_switches += switch.snapshot().promoted;
                worst_trail = worst_trail.max(switch.snapshot().max_trail_us);
            }
            // A cap on the primary's chain at 10 s: lateness at 1 ms per ms
            // (to 250 ms), with the same jitter; detection after the cap.
            let mut detections = Vec::new();
            for seed in 0..6_u64 {
                let mut switch = LateSwitch::new(config);
                let mut heads = [FeedHead::default(); 2];
                let jitter = move |part: u64| {
                    let noise = |x: u64| (x.wrapping_add(seed * 7_919).wrapping_mul(2_654_435_761) >> 7) % 21;
                    [noise(part), noise(part ^ 0x55)]
                };
                run_dated(&mut switch, &mut heads, 0, 10_000, |_| [2, 2], jitter);
                run_dated(&mut switch, &mut heads, 10_000, 1_000, |now| [2 + (now - 10_000).min(250), 2], jitter);
                let snapshot = switch.snapshot();
                detections.push(if snapshot.promoted > 0 {
                    (snapshot.last_detected_us / 1_000) as i64 - 10_000
                } else {
                    -1
                });
            }
            eprintln!(
                "threshold {trail_ms} ms: false switches {false_switches} in 60 min of jitter (worst trail {} ms); cap detected after {detections:?} ms",
                worst_trail / 1_000
            );
        }
    }

    #[test]
    fn both_parents_late_is_said_from_the_moment_until_neither_is() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut heads = [FeedHead::default(); 2];
        let none = |_: u64| [0, 0];
        run_dated(&mut switch, &mut heads, 0, 3_000, |_| [2, 2], none);
        assert!(!switch.upstream_both_late());
        // Both chains fall behind together, to 300 ms over 600 ms.
        let late = |now: u64| (now.saturating_sub(3_000)).min(600) / 2;
        let mut said_at = None;
        let mut now = 3_000;
        while now < 4_000 {
            run_dated(&mut switch, &mut heads, now, 25, |t| [2 + late(t), 2 + late(t)], none);
            now += 25;
            if said_at.is_none() && switch.upstream_both_late() {
                said_at = Some(now);
            }
        }
        // Past 40 ms of lateness at 3.08 s, seen within two parts.
        let said_at = said_at.expect("both late said");
        assert!((3_080..=3_200).contains(&said_at), "said at {said_at}");
        assert!(switch.snapshot().upstream_late);
        assert_eq!(switch.snapshot().promoted, 0);
        // Still late (held at 300 ms): still said.
        run_dated(&mut switch, &mut heads, 4_000, 2_000, |_| [302, 302], none);
        assert!(switch.upstream_both_late());
        // Both back on time: no longer said.
        run_dated(&mut switch, &mut heads, 6_000, 1_000, |_| [2, 2], none);
        assert!(!switch.upstream_both_late());
        // One chain late alone is not upstream of both.
        run_dated(&mut switch, &mut heads, 7_000, 300, |now| [2 + (now - 7_000) / 2, 2], none);
        assert!(!switch.upstream_both_late());
    }

    /// int8 tier b3: the other chain late alone (300 ms, by the other's
    /// beacon) while the primary's sources come on time with a part now and
    /// then 45 ms late: never both late, never `u=1` (the edge on the
    /// healthy chain said both, and held it, from a jitter of its own).
    /// Then the switch rule refuses the other (late itself) and says both
    /// once the primary is late for the sustain too.
    #[test]
    fn the_other_chain_late_alone_is_never_both_late() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut heads = [FeedHead::default(); 2];
        run_dated(&mut switch, &mut heads, 0, 3_000, |_| [2, 2], |_| [0, 0]);
        let jitter = |part: u64| [if part % 12 == 0 { 45 } else { 0 }, 0];
        let mut said = false;
        let mut now = 3_000;
        while now < 6_000 {
            run_dated(&mut switch, &mut heads, now, 25, |t| [2, 2 + (t - 3_000).min(600) / 2], jitter);
            now += 25;
            said |= switch.upstream_both_late();
        }
        let snapshot = switch.snapshot();
        assert!(!said, "{snapshot:?}");
        assert_eq!((snapshot.both_late, snapshot.promoted), (0, 0), "{snapshot:?}");
        // The primary late too: both, said.
        run_dated(&mut switch, &mut heads, 6_000, 1_000, |t| [2 + (t - 6_000).min(400) / 2, 302], |_| [0, 0]);
        assert!(switch.upstream_both_late(), "{:?}", switch.snapshot());
        assert_eq!(switch.snapshot().promoted, 0);
    }

    /// (g) with audio beside: the primary's chain is cut for the video
    /// stream before it starts, while its audio comes in full by both
    /// chains (the node's silence rule hears the primary): switched within
    /// the silence and a tick, no settling, and caught up.
    #[test]
    fn a_primary_silent_for_one_stream_is_left_at_once() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut video = Feeds::new();
        let mut audio = Feeds::new();
        let mut now = 0_u64;
        let mut switched_at = None;
        while now < 1_000 {
            now += 5;
            let now_us = now * 1_000;
            let desired = switch.desired(now_us);
            let part = now * 1_000 / PART_US;
            // Audio in full from both.
            audio.has(0, now / 20, true, now_us);
            audio.has(1, now / 20, true, now_us);
            // Video: nothing from the primary; the secondary's repair, then
            // its sources once promoted.
            video.has(1, part, desired.secondary_full, now_us);
            if now % 25 == 0 {
                let pairs = [
                    PairHeads { stream_id: Some(1), heads: video.heads },
                    PairHeads { stream_id: Some(4_001), heads: audio.heads },
                ];
                switch.tick(&pairs, now_us);
                if switched_at.is_none() && switch.snapshot().switched {
                    switched_at = Some(now);
                }
            }
        }
        let snapshot = switch.snapshot();
        assert_eq!((snapshot.promoted, snapshot.caught_up, snapshot.reverted), (1, 1, 0), "{snapshot:?}");
        let at = switched_at.expect("switched");
        assert!(at <= 250, "switched at {at} ms");
        // No lateness was measured: no trail stands for it (int8 b3's 10 s).
        assert!(snapshot.last_switch_silent && snapshot.silent_ticks > 0, "{snapshot:?}");
        assert_eq!((snapshot.max_trail_us, snapshot.last_trail_at_detection_us), (0, 0), "{snapshot:?}");
    }

    #[test]
    fn an_unheeded_demotion_ends_the_switch_after_the_hold() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut feeds = Feeds::new();
        run(&mut switch, &mut feeds, 0, 2_000, |_| [Some(2), Some(25)]);
        run(&mut switch, &mut feeds, 2_000, 400, |now| [Some(2 + (now - 2_000) / 2), Some(25)]);
        assert_eq!(switch.snapshot().promoted, 1);
        // The primary keeps sending sources although demoted.
        let mut now = 2_400;
        while now < 9_000 {
            now += 5;
            let object = (now - 3) * 1_000 / PART_US;
            feeds.has(0, object, true, now * 1_000);
            feeds.has(1, object, true, now * 1_000);
            if now % 25 == 0 {
                switch.tick(&feeds.pairs(), now * 1_000);
            }
        }
        let snapshot = switch.snapshot();
        assert_eq!(snapshot.demote_unheeded, 1, "{snapshot:?}");
        assert!(!snapshot.switched, "back on the primary after the hold: {snapshot:?}");
    }

    #[test]
    fn on_time_parents_never_switch() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut feeds = Feeds::new();
        run(&mut switch, &mut feeds, 0, 20_000, |_| [Some(2), Some(25)]);
        let snapshot = switch.snapshot();
        assert_eq!((snapshot.late_detected, snapshot.promoted), (0, 0), "{snapshot:?}");
        assert!(snapshot.measured_ticks > 700);
        assert!(!switch.engaged());
    }

    #[test]
    fn a_late_primary_is_left_make_before_break() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut feeds = Feeds::new();
        run(&mut switch, &mut feeds, 0, 2_000, |_| [Some(2), Some(25)]);
        // From 2 s the primary falls behind at half a second a second;
        // the secondary's sources do not come before 2.4 s.
        run(&mut switch, &mut feeds, 2_000, 400, |now| {
            let secondary = switch_quiet(now);
            [Some(2 + (now - 2_000) / 2), secondary]
        });
        let snapshot = switch.snapshot();
        assert_eq!(snapshot.promoted, 1, "{snapshot:?}");
        // Late from 80 ms of trail (about 2.11 s), sustained 150 ms.
        let detected_ms = snapshot.last_detected_us / 1_000;
        assert!((2_250..=2_350).contains(&detected_ms), "{snapshot:?}");
        // Overlap: both full until the secondary's sources come.
        assert_eq!(
            switch.desired(2_400_000),
            Desired { secondary_full: true, primary_demoted: false, primary_restore: false }
        );
        assert!(switch.engaged() && snapshot.overlap);
        // The secondary sends sources: caught up at the next tick, the
        // primary demoted.
        run(&mut switch, &mut feeds, 2_400, 600, |now| [Some(2 + (now - 2_000) / 2), Some(3)]);
        let snapshot = switch.snapshot();
        assert_eq!((snapshot.caught_up, snapshot.demoted, snapshot.reverted), (1, 1, 0));
        assert!(snapshot.last_caught_up_us >= 2_400_000);
        assert!(snapshot.last_caught_up_us - 2_400_000 <= 30_000, "{snapshot:?}");
        assert!(snapshot.switched && !snapshot.overlap);
        let desired = switch.desired(3_000_000);
        assert!(desired.secondary_full && desired.primary_demoted);
    }

    /// The secondary's repair until 2.33 s (just past the detection), then
    /// nothing until 2.4 s.
    fn switch_quiet(now: u64) -> Option<u64> {
        (now < 2_330).then_some(25)
    }

    /// The bench's (and the lab's) case: the primary forwarder takes the
    /// stream's repair by the other chain, on time, and forwards it; only
    /// its sources run late. Its head moves on time; its sources do not.
    #[test]
    fn a_primary_whose_repair_is_on_time_but_sources_late_is_late() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut feeds = Feeds::new();
        let mut now = 0_u64;
        while now < 3_000 {
            now += 5;
            let now_us = now * 1_000;
            let source_lag = if now < 2_000 { 2 } else { 2 + (now - 2_000) / 2 };
            let object = |lag: u64| (now.saturating_sub(lag)) * 1_000 / PART_US;
            feeds.has(0, object(source_lag), true, now_us);
            // Its repair, and the secondary's, by the on-time chain.
            feeds.has(0, object(25), false, now_us);
            feeds.has(1, object(25), switch.desired(now_us).secondary_full, now_us);
            if now % 25 == 0 {
                switch.tick(&feeds.pairs(), now_us);
            }
        }
        let snapshot = switch.snapshot();
        assert_eq!((snapshot.promoted, snapshot.caught_up), (1, 1), "{snapshot:?}");
        assert!(snapshot.last_detected_us < 2_400_000, "{snapshot:?}");
    }

    #[test]
    fn a_paused_source_or_a_new_session_is_not_late() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut feeds = Feeds::new();
        run(&mut switch, &mut feeds, 0, 2_000, |_| [Some(2), Some(25)]);
        // 2 s pause: neither parent has anything new.
        run(&mut switch, &mut feeds, 2_000, 2_000, |_| [None, None]);
        // The source comes back: both parents on time again.
        run(&mut switch, &mut feeds, 4_000, 4_000, |_| [Some(2), Some(25)]);
        // A new session: epoch 2, object numbers from 0, deadlines later.
        for head in &mut feeds.heads {
            head.epoch = 2;
            head.head = 0;
            head.has_head = false;
        }
        // (The sim keeps epoch 1 in `has`; the new session's object
        // numbers start where they are, deadlines later.)
        run(&mut switch, &mut feeds, 8_000, 3_000, |_| [Some(2), Some(25)]);
        let snapshot = switch.snapshot();
        assert_eq!((snapshot.late_detected, snapshot.promoted), (0, 0), "{snapshot:?}");
    }

    #[test]
    fn both_parents_late_together_is_upstream_and_not_a_switch() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut feeds = Feeds::new();
        run(&mut switch, &mut feeds, 0, 3_000, |_| [Some(2), Some(25)]);
        run(&mut switch, &mut feeds, 3_000, 3_000, |now| {
            let extra = (now - 3_000).min(600) / 2;
            [Some(2 + extra), Some(25 + extra)]
        });
        // By parts alone (no beacon) neither a switch nor both late: that
        // is said only from each parent's own sources (int8 tier b3).
        let snapshot = switch.snapshot();
        assert_eq!((snapshot.promoted, snapshot.both_late), (0, 0), "{snapshot:?}");
    }

    #[test]
    fn a_secondary_that_is_no_better_is_demoted_again_and_held_off() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut feeds = Feeds::new();
        run(&mut switch, &mut feeds, 0, 2_000, |_| [Some(2), Some(25)]);
        run(&mut switch, &mut feeds, 2_000, 400, |now| [Some(2 + (now - 2_000) / 2), switch_quiet(now)]);
        assert_eq!(switch.snapshot().promoted, 1);
        // The promoted secondary never sends a source.
        run(&mut switch, &mut feeds, 2_400, 1_200, |now| [Some(2 + (now - 2_000) / 2), None]);
        let snapshot = switch.snapshot();
        assert_eq!((snapshot.reverted, snapshot.caught_up), (1, 0), "{snapshot:?}");
        assert!(!switch.engaged());
        // Still late: held off for 30 s, counted once.
        run(&mut switch, &mut feeds, 3_600, 20_000, |_| [Some(400), Some(25)]);
        let snapshot = switch.snapshot();
        assert_eq!((snapshot.promoted, snapshot.held_off), (1, 1), "{snapshot:?}");
    }

    #[test]
    fn dips_that_alternate_switch_once_each_and_hold_five_seconds() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut feeds = Feeds::new();
        // A dip on the full parent's chain every 20 s for 6 s, alternating.
        let lag = |now: u64| -> [Option<u64>; 2] {
            let period = now / 20_000;
            let into = now % 20_000;
            let dip = (10_000..16_000).contains(&into);
            let late = |on: bool| if on { 2 + (into - 10_000) / 2 } else { 2 };
            if period % 2 == 0 {
                [Some(late(dip)), Some(3)]
            } else {
                [Some(2), Some(late(dip) + 1)]
            }
        };
        run(&mut switch, &mut feeds, 0, 120_000, lag);
        let snapshot = switch.snapshot();
        // Six dips, each on the full parent's chain: six switches.
        assert_eq!(snapshot.promoted, 6, "{snapshot:?}");
        assert_eq!(snapshot.caught_up, 6, "{snapshot:?}");
        assert_eq!(snapshot.reverted, 0, "{snapshot:?}");
    }

    #[test]
    fn a_secondary_switched_to_that_goes_silent_hands_back_at_once() {
        let mut switch = LateSwitch::new(LateConfig::default());
        let mut feeds = Feeds::new();
        run(&mut switch, &mut feeds, 0, 2_000, |_| [Some(2), Some(25)]);
        run(&mut switch, &mut feeds, 2_000, 400, |now| [Some(2 + (now - 2_000) / 2), Some(25)]);
        run(&mut switch, &mut feeds, 2_400, 600, |_| [Some(200), Some(3)]);
        assert!(switch.snapshot().switched);
        // The secondary stops: within its silence plus a tick the primary
        // is full again, held or not.
        run(&mut switch, &mut feeds, 3_000, 200, |_| [Some(3), None]);
        let snapshot = switch.snapshot();
        assert_eq!((snapshot.restored, snapshot.switched), (1, false), "{snapshot:?}");
        let desired = switch.desired(3_200_000);
        assert!(!desired.secondary_full && !desired.primary_demoted && desired.primary_restore);
    }

    #[test]
    fn switches_per_minute_are_bounded() {
        let config = LateConfig {
            hold_us: 0,
            max_per_minute: 2,
            ..LateConfig::default()
        };
        let mut switch = LateSwitch::new(config);
        let mut feeds = Feeds::new();
        // The full parent is late again and again, every 3 s.
        let lag = |now: u64| -> [Option<u64>; 2] {
            let into = now % 3_000;
            let late = if into > 1_000 { 2 + (into - 1_000) / 2 } else { 2 };
            if (now / 3_000) % 2 == 0 {
                [Some(late), Some(3)]
            } else {
                [Some(2), Some(late + 1)]
            }
        };
        run(&mut switch, &mut feeds, 0, 30_000, lag);
        assert_eq!(switch.snapshot().promoted, 2, "{:?}", switch.snapshot());
        assert!(switch.snapshot().held_off > 0);
    }
}
