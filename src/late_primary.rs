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
    const fn index(self) -> usize {
        match self {
            Self::Primary => 0,
            Self::Secondary => 1,
        }
    }

    const fn other(self) -> Self {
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
}

impl Default for LateConfig {
    fn default() -> Self {
        Self {
            trail_us: 80_000,
            sustain_us: 150_000,
            min_parts: 3,
            catch_up_us: 1_000_000,
            hold_us: 5_000_000,
            revert_hold_us: 30_000_000,
            max_per_minute: 4,
            silence_us: 100_000,
            demote_primary: true,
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
}

/// The decision of one node.
#[derive(Debug)]
pub struct LateSwitch {
    config: LateConfig,
    full: Parent,
    phase: Phase,
    late_since_us: Option<u64>,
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
    /// Per parent: the slack sums at the last tick, and a slow baseline of
    /// each tick's mean slack.
    slack_seen: [(i64, u64); 2],
    slack_baseline: [Option<i64>; 2],
    /// Per parent: its last measured slack was below its baseline by more
    /// than the trail (kept across ticks without a new object).
    slack_fell: [bool; 2],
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
}

impl LateSwitch {
    pub fn new(config: LateConfig) -> Self {
        Self {
            config,
            full: Parent::Primary,
            phase: Phase::Steady,
            late_since_us: None,
            advances: VecDeque::new(),
            late: false,
            held: false,
            both_late: false,
            last_switch_us: None,
            hold_off_until_us: 0,
            starts: VecDeque::new(),
            restore_until_us: 0,
            window: None,
            slack_seen: [(0, 0); 2],
            slack_baseline: [None; 2],
            slack_fell: [false; 2],
            snapshot: LateSnapshot {
                enabled: true,
                ..LateSnapshot::default()
            },
        }
    }

    pub const fn snapshot(&self) -> LateSnapshot {
        self.snapshot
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
            (Phase::Steady, Parent::Secondary) => (true, self.config.demote_primary),
            (Phase::Overlap { .. }, _) => (true, false),
        };
        Desired {
            secondary_full,
            primary_demoted,
            primary_restore: !primary_demoted && now_us < self.restore_until_us,
        }
    }

    fn measure(&self, pairs: &[PairHeads], now_us: u64) -> Measure {
        let (full, other) = (self.full.index(), self.full.other().index());
        let recent = |at_us: u64, within_us: u64| at_us > 0 && now_us.saturating_sub(at_us) <= within_us;
        let mut measure = Measure::default();
        for pair in pairs {
            let (f, o): (&FeedHead, &FeedHead) = (&pair.heads[full], &pair.heads[other]);
            if !recent(f.last_source_us, SOURCES_RECENT_US) {
                continue;
            }
            measure.full_last_source_us = measure.full_last_source_us.max(f.last_source_us);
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
            let mut newest: Option<(u64, u64)> = None;
            if o.has_head && o.epoch == epoch {
                newest = Some((o.head_deadline_us, o.head));
            }
            if advert && o.advert_epoch == epoch {
                newest = Some(newest.map_or((o.advert_deadline_us, o.advert_object), |(deadline, object)| {
                    (deadline.max(o.advert_deadline_us), object.max(o.advert_object))
                }));
            }
            let Some((other_deadline, other_object)) = newest else {
                continue;
            };
            let trail = other_deadline as i64 - f.source_head_deadline_us as i64;
            measure.trail_us = Some(measure.trail_us.map_or(trail, |t: i64| t.max(trail)));
            // How far the other moved: its newest part's number.
            measure.other_advances += other_object;
        }
        measure
    }

    /// Each parent's mean slack over this tick's new objects, on the
    /// streams measured; and whether both fell below their baselines by
    /// more than the trail together.
    fn both_slack_fell(&mut self, pairs: &[PairHeads], measured: bool) -> bool {
        let mut sums = [(0_i64, 0_u64); 2];
        for pair in pairs {
            for (index, head) in pair.heads.iter().enumerate() {
                sums[index].0 = sums[index].0.wrapping_add(head.slack_sum_us);
                sums[index].1 = sums[index].1.wrapping_add(head.slack_n);
            }
        }
        let mut means = [None; 2];
        for index in 0..2 {
            let (sum, n) = sums[index];
            let (seen_sum, seen_n) = self.slack_seen[index];
            self.slack_seen[index] = (sum, n);
            let objects = n.wrapping_sub(seen_n);
            if objects == 0 || objects > 1 << 20 {
                continue;
            }
            let mean = sum.wrapping_sub(seen_sum) / objects as i64;
            means[index] = Some(mean);
            if let Some(base) = self.slack_baseline[index] {
                self.slack_fell[index] = mean < base - self.config.trail_us as i64;
            }
        }
        let both = measured && self.slack_fell[0] && self.slack_fell[1];
        // The baselines move slowly, and not while a parent runs late.
        for index in 0..2 {
            if let (Some(mean), false) = (means[index], self.slack_fell[index]) {
                let base = self.slack_baseline[index].get_or_insert(mean);
                *base += (mean - *base) / 32;
            }
        }
        both
    }

    /// One tick: what the feeds of the two parents show now (heads[0] the
    /// primary's, heads[1] the secondary's).
    pub fn tick(&mut self, pairs: &[PairHeads], now_us: u64) {
        let measure = self.measure(pairs, now_us);
        let both = self.both_slack_fell(pairs, measure.trail_us.is_some());
        if both && !self.both_late {
            self.snapshot.both_late += 1;
        }
        self.both_late = both;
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
        // Promote while late (no demotion): the primary stays full; the
        // secondary goes back once the primary is on time again.
        if self.full == Parent::Secondary && !self.config.demote_primary {
            self.steady_kept_primary(measure, now_us);
            return;
        }
        let Some(trail) = measure.trail_us else {
            self.reset_detection();
            return;
        };
        self.snapshot.measured_ticks += 1;
        self.snapshot.trail_us = trail;
        self.snapshot.max_trail_us = self.snapshot.max_trail_us.max(trail);
        self.advances.push_back((now_us, measure.other_advances));
        while self.advances.len() > 2
            && self
                .advances
                .get(1)
                .is_some_and(|(at, _)| now_us.saturating_sub(*at) >= self.config.sustain_us)
        {
            self.advances.pop_front();
        }
        if trail > self.config.trail_us as i64 {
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
        let sustained = self
            .late_since_us
            .is_some_and(|since| now_us.saturating_sub(since) >= self.config.sustain_us);
        if !sustained || parts < self.config.min_parts {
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
        self.snapshot.last_detected_us = now_us;
        self.snapshot.last_first_source_us = 0;
        self.snapshot.last_caught_up_us = 0;
        self.snapshot.last_trail_at_detection_us = trail;
        self.starts.push_back(now_us);
        let to = self.full.other();
        self.window = Some((to, trail.max(0) as u64 + REPLAY_MARGIN_US));
        if to == Parent::Primary {
            self.restore_until_us = now_us + RESTORE_REPEAT_US;
        }
        self.phase = Phase::Overlap { since_us: now_us, to };
        self.reset_detection();
    }

    /// Switched to the secondary with the primary kept full: back to the
    /// primary once its newest part has not trailed for `hold`.
    fn steady_kept_primary(&mut self, measure: Measure, now_us: u64) {
        let _ = measure;
        if self
            .last_switch_us
            .is_some_and(|at| now_us.saturating_sub(at) >= self.config.hold_us)
        {
            self.snapshot.demoted += 1;
            self.set_full(Parent::Primary, now_us);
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
            // The streams the old parent sent in full.
            if old.last_source_us == 0 || now_us.saturating_sub(old.last_source_us) > REPAIR_ONLY_AFTER_US {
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
        let snapshot = switch.snapshot();
        assert_eq!(snapshot.promoted, 0, "{snapshot:?}");
        assert_eq!(snapshot.both_late, 1, "{snapshot:?}");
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
