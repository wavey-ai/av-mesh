//! rm/place3: what heavy work costs this edge, learnt from what it
//! measures, and the legs admitted since its last measurement.
//!
//! Place240's model put every 247 Mbit/s UDP viewer at about 100
//! thousandths of a CPU. On cmpd9's 2-vCPU edges (cmpd9-analysis §2):
//! holding the stream with no viewer cost about 1,050, the FIRST viewer
//! added about 500 (the video tee's repair encoding, which runs only while
//! the stream has clients), and each further viewer about 80. So the edge
//! learns three figures from its own busy time, each with the model as its
//! floor:
//!
//! - the baseline: busy time holding its heavy streams with no heavy leg;
//! - the first leg of a lane: busy with exactly one leg (of that lane)
//!   less the baseline;
//! - a further leg of a lane: busy with `n >= 2` legs all of that lane,
//!   less the baseline and the first leg, over `n - 1`.
//!
//! Legs' costs are kept at the model's reference rate (scaled by their
//! streams' rate). A sample is taken only once the legs have not changed
//! for [`SETTLE`] (the measurement covers the seconds before it), and is
//! smoothed. A new leg is judged by the measured busy time (with the legs
//! admitted since it was measured, [`Recent`]) plus its own marginal cost:
//! the first leg's cost where its stream has no leg of the lane yet, a
//! further leg's otherwise. Bytes and measured busy time only, never media
//! kinds.

use crate::heavy::{CostModel, Lane, REFERENCE_BPS};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};

/// The legs must have stayed the same this long before a sample.
pub(crate) const SETTLE: Duration = Duration::from_millis(2_500);
/// The weight of a new sample.
const ALPHA: f64 = 0.3;
/// A leg admitted counts on top of the measured busy time this long.
pub(crate) const RECENT_FOR: Duration = Duration::from_millis(2_500);

/// What the next leg of each lane would add (its stream's first leg of the
/// lane, or a further one, as the edge holds them now), thousandths of one
/// CPU at the model's reference rate: the `heavy` advert's `lanes`, by which
/// the entry prices a session at this edge.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LaneCosts {
    pub(crate) udp_fast: u32,
    pub(crate) udp_cache: u32,
    pub(crate) http: u32,
}

impl LaneCosts {
    pub(crate) fn of(&self, lane: Lane) -> u32 {
        match lane {
            Lane::UdpFast => self.udp_fast,
            Lane::UdpCache => self.udp_cache,
            Lane::Http => self.http,
        }
    }
}

pub(crate) const LANES: [Lane; 3] = [Lane::UdpFast, Lane::UdpCache, Lane::Http];

fn index(lane: Lane) -> usize {
    match lane {
        Lane::UdpFast => 0,
        Lane::UdpCache => 1,
        Lane::Http => 2,
    }
}

fn scaled(permille: u32, bps: u64) -> u32 {
    (u128::from(permille) * u128::from(bps) / u128::from(REFERENCE_BPS)).min(u128::from(u32::MAX)) as u32
}

/// The learner (see the module).
#[derive(Debug, Default, Clone)]
pub(crate) struct CostLearner {
    baseline: Option<f64>,
    first: [Option<f64>; 3],
    further: [Option<f64>; 3],
    shape: Option<([u64; 3], Instant)>,
    samples: u64,
}

impl CostLearner {
    /// One look: the measured busy time (thousandths of one CPU), the heavy
    /// legs by lane (fast, cache, HTTP), the mean rate of those legs'
    /// streams (of the streams held, with none), and whether any heavy
    /// stream is held.
    pub(crate) fn observe(&mut self, measured: u32, legs: [u64; 3], bps: u64, holding: bool, now: Instant) {
        if !holding {
            self.shape = None;
            return;
        }
        match self.shape {
            Some((shape, _)) if shape == legs => {}
            _ => {
                self.shape = Some((legs, now));
                return;
            }
        }
        let Some((_, since)) = self.shape else {
            return;
        };
        if now.saturating_duration_since(since) < SETTLE {
            return;
        }
        let measured = f64::from(measured);
        let total: u64 = legs.iter().sum();
        let smooth = |old: Option<f64>, new: f64| Some(old.map_or(new, |old| old + ALPHA * (new - old)));
        if total == 0 {
            self.baseline = smooth(self.baseline, measured);
            self.samples += 1;
            return;
        }
        let (Some(baseline), true) = (self.baseline, bps > 0) else {
            return;
        };
        let to_reference = |cost: f64| cost * REFERENCE_BPS as f64 / bps as f64;
        let lanes: Vec<usize> = (0..3).filter(|lane| legs[*lane] > 0).collect();
        let [lane] = lanes[..] else {
            return;
        };
        let above = (measured - baseline).max(0.0);
        if legs[lane] == 1 {
            self.first[lane] = smooth(self.first[lane], to_reference(above));
            self.samples += 1;
        } else if let Some(first) = self.first[lane] {
            let first = first * bps as f64 / REFERENCE_BPS as f64;
            let further = (above - first).max(0.0) / (legs[lane] - 1) as f64;
            self.further[lane] = smooth(self.further[lane], to_reference(further));
            self.samples += 1;
        }
    }

    /// The busy time holding the heavy streams with no heavy leg, if seen.
    pub(crate) fn baseline(&self) -> Option<u32> {
        self.baseline.map(|cost| cost.round() as u32)
    }

    fn learnt(value: Option<f64>) -> Option<u32> {
        value.map(|cost| cost.round().min(f64::from(u32::MAX)) as u32)
    }

    /// The learnt cost of a stream's first leg of `lane`, at the reference
    /// rate (no floor).
    pub(crate) fn first(&self, lane: Lane) -> Option<u32> {
        Self::learnt(self.first[index(lane)])
    }

    /// The learnt cost of a further leg of `lane`, at the reference rate.
    pub(crate) fn further(&self, lane: Lane) -> Option<u32> {
        Self::learnt(self.further[index(lane)])
    }

    pub(crate) fn samples(&self) -> u64 {
        self.samples
    }

    /// What one more leg of `lane` of a stream at `bps` adds, where the
    /// stream has `held` legs of the lane: the first leg's cost or a
    /// further one's, each at least the model's.
    pub(crate) fn marginal(&self, floor: &CostModel, lane: Lane, held: u64, bps: u64) -> u32 {
        let learnt = if held == 0 { self.first(lane) } else { self.further(lane) };
        let model = floor.session(lane, bps);
        learnt.map_or(model, |learnt| scaled(learnt, bps).max(model))
    }

    /// The learnt cost of `legs` legs of `lane` of one stream at `bps`
    /// (the first and the further ones), each at least the model's.
    pub(crate) fn legs_cost(&self, floor: &CostModel, lane: Lane, legs: u64, bps: u64) -> u32 {
        if legs == 0 {
            return 0;
        }
        let first = self.marginal(floor, lane, 0, bps);
        let further = self.marginal(floor, lane, 1, bps);
        first.saturating_add(further.saturating_mul(legs.saturating_sub(1).min(u64::from(u32::MAX)) as u32))
    }
}

/// The heavy legs admitted lately, with their costs: counted on top of a
/// measured busy time that may not show them yet.
#[derive(Debug, Default)]
pub(crate) struct Recent {
    admitted: Vec<(Instant, u32)>,
}

impl Recent {
    pub(crate) fn push(&mut self, now: Instant, cost: u32) {
        self.admitted.push((now, cost));
    }

    pub(crate) fn since(&mut self, now: Instant) -> u32 {
        self.admitted
            .retain(|(at, _)| now.saturating_duration_since(*at) < RECENT_FOR);
        self.admitted
            .iter()
            .fold(0_u32, |sum, (_, cost)| sum.saturating_add(*cost))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn feed(learner: &mut CostLearner, at: &mut Instant, busy: u32, legs: u64, seconds: u64) {
        for _ in 0..seconds {
            *at += Duration::from_secs(1);
            learner.observe(busy, [legs, 0, 0], 247_000_000, true, *at);
        }
    }

    /// rm/place3 (5): fed cmpd9's busy times at 247 Mbit/s (1,050 holding
    /// the stream, +500 for the first viewer, +80 for each further one),
    /// the learner finds each figure; the next leg's marginal cost is the
    /// first leg's with no viewer and a further leg's (the model, 103, its
    /// floor over 80) after it, so a 2-vCPU edge (budget 1,700) takes a
    /// second viewer at 247 (1,550 + 103) and its cost is not counted
    /// twice; a change of legs is not sampled before it settles.
    #[test]
    fn the_learner_finds_the_stream_the_first_leg_and_a_further_leg() {
        let bps = 247_000_000;
        let floor = CostModel::default();
        let busy = |legs: u64| match legs {
            0 => 1_050,
            legs => 1_550 + 80 * (legs as u32 - 1),
        };
        let mut learner = CostLearner::default();
        let mut at = Instant::now();
        assert_eq!(learner.marginal(&floor, Lane::UdpFast, 0, bps), floor.session(Lane::UdpFast, bps));
        feed(&mut learner, &mut at, busy(0), 0, 6);
        assert_eq!(learner.baseline(), Some(1_050));
        feed(&mut learner, &mut at, busy(1), 1, 2);
        assert_eq!(learner.first(Lane::UdpFast), None, "not settled yet");
        feed(&mut learner, &mut at, busy(1), 1, 12);
        let first = learner.marginal(&floor, Lane::UdpFast, 0, bps);
        assert!(first.abs_diff(500) <= 5, "{first}");
        feed(&mut learner, &mut at, busy(3), 3, 14);
        let further = learner.further(Lane::UdpFast).map(|cost| scaled(cost, bps)).unwrap();
        assert!(further.abs_diff(80) <= 3, "{further}");
        let marginal = learner.marginal(&floor, Lane::UdpFast, 1, bps);
        assert_eq!(marginal, floor.session(Lane::UdpFast, bps), "the model is the floor");
        assert!(busy(1) + marginal <= 1_700, "a second viewer fits");
        let three = learner.legs_cost(&floor, Lane::UdpFast, 3, bps);
        assert!(three.abs_diff(500 + 2 * 103) <= 6, "{three}");
    }

    /// A lane that costs the model's or less is the model's.
    #[test]
    fn a_cheaper_measurement_leaves_the_model() {
        let bps = 247_000_000;
        let floor = CostModel::default();
        let mut learner = CostLearner::default();
        let mut at = Instant::now();
        feed(&mut learner, &mut at, 900, 0, 6);
        feed(&mut learner, &mut at, 910, 1, 8);
        assert_eq!(learner.marginal(&floor, Lane::UdpFast, 0, bps), floor.session(Lane::UdpFast, bps));
    }

    #[test]
    fn legs_admitted_since_the_measurement_count_until_it_shows_them() {
        let t0 = Instant::now();
        let mut recent = Recent::default();
        recent.push(t0, 450);
        recent.push(t0 + Duration::from_millis(500), 450);
        assert_eq!(recent.since(t0 + Duration::from_secs(1)), 900);
        assert_eq!(recent.since(t0 + Duration::from_millis(2_700)), 450);
        assert_eq!(recent.since(t0 + Duration::from_secs(4)), 0);
    }
}
