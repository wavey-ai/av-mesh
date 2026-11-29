use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

/// Lowest outbound limit for the Linode dedicated plan used by Needletail.
pub const DEFAULT_EGRESS_CAPACITY_BPS: u64 = 4_000_000_000;
pub const DEFAULT_ADMISSION_PERCENT: u8 = 85;
pub const DEFAULT_RECOVERY_PERCENT: u8 = 75;
pub const DEFAULT_WINDOW_SECONDS: u64 = 10;
pub const DEFAULT_MIN_SUSTAINED_SECONDS: u64 = 3;
pub const DEFAULT_SESSION_IDLE_SECONDS: u64 = 60;
pub const DEFAULT_MAX_SESSIONS: usize = 100_000;

const RESETTING_EPOCH: u64 = u64::MAX;
const UNSET_SECOND: u64 = u64::MAX;
const EVALUATING_SECOND: u64 = u64::MAX - 1;
const UNSET_PRUNE_MS: u64 = u64::MAX;
const SESSION_PRUNE_INTERVAL_MS: u64 = 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeAdmissionConfig {
    pub capacity_bps: u64,
    pub admission_percent: u8,
    pub recovery_percent: u8,
    pub window_seconds: u64,
    pub min_sustained_seconds: u64,
    pub session_idle_seconds: u64,
    pub max_sessions: usize,
}

impl Default for EdgeAdmissionConfig {
    fn default() -> Self {
        Self {
            capacity_bps: DEFAULT_EGRESS_CAPACITY_BPS,
            admission_percent: DEFAULT_ADMISSION_PERCENT,
            recovery_percent: DEFAULT_RECOVERY_PERCENT,
            window_seconds: DEFAULT_WINDOW_SECONDS,
            min_sustained_seconds: DEFAULT_MIN_SUSTAINED_SECONDS,
            session_idle_seconds: DEFAULT_SESSION_IDLE_SECONDS,
            max_sessions: DEFAULT_MAX_SESSIONS,
        }
    }
}

impl EdgeAdmissionConfig {
    pub fn normalized(mut self) -> Self {
        self.capacity_bps = self.capacity_bps.max(1);
        self.admission_percent = self.admission_percent.clamp(1, 100);
        self.recovery_percent = self
            .recovery_percent
            .clamp(1, self.admission_percent.saturating_sub(1).max(1));
        self.window_seconds = self.window_seconds.max(1);
        self.min_sustained_seconds = self.min_sustained_seconds.clamp(1, self.window_seconds);
        self.session_idle_seconds = self.session_idle_seconds.max(1);
        self.max_sessions = self.max_sessions.max(1);
        self
    }

    fn admission_bps(self) -> u64 {
        percent_of(self.capacity_bps, self.admission_percent)
    }

    fn recovery_bps(self) -> u64 {
        percent_of(self.capacity_bps, self.recovery_percent)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeAdmissionSnapshot {
    pub capacity_bps: u64,
    pub observed_bps: u64,
    pub admission_bps: u64,
    pub recovery_bps: u64,
    pub observation_seconds: u64,
    pub window_seconds: u64,
    pub overloaded: bool,
    pub rejected_requests: u64,
    pub active_sessions: u64,
    pub admitted_sessions: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlaybackAdmission {
    Anonymous,
    Admitted,
    Existing,
    Rejected,
}

#[derive(Debug, Clone)]
pub struct EdgeAdmission {
    inner: Arc<EdgeAdmissionInner>,
}

#[derive(Debug)]
struct EdgeAdmissionInner {
    config: EdgeAdmissionConfig,
    started: Instant,
    window: AtomicRollingEgressWindow,
    overloaded: AtomicBool,
    last_eval_second: AtomicU64,
    prior_window_bytes: AtomicU64,
    prior_obs_seconds: AtomicU64,
    rejected_requests: AtomicU64,
    admitted_sessions: AtomicU64,
    last_prune_ms: AtomicU64,
    sessions: DashMap<String, u64>,
}

impl Default for EdgeAdmission {
    fn default() -> Self {
        Self::new(EdgeAdmissionConfig::default())
    }
}

impl EdgeAdmission {
    pub fn new(config: EdgeAdmissionConfig) -> Self {
        let config = config.normalized();
        Self {
            inner: Arc::new(EdgeAdmissionInner {
                window: AtomicRollingEgressWindow::new(config.window_seconds),
                config,
                started: Instant::now(),
                overloaded: AtomicBool::new(false),
                last_eval_second: AtomicU64::new(UNSET_SECOND),
                prior_window_bytes: AtomicU64::new(0),
                prior_obs_seconds: AtomicU64::new(1),
                rejected_requests: AtomicU64::new(0),
                admitted_sessions: AtomicU64::new(0),
                last_prune_ms: AtomicU64::new(UNSET_PRUNE_MS),
                sessions: DashMap::new(),
            }),
        }
    }

    pub fn record_bytes(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let second = self.inner.started.elapsed().as_secs();
        let current_bucket_bytes = self.inner.window.record(second, bytes as u64);
        if self.inner.last_eval_second.load(Ordering::Acquire) != second {
            self.refresh_overloaded_on_tick(second);
        } else if !self.inner.overloaded.load(Ordering::Relaxed) {
            let prior_bytes = self.inner.prior_window_bytes.load(Ordering::Relaxed);
            let obs_seconds = self.inner.prior_obs_seconds.load(Ordering::Relaxed).max(1);
            if obs_seconds >= self.inner.config.min_sustained_seconds {
                let observed_bps = prior_bytes
                    .saturating_add(current_bucket_bytes)
                    .saturating_mul(8)
                    / obs_seconds;
                if observed_bps >= self.inner.config.admission_bps() {
                    self.inner.overloaded.store(true, Ordering::Relaxed);
                }
            }
        }
    }

    pub fn is_overloaded(&self) -> bool {
        let second = self.inner.started.elapsed().as_secs();
        self.overloaded_at(second)
    }

    pub fn snapshot(&self) -> EdgeAdmissionSnapshot {
        let second = self.inner.started.elapsed().as_secs();
        self.snapshot_at(second)
    }

    pub fn record_rejection(&self) {
        self.inner.rejected_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn admit_playback(&self, session_id: Option<&str>) -> PlaybackAdmission {
        let elapsed = self.inner.started.elapsed();
        let second = elapsed.as_secs();
        let overloaded = self.overloaded_at(second);
        let elapsed_ms = elapsed.as_millis().min(u128::from(u64::MAX)) as u64;
        self.admit_playback_at(session_id, overloaded, elapsed_ms)
    }

    fn overloaded_at(&self, second: u64) -> bool {
        if self.inner.last_eval_second.load(Ordering::Acquire) == second {
            return self.inner.overloaded.load(Ordering::Relaxed);
        }
        self.refresh_overloaded_on_tick(second)
    }

    fn refresh_overloaded_on_tick(&self, second: u64) -> bool {
        loop {
            let last = self.inner.last_eval_second.load(Ordering::Acquire);
            if last == second {
                let overloaded = self.inner.overloaded.load(Ordering::Relaxed);
                if !overloaded {
                    let (prior_bytes, current_bytes, observation_seconds, _) = self
                        .inner
                        .window
                        .rate_parts(second, self.inner.config.window_seconds);
                    let observed_bps = if observation_seconds == 0 {
                        0
                    } else {
                        prior_bytes
                            .saturating_add(current_bytes)
                            .saturating_mul(8)
                            / observation_seconds
                    };
                    if observation_seconds >= self.inner.config.min_sustained_seconds
                        && observed_bps >= self.inner.config.admission_bps()
                    {
                        self.inner.overloaded.store(true, Ordering::Relaxed);
                        return true;
                    }
                }
                return overloaded;
            }
            if last == EVALUATING_SECOND {
                std::hint::spin_loop();
                continue;
            }
            if last != UNSET_SECOND && second < last {
                return self.inner.overloaded.load(Ordering::Relaxed);
            }
            if self
                .inner
                .last_eval_second
                .compare_exchange(last, EVALUATING_SECOND, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                let (prior_bytes, current_bytes, observation_seconds, prior_obs_seconds) = self
                    .inner
                    .window
                    .rate_parts(second, self.inner.config.window_seconds);
                let observed_bps = if observation_seconds == 0 {
                    0
                } else {
                    prior_bytes
                        .saturating_add(current_bytes)
                        .saturating_mul(8)
                        / observation_seconds
                };
                let overloaded = self.evaluate_overloaded(observed_bps, observation_seconds);
                self.inner.overloaded.store(overloaded, Ordering::Relaxed);
                self.inner
                    .prior_window_bytes
                    .store(prior_bytes, Ordering::Relaxed);
                self.inner
                    .prior_obs_seconds
                    .store(prior_obs_seconds, Ordering::Relaxed);
                self.inner.last_eval_second.store(second, Ordering::Release);
                return overloaded;
            }
        }
    }

    fn evaluate_overloaded(&self, observed_bps: u64, observation_seconds: u64) -> bool {
        let admission_bps = self.inner.config.admission_bps();
        let recovery_bps = self.inner.config.recovery_bps();
        let was_overloaded = self.inner.overloaded.load(Ordering::Relaxed);
        if was_overloaded {
            observed_bps >= recovery_bps
        } else {
            observation_seconds >= self.inner.config.min_sustained_seconds
                && observed_bps >= admission_bps
        }
    }

    fn snapshot_at(&self, second: u64) -> EdgeAdmissionSnapshot {
        let (prior_bytes, current_bytes, observation_seconds, _) = self
            .inner
            .window
            .rate_parts(second, self.inner.config.window_seconds);
        let observed_bps = if observation_seconds == 0 {
            0
        } else {
            prior_bytes
                .saturating_add(current_bytes)
                .saturating_mul(8)
                / observation_seconds
        };
        let admission_bps = self.inner.config.admission_bps();
        let recovery_bps = self.inner.config.recovery_bps();
        let overloaded = self.evaluate_overloaded(observed_bps, observation_seconds);
        self.inner.overloaded.store(overloaded, Ordering::Relaxed);

        let active_sessions = self.active_sessions_at(
            self.inner
                .started
                .elapsed()
                .as_millis()
                .min(u128::from(u64::MAX)) as u64,
        );

        EdgeAdmissionSnapshot {
            capacity_bps: self.inner.config.capacity_bps,
            observed_bps,
            admission_bps,
            recovery_bps,
            observation_seconds,
            window_seconds: self.inner.config.window_seconds,
            overloaded,
            rejected_requests: self.inner.rejected_requests.load(Ordering::Relaxed),
            active_sessions,
            admitted_sessions: self.inner.admitted_sessions.load(Ordering::Relaxed),
        }
    }

    fn admit_playback_at(
        &self,
        session_id: Option<&str>,
        overloaded: bool,
        elapsed_ms: u64,
    ) -> PlaybackAdmission {
        let Some(session_id) = session_id else {
            return if overloaded {
                PlaybackAdmission::Rejected
            } else {
                PlaybackAdmission::Anonymous
            };
        };

        self.maybe_prune_sessions(elapsed_ms);

        let idle_ms = self.inner.config.session_idle_seconds.saturating_mul(1_000);
        if let Some(mut last_seen_ms) = self.inner.sessions.get_mut(session_id) {
            if elapsed_ms.saturating_sub(*last_seen_ms) < idle_ms {
                *last_seen_ms = elapsed_ms;
                return PlaybackAdmission::Existing;
            }
            drop(last_seen_ms);
            self.inner.sessions.remove_if(session_id, |_, last_seen| {
                elapsed_ms.saturating_sub(*last_seen) >= idle_ms
            });
        }

        if overloaded {
            return PlaybackAdmission::Rejected;
        }

        if self.inner.sessions.len() >= self.inner.config.max_sessions {
            self.prune_sessions_now(elapsed_ms);
            if self.inner.sessions.len() >= self.inner.config.max_sessions {
                let oldest = self
                    .inner
                    .sessions
                    .iter()
                    .min_by_key(|entry| *entry.value())
                    .map(|entry| entry.key().clone());
                if let Some(oldest) = oldest {
                    self.inner.sessions.remove(&oldest);
                }
            }
        }

        match self.inner.sessions.entry(session_id.to_owned()) {
            dashmap::mapref::entry::Entry::Occupied(mut occupied) => {
                let expired = elapsed_ms.saturating_sub(*occupied.get()) >= idle_ms;
                occupied.insert(elapsed_ms);
                if expired {
                    self.inner.admitted_sessions.fetch_add(1, Ordering::Relaxed);
                    PlaybackAdmission::Admitted
                } else {
                    PlaybackAdmission::Existing
                }
            }
            dashmap::mapref::entry::Entry::Vacant(vacant) => {
                vacant.insert(elapsed_ms);
                self.inner.admitted_sessions.fetch_add(1, Ordering::Relaxed);
                PlaybackAdmission::Admitted
            }
        }
    }

    fn active_sessions_at(&self, elapsed_ms: u64) -> u64 {
        self.maybe_prune_sessions(elapsed_ms);
        self.inner.sessions.len().min(u64::MAX as usize) as u64
    }

    fn maybe_prune_sessions(&self, now_ms: u64) {
        let last = self.inner.last_prune_ms.load(Ordering::Relaxed);
        if last != UNSET_PRUNE_MS && now_ms.saturating_sub(last) < SESSION_PRUNE_INTERVAL_MS {
            return;
        }
        if self
            .inner
            .last_prune_ms
            .compare_exchange(last, now_ms, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
        {
            self.prune_sessions_now(now_ms);
        }
    }

    fn prune_sessions_now(&self, now_ms: u64) {
        let idle_ms = self.inner.config.session_idle_seconds.saturating_mul(1_000);
        self.inner
            .sessions
            .retain(|_, last_seen_ms| now_ms.saturating_sub(*last_seen_ms) < idle_ms);
        self.inner.last_prune_ms.store(now_ms, Ordering::Release);
    }

    #[cfg(test)]
    fn record_bytes_at(&self, second: u64, bytes: u64) {
        self.inner.window.record(second, bytes);
    }
}

#[derive(Debug)]
struct AtomicEgressBucket {
    /// `0` = unused, `second + 1` = active bucket for `second`, `u64::MAX` = rollover in progress.
    epoch: AtomicU64,
    bytes: AtomicU64,
}

impl Default for AtomicEgressBucket {
    fn default() -> Self {
        Self {
            epoch: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }
    }
}

#[derive(Debug)]
struct AtomicRollingEgressWindow {
    buckets: Box<[AtomicEgressBucket]>,
}

impl AtomicRollingEgressWindow {
    fn new(window_seconds: u64) -> Self {
        let len = usize::try_from(window_seconds.max(1)).unwrap_or(1);
        let buckets = (0..len)
            .map(|_| AtomicEgressBucket::default())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self { buckets }
    }

    fn record(&self, second: u64, bytes: u64) -> u64 {
        let target_epoch = second.saturating_add(1).min(RESETTING_EPOCH - 1);
        let idx = (second % self.buckets.len() as u64) as usize;
        let bucket = &self.buckets[idx];
        loop {
            let current = bucket.epoch.load(Ordering::Acquire);
            if current == target_epoch {
                return bucket
                    .bytes
                    .fetch_add(bytes, Ordering::Relaxed)
                    .saturating_add(bytes);
            }
            if current == RESETTING_EPOCH {
                std::hint::spin_loop();
                continue;
            }
            if current > target_epoch {
                return bucket.bytes.load(Ordering::Relaxed);
            }
            if bucket
                .epoch
                .compare_exchange(current, RESETTING_EPOCH, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                bucket.bytes.store(bytes, Ordering::Relaxed);
                bucket.epoch.store(target_epoch, Ordering::Release);
                return bytes;
            }
        }
    }

    fn rate_parts(&self, second: u64, window_seconds: u64) -> (u64, u64, u64, u64) {
        let oldest = second.saturating_sub(window_seconds.saturating_sub(1));
        let mut min_sec: Option<u64> = None;
        let mut min_prior_sec: Option<u64> = None;
        let mut prior_bytes: u64 = 0;
        let mut current_bytes: u64 = 0;

        for bucket in &self.buckets {
            let (ep, b) = loop {
                let ep1 = bucket.epoch.load(Ordering::Acquire);
                if ep1 == 0 {
                    break (0, 0);
                }
                if ep1 == RESETTING_EPOCH {
                    std::hint::spin_loop();
                    continue;
                }
                let b = bucket.bytes.load(Ordering::Relaxed);
                let ep2 = bucket.epoch.load(Ordering::Acquire);
                if ep1 == ep2 {
                    break (ep1, b);
                }
            };
            if ep == 0 || b == 0 {
                continue;
            }
            let sec = ep - 1;
            if sec >= oldest && sec <= second {
                min_sec = Some(min_sec.map_or(sec, |min| min.min(sec)));
                if sec == second {
                    current_bytes = current_bytes.saturating_add(b);
                } else {
                    prior_bytes = prior_bytes.saturating_add(b);
                    min_prior_sec = Some(min_prior_sec.map_or(sec, |min| min.min(sec)));
                }
            }
        }

        let observation_seconds = match min_sec {
            Some(first) => second
                .saturating_sub(first)
                .saturating_add(1)
                .min(window_seconds),
            None => 0,
        };
        let prior_obs_seconds = match min_prior_sec {
            Some(first) => second
                .saturating_sub(first)
                .saturating_add(1)
                .min(window_seconds),
            None => 1,
        };
        (prior_bytes, current_bytes, observation_seconds, prior_obs_seconds)
    }
}

fn percent_of(value: u64, percent: u8) -> u64 {
    value.saturating_mul(u64::from(percent)).saturating_div(100)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn admission() -> EdgeAdmission {
        EdgeAdmission::new(EdgeAdmissionConfig {
            capacity_bps: 1_000,
            admission_percent: 80,
            recovery_percent: 60,
            window_seconds: 4,
            min_sustained_seconds: 3,
            session_idle_seconds: 5,
            max_sessions: 2,
        })
    }

    #[test]
    fn rejects_only_after_sustained_high_egress() {
        let admission = admission();
        admission.record_bytes_at(0, 100);
        admission.record_bytes_at(1, 100);
        assert!(!admission.snapshot_at(1).overloaded);

        admission.record_bytes_at(2, 100);
        let snapshot = admission.snapshot_at(2);
        assert_eq!(snapshot.observed_bps, 800);
        assert_eq!(snapshot.observation_seconds, 3);
        assert!(snapshot.overloaded);
    }

    #[test]
    fn hysteresis_keeps_rejecting_until_recovery_boundary() {
        let admission = admission();
        for second in 0..3 {
            admission.record_bytes_at(second, 100);
        }
        assert!(admission.snapshot_at(2).overloaded);

        assert!(admission.snapshot_at(3).overloaded);
        assert!(!admission.snapshot_at(4).overloaded);
    }

    #[test]
    fn old_buckets_leave_the_bounded_window() {
        let admission = admission();
        admission.record_bytes_at(0, 1_000);
        admission.record_bytes_at(10, 10);
        let snapshot = admission.snapshot_at(10);
        assert_eq!(snapshot.observed_bps, 80);
        assert_eq!(snapshot.observation_seconds, 1);
        assert!(!snapshot.overloaded);
    }

    #[test]
    fn config_keeps_recovery_at_or_below_admission() {
        let config = EdgeAdmissionConfig {
            capacity_bps: 0,
            admission_percent: 0,
            recovery_percent: 100,
            window_seconds: 0,
            min_sustained_seconds: 100,
            session_idle_seconds: 0,
            max_sessions: 0,
        }
        .normalized();
        assert_eq!(config.capacity_bps, 1);
        assert_eq!(config.admission_percent, 1);
        assert_eq!(config.recovery_percent, 1);
        assert_eq!(config.window_seconds, 1);
        assert_eq!(config.min_sustained_seconds, 1);
        assert_eq!(config.session_idle_seconds, 1);
        assert_eq!(config.max_sessions, 1);
    }

    #[test]
    fn preserves_admitted_sessions_during_overload() {
        let admission = admission();
        assert_eq!(
            admission.admit_playback_at(Some("existing"), false, 0),
            PlaybackAdmission::Admitted
        );
        assert_eq!(
            admission.admit_playback_at(Some("existing"), true, 1_000),
            PlaybackAdmission::Existing
        );
        assert_eq!(
            admission.admit_playback_at(Some("new"), true, 1_000),
            PlaybackAdmission::Rejected
        );
        assert_eq!(
            admission.admit_playback_at(None, true, 1_000),
            PlaybackAdmission::Rejected
        );
    }

    #[test]
    fn expires_idle_sessions_and_bounds_the_registry() {
        let admission = admission();
        admission.admit_playback_at(Some("one"), false, 0);
        admission.admit_playback_at(Some("two"), false, 1_000);
        admission.admit_playback_at(Some("three"), false, 2_000);
        assert_eq!(admission.active_sessions_at(2_000), 2);
        assert_eq!(
            admission.admit_playback_at(Some("one"), true, 2_000),
            PlaybackAdmission::Rejected
        );
        assert_eq!(admission.active_sessions_at(7_000), 0);
    }

    #[test]
    fn expired_session_rejected_even_between_prune_ticks() {
        let admission = admission();
        assert_eq!(
            admission.admit_playback_at(Some("stale"), false, 0),
            PlaybackAdmission::Admitted
        );
        // Advance prune timestamp to 4_500ms so the next request at 5_200ms skips full prune.
        assert_eq!(admission.active_sessions_at(4_500), 1);
        assert_eq!(
            admission.admit_playback_at(Some("stale"), true, 5_200),
            PlaybackAdmission::Rejected
        );
    }
}
