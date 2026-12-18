//! Per-service keepalive, probe cadence, exponential backoff, circuit breaker,
//! update observation tracker, and clock abstraction.

use crate::process::runtime_record::now_unix_ms;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};

/// Startup readiness deadline (30 seconds).
pub const STARTUP_TIMEOUT_MS: u64 = 30_000;
/// Normal healthy probe cadence (60 seconds).
pub const NORMAL_PING_INTERVAL_MS: u64 = 60_000;
/// Fast re-probe cadence after a failed probe or during update observation (10 seconds).
pub const FAST_PING_INTERVAL_MS: u64 = 10_000;
/// Single probe timeout (5 seconds).
pub const PING_TIMEOUT_MS: u64 = 5_000;
/// Consecutive failed probes before declaring a service hung (3).
pub const MAX_CONSECUTIVE_PING_FAILURES: u32 = 3;
/// Graceful shutdown wait before verified fallback termination (15 seconds).
pub const GRACEFUL_STOP_TIMEOUT_MS: u64 = 15_000;
/// Continuous healthy duration required to reset backoff level (60 seconds).
pub const BACKOFF_RESET_HEALTHY_MS: u64 = 60_000;
/// Rolling circuit-breaker failure window (5 minutes).
pub const CIRCUIT_WINDOW_MS: u64 = 5 * 60 * 1000;
/// Number of failures within `CIRCUIT_WINDOW_MS` that trips the circuit breaker (10).
pub const CIRCUIT_FAILURE_THRESHOLD: usize = 10;
/// Cooldown before half-open single trial restart (15 minutes).
pub const CIRCUIT_COOLDOWN_MS: u64 = 15 * 60 * 1000;
/// Exponential backoff schedule in milliseconds (1s, 2s, 4s, 8s, 16s, 30s cap).
pub const BACKOFF_SCHEDULE_MS: &[u64] = &[1_000, 2_000, 4_000, 8_000, 16_000, 30_000];
/// Update observation continuous healthy duration (60 seconds).
pub const UPDATE_OBSERVATION_MS: u64 = 60_000;

/// Runtime lifecycle state of a supervised service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServiceState {
    Stopped,
    Starting,
    Running,
    Draining,
    Stopping,
    Backoff,
    CircuitOpen,
    Failed,
    OwnershipConflict,
}

/// Configurable health, probe, backoff, and circuit-breaker policy for a service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HealthPolicy {
    pub startup_timeout_ms: u64,
    pub normal_probe_interval_ms: u64,
    pub fast_probe_interval_ms: u64,
    pub probe_timeout_ms: u64,
    pub max_consecutive_probe_failures: u32,
    pub graceful_stop_timeout_ms: u64,
    pub backoff_reset_healthy_ms: u64,
    pub circuit_window_ms: u64,
    pub circuit_failure_threshold: usize,
    pub circuit_cooldown_ms: u64,
}

impl Default for HealthPolicy {
    fn default() -> Self {
        Self {
            startup_timeout_ms: STARTUP_TIMEOUT_MS,
            normal_probe_interval_ms: NORMAL_PING_INTERVAL_MS,
            fast_probe_interval_ms: FAST_PING_INTERVAL_MS,
            probe_timeout_ms: PING_TIMEOUT_MS,
            max_consecutive_probe_failures: MAX_CONSECUTIVE_PING_FAILURES,
            graceful_stop_timeout_ms: GRACEFUL_STOP_TIMEOUT_MS,
            backoff_reset_healthy_ms: BACKOFF_RESET_HEALTHY_MS,
            circuit_window_ms: CIRCUIT_WINDOW_MS,
            circuit_failure_threshold: CIRCUIT_FAILURE_THRESHOLD,
            circuit_cooldown_ms: CIRCUIT_COOLDOWN_MS,
        }
    }
}

/// Monotonic + wall-clock abstraction for deterministic supervision tests.
pub trait Clock: Send + Sync {
    fn now_unix_ms(&self) -> u64;
    fn monotonic_ms(&self) -> u64;
}

pub struct SystemClock {
    start: std::time::Instant,
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl SystemClock {
    pub fn new() -> Self {
        Self {
            start: std::time::Instant::now(),
        }
    }
}

impl Clock for SystemClock {
    fn now_unix_ms(&self) -> u64 {
        now_unix_ms()
    }

    fn monotonic_ms(&self) -> u64 {
        self.start.elapsed().as_millis() as u64
    }
}

pub struct MockClock {
    unix_ms: AtomicU64,
    mono_ms: AtomicU64,
}

impl MockClock {
    pub fn new(unix_ms: u64, mono_ms: u64) -> Self {
        Self {
            unix_ms: AtomicU64::new(unix_ms),
            mono_ms: AtomicU64::new(mono_ms),
        }
    }

    pub fn advance_ms(&self, delta: u64) {
        self.unix_ms.fetch_add(delta, Ordering::AcqRel);
        self.mono_ms.fetch_add(delta, Ordering::AcqRel);
    }

    pub fn set_unix_ms(&self, ms: u64) {
        self.unix_ms.store(ms, Ordering::Release);
    }
}

impl Clock for MockClock {
    fn now_unix_ms(&self) -> u64 {
        self.unix_ms.load(Ordering::Acquire)
    }

    fn monotonic_ms(&self) -> u64 {
        self.mono_ms.load(Ordering::Acquire)
    }
}

/// Classification of a service failure incident.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// Transient runtime crash, unexpected exit (including exit 0), or hung probe timeout.
    Retryable,
    /// Deterministic fatal error (bad config, lock/ownership conflict, incompatible schema/version).
    NonRetryable,
}

/// Outcome of recording a failure in `ServiceHealthTracker`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailureDecision {
    /// Ignored because the event belongs to a stale generation or was already counted.
    Ignored,
    /// Planned stop/drain/restart/upgrade; does not consume failure budget.
    PlannedNoBudget,
    /// Schedule automatic restart after `delay_ms` (exponential backoff).
    ScheduleBackoff {
        delay_ms: u64,
        next_retry_mono_ms: u64,
    },
    /// Circuit breaker tripped; wait cooldown before one half-open trial.
    CircuitOpened {
        retry_at_mono_ms: u64,
        retry_at_unix_ms: u64,
    },
    /// Non-retryable error; enter `Failed` and wait for operator intervention.
    EnterFailed,
}

/// Independent per-service health, probe, backoff, and circuit-breaker state machine.
#[derive(Debug, Clone)]
pub struct ServiceHealthTracker {
    pub state: ServiceState,
    pub policy: HealthPolicy,
    pub generation: Option<String>,
    counted_failure_generation: Option<String>,
    pub starting_since_mono_ms: Option<u64>,
    pub healthy_since_mono_ms: Option<u64>,
    pub last_probe_unix_ms: Option<u64>,
    pub next_probe_mono_ms: Option<u64>,
    pub consecutive_probe_failures: u32,
    pub backoff_level: u32,
    pub next_retry_mono_ms: Option<u64>,
    pub next_retry_unix_ms: Option<u64>,
    pub circuit_open_until_mono_ms: Option<u64>,
    pub circuit_open_until_unix_ms: Option<u64>,
    pub half_open_trial: bool,
    pub recent_failures_unix_ms: VecDeque<u64>,
    pub last_error: Option<String>,
}

impl Default for ServiceHealthTracker {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl ServiceHealthTracker {
    pub fn new(persisted_failures_unix_ms: Vec<u64>) -> Self {
        Self::with_policy(persisted_failures_unix_ms, HealthPolicy::default())
    }

    pub fn with_policy(persisted_failures_unix_ms: Vec<u64>, policy: HealthPolicy) -> Self {
        Self {
            state: ServiceState::Stopped,
            policy,
            generation: None,
            counted_failure_generation: None,
            starting_since_mono_ms: None,
            healthy_since_mono_ms: None,
            last_probe_unix_ms: None,
            next_probe_mono_ms: None,
            consecutive_probe_failures: 0,
            backoff_level: 0,
            next_retry_mono_ms: None,
            next_retry_unix_ms: None,
            circuit_open_until_mono_ms: None,
            circuit_open_until_unix_ms: None,
            half_open_trial: false,
            recent_failures_unix_ms: persisted_failures_unix_ms.into(),
            last_error: None,
        }
    }

    /// Prunes failure timestamps outside the rolling window and returns current count.
    pub fn prune_and_count_failures(&mut self, now_unix_ms: u64) -> usize {
        let cutoff = now_unix_ms.saturating_sub(self.policy.circuit_window_ms);
        while self
            .recent_failures_unix_ms
            .front()
            .is_some_and(|&ts| ts < cutoff)
        {
            self.recent_failures_unix_ms.pop_front();
        }
        self.recent_failures_unix_ms.len()
    }

    pub fn export_recent_failures(&self) -> Vec<u64> {
        self.recent_failures_unix_ms.iter().copied().collect()
    }

    pub fn mark_starting(&mut self, generation: String, now_mono_ms: u64) {
        self.state = ServiceState::Starting;
        self.generation = Some(generation);
        self.counted_failure_generation = None;
        self.starting_since_mono_ms = Some(now_mono_ms);
        self.healthy_since_mono_ms = None;
        self.next_probe_mono_ms = None;
        self.next_retry_mono_ms = None;
        self.next_retry_unix_ms = None;
        self.consecutive_probe_failures = 0;
    }

    pub fn mark_running(&mut self, generation: &str, now_mono_ms: u64, now_unix_ms: u64) -> bool {
        if self.generation.as_deref() != Some(generation) {
            return false;
        }
        self.state = ServiceState::Running;
        self.starting_since_mono_ms = None;
        self.healthy_since_mono_ms = Some(now_mono_ms);
        self.last_probe_unix_ms = Some(now_unix_ms);
        self.next_probe_mono_ms =
            Some(now_mono_ms.saturating_add(self.policy.normal_probe_interval_ms));
        self.consecutive_probe_failures = 0;
        self.circuit_open_until_mono_ms = None;
        self.circuit_open_until_unix_ms = None;
        self.half_open_trial = false;
        self.last_error = None;
        true
    }

    pub fn mark_stopped(&mut self) {
        self.state = ServiceState::Stopped;
        self.generation = None;
        self.counted_failure_generation = None;
        self.starting_since_mono_ms = None;
        self.healthy_since_mono_ms = None;
        self.next_probe_mono_ms = None;
        self.next_retry_mono_ms = None;
        self.next_retry_unix_ms = None;
        self.consecutive_probe_failures = 0;
    }

    pub fn reset_for_manual_restart(&mut self) {
        self.backoff_level = 0;
        self.circuit_open_until_mono_ms = None;
        self.circuit_open_until_unix_ms = None;
        self.half_open_trial = false;
        self.recent_failures_unix_ms.clear();
        self.consecutive_probe_failures = 0;
        self.next_retry_mono_ms = None;
        self.next_retry_unix_ms = None;
        self.last_error = None;
    }

    pub fn startup_timed_out(&self, now_mono_ms: u64) -> bool {
        self.state == ServiceState::Starting
            && self
                .starting_since_mono_ms
                .is_some_and(|t0| now_mono_ms.saturating_sub(t0) >= self.policy.startup_timeout_ms)
    }

    pub fn is_probe_due(&self, now_mono_ms: u64) -> bool {
        self.state == ServiceState::Running
            && self
                .next_probe_mono_ms
                .is_some_and(|due| now_mono_ms >= due)
    }

    pub fn is_retry_due(&self, now_mono_ms: u64) -> bool {
        match self.state {
            ServiceState::Backoff => self
                .next_retry_mono_ms
                .is_some_and(|due| now_mono_ms >= due),
            ServiceState::CircuitOpen => self
                .circuit_open_until_mono_ms
                .is_some_and(|due| now_mono_ms >= due),
            _ => false,
        }
    }

    pub fn begin_half_open_trial(&mut self, generation: String, now_mono_ms: u64) {
        self.half_open_trial = true;
        self.mark_starting(generation, now_mono_ms);
    }

    pub fn on_probe_success(
        &mut self,
        generation: &str,
        now_mono_ms: u64,
        now_unix_ms: u64,
    ) -> bool {
        if self.generation.as_deref() != Some(generation) || self.state != ServiceState::Running {
            return false;
        }
        self.last_probe_unix_ms = Some(now_unix_ms);
        self.consecutive_probe_failures = 0;
        self.next_probe_mono_ms =
            Some(now_mono_ms.saturating_add(self.policy.normal_probe_interval_ms));
        if let Some(since) = self.healthy_since_mono_ms {
            if now_mono_ms.saturating_sub(since) >= self.policy.backoff_reset_healthy_ms {
                self.backoff_level = 0;
            }
        }
        true
    }

    pub fn on_probe_failure(
        &mut self,
        generation: &str,
        now_mono_ms: u64,
        now_unix_ms: u64,
        reason: impl Into<String>,
    ) -> bool {
        if self.generation.as_deref() != Some(generation) || self.state != ServiceState::Running {
            return false;
        }
        self.last_probe_unix_ms = Some(now_unix_ms);
        self.consecutive_probe_failures = self.consecutive_probe_failures.saturating_add(1);
        self.last_error = Some(reason.into());
        if self.consecutive_probe_failures >= self.policy.max_consecutive_probe_failures {
            true
        } else {
            self.next_probe_mono_ms =
                Some(now_mono_ms.saturating_add(self.policy.fast_probe_interval_ms));
            false
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_failure(
        &mut self,
        generation: &str,
        kind: FailureKind,
        desired_running: bool,
        planned: bool,
        now_mono_ms: u64,
        now_unix_ms: u64,
        reason: impl Into<String>,
    ) -> FailureDecision {
        if self.generation.as_deref() != Some(generation) {
            return FailureDecision::Ignored;
        }
        if self.counted_failure_generation.as_deref() == Some(generation) {
            return FailureDecision::Ignored;
        }
        self.counted_failure_generation = Some(generation.to_string());

        if planned || !desired_running {
            self.mark_stopped();
            return FailureDecision::PlannedNoBudget;
        }

        self.last_error = Some(reason.into());
        self.starting_since_mono_ms = None;
        self.healthy_since_mono_ms = None;
        self.next_probe_mono_ms = None;

        if kind == FailureKind::NonRetryable {
            self.state = ServiceState::Failed;
            self.next_retry_mono_ms = None;
            self.next_retry_unix_ms = None;
            return FailureDecision::EnterFailed;
        }

        if self.half_open_trial {
            self.half_open_trial = false;
            self.state = ServiceState::CircuitOpen;
            let retry_mono = now_mono_ms.saturating_add(self.policy.circuit_cooldown_ms);
            let retry_unix = now_unix_ms.saturating_add(self.policy.circuit_cooldown_ms);
            self.circuit_open_until_mono_ms = Some(retry_mono);
            self.circuit_open_until_unix_ms = Some(retry_unix);
            self.next_retry_mono_ms = Some(retry_mono);
            self.next_retry_unix_ms = Some(retry_unix);
            return FailureDecision::CircuitOpened {
                retry_at_mono_ms: retry_mono,
                retry_at_unix_ms: retry_unix,
            };
        }

        self.prune_and_count_failures(now_unix_ms);
        self.recent_failures_unix_ms.push_back(now_unix_ms);

        if self.recent_failures_unix_ms.len() >= self.policy.circuit_failure_threshold {
            self.state = ServiceState::CircuitOpen;
            let retry_mono = now_mono_ms.saturating_add(self.policy.circuit_cooldown_ms);
            let retry_unix = now_unix_ms.saturating_add(self.policy.circuit_cooldown_ms);
            self.circuit_open_until_mono_ms = Some(retry_mono);
            self.circuit_open_until_unix_ms = Some(retry_unix);
            self.next_retry_mono_ms = Some(retry_mono);
            self.next_retry_unix_ms = Some(retry_unix);
            return FailureDecision::CircuitOpened {
                retry_at_mono_ms: retry_mono,
                retry_at_unix_ms: retry_unix,
            };
        }

        let idx = (self.backoff_level as usize).min(BACKOFF_SCHEDULE_MS.len() - 1);
        let delay_ms = BACKOFF_SCHEDULE_MS[idx];
        self.backoff_level = self.backoff_level.saturating_add(1);
        self.state = ServiceState::Backoff;
        let next_mono = now_mono_ms.saturating_add(delay_ms);
        let next_unix = now_unix_ms.saturating_add(delay_ms);
        self.next_retry_mono_ms = Some(next_mono);
        self.next_retry_unix_ms = Some(next_unix);
        FailureDecision::ScheduleBackoff {
            delay_ms,
            next_retry_mono_ms: next_mono,
        }
    }
}

/// Update candidate continuous healthy observation window tracker.
#[derive(Debug, Clone)]
pub struct ObservationTracker {
    pub continuous_healthy_since_mono_ms: Option<u64>,
    pub consecutive_failures: u32,
    pub last_probe_passed: bool,
    pub required_ms: u64,
    pub max_consecutive_failures: u32,
}

impl ObservationTracker {
    pub fn new(start_mono_ms: u64, required_ms: u64) -> Self {
        Self {
            continuous_healthy_since_mono_ms: Some(start_mono_ms),
            consecutive_failures: 0,
            last_probe_passed: false,
            required_ms,
            max_consecutive_failures: MAX_CONSECUTIVE_PING_FAILURES,
        }
    }

    pub fn on_probe_ok(&mut self, now_mono_ms: u64) -> ObservationOutcome {
        self.consecutive_failures = 0;
        self.last_probe_passed = true;
        let since = *self
            .continuous_healthy_since_mono_ms
            .get_or_insert(now_mono_ms);
        if now_mono_ms.saturating_sub(since) >= self.required_ms {
            ObservationOutcome::Passed
        } else {
            ObservationOutcome::Continue
        }
    }

    pub fn on_probe_fail(&mut self) -> ObservationOutcome {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.continuous_healthy_since_mono_ms = None;
        self.last_probe_passed = false;
        if self.consecutive_failures >= self.max_consecutive_failures {
            ObservationOutcome::Rollback
        } else {
            ObservationOutcome::Continue
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObservationOutcome {
    Continue,
    Passed,
    Rollback,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ping_cadence_fast_reprobe_and_3_strike_hang_detection() {
        let clock = MockClock::new(1_000_000, 0);
        let mut h = ServiceHealthTracker::default();
        h.mark_starting("g-1".into(), clock.monotonic_ms());
        assert!(h.mark_running("g-1", clock.monotonic_ms(), clock.now_unix_ms()));
        assert!(!h.is_probe_due(59_999));
        assert!(h.is_probe_due(60_000));

        clock.advance_ms(60_000);
        assert!(!h.on_probe_failure("g-1", clock.monotonic_ms(), clock.now_unix_ms(), "timeout"));
        assert!(!h.is_probe_due(69_999));
        assert!(h.is_probe_due(70_000));

        clock.advance_ms(10_000);
        assert!(h.on_probe_success("g-1", clock.monotonic_ms(), clock.now_unix_ms()));
        assert_eq!(h.consecutive_probe_failures, 0);

        clock.advance_ms(60_000);
        assert!(!h.on_probe_failure("g-1", clock.monotonic_ms(), clock.now_unix_ms(), "f1"));
        clock.advance_ms(10_000);
        assert!(!h.on_probe_failure("g-1", clock.monotonic_ms(), clock.now_unix_ms(), "f2"));
        clock.advance_ms(10_000);
        assert!(h.on_probe_failure("g-1", clock.monotonic_ms(), clock.now_unix_ms(), "f3"));
    }

    #[test]
    fn observation_tracker_resets_and_rolls_back() {
        let mut obs = ObservationTracker::new(0, UPDATE_OBSERVATION_MS);
        assert_eq!(obs.on_probe_ok(50_000), ObservationOutcome::Continue);
        assert_eq!(obs.on_probe_fail(), ObservationOutcome::Continue);
        assert_eq!(obs.on_probe_ok(60_000), ObservationOutcome::Continue);
        assert_eq!(obs.on_probe_ok(120_000), ObservationOutcome::Passed);

        let mut obs2 = ObservationTracker::new(0, UPDATE_OBSERVATION_MS);
        assert_eq!(obs2.on_probe_fail(), ObservationOutcome::Continue);
        assert_eq!(obs2.on_probe_fail(), ObservationOutcome::Continue);
        assert_eq!(obs2.on_probe_fail(), ObservationOutcome::Rollback);
    }
}
