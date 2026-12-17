//! Per-service keepalive, probe cadence, exponential backoff, and circuit breaker (§5.1).
//!
//! Uses monotonic timestamps (`Clock::monotonic_ms`) for intervals/timers and Unix-ms
//! (`Clock::now_unix_ms`) for circuit-breaker failure windows persisted across restarts.

use crate::supervisor::ServiceState;
use std::collections::VecDeque;

/// Startup readiness deadline (30 seconds).
pub const STARTUP_TIMEOUT_MS: u64 = 30_000;
/// Normal healthy `system.ping` cadence (60 seconds).
pub const NORMAL_PING_INTERVAL_MS: u64 = 60_000;
/// Fast re-probe cadence after a failed ping or during update observation (10 seconds).
pub const FAST_PING_INTERVAL_MS: u64 = 10_000;
/// Single `system.ping` RPC timeout (5 seconds).
pub const PING_TIMEOUT_MS: u64 = 5_000;
/// Consecutive failed pings before declaring a service hung (3).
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
    /// Circuit breaker tripped; wait `CIRCUIT_COOLDOWN_MS` before one half-open trial.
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
    pub generation: Option<String>,
    /// Generation whose failure has already been counted (prevents double-counting probe + exit).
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
        Self {
            state: ServiceState::Stopped,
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

    /// Prunes failure timestamps outside the rolling 5-minute window and returns current count.
    pub fn prune_and_count_failures(&mut self, now_unix_ms: u64) -> usize {
        let cutoff = now_unix_ms.saturating_sub(CIRCUIT_WINDOW_MS);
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

    /// Transitions to `Starting` for a new `generation`, invalidating any stale generation timers.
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

    /// Transitions to `Running` after startup readiness or adoption succeeds.
    pub fn mark_running(&mut self, generation: &str, now_mono_ms: u64, now_unix_ms: u64) -> bool {
        if self.generation.as_deref() != Some(generation) {
            return false;
        }
        self.state = ServiceState::Running;
        self.starting_since_mono_ms = None;
        self.healthy_since_mono_ms = Some(now_mono_ms);
        self.last_probe_unix_ms = Some(now_unix_ms);
        self.next_probe_mono_ms = Some(now_mono_ms.saturating_add(NORMAL_PING_INTERVAL_MS));
        self.consecutive_probe_failures = 0;
        self.circuit_open_until_mono_ms = None;
        self.circuit_open_until_unix_ms = None;
        self.half_open_trial = false;
        self.last_error = None;
        true
    }

    /// Marks service stopped cleanly (manual stop, drain/update, etc.) without consuming budget.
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

    /// Manually resets circuit breaker, backoff, and failed state (e.g. `service.restart`).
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

    /// Returns true if the current `Starting` state has exceeded the 30-second readiness deadline.
    pub fn startup_timed_out(&self, now_mono_ms: u64) -> bool {
        self.state == ServiceState::Starting
            && self
                .starting_since_mono_ms
                .is_some_and(|t0| now_mono_ms.saturating_sub(t0) >= STARTUP_TIMEOUT_MS)
    }

    /// Returns true if a health probe (`system.ping`) is currently due.
    pub fn is_probe_due(&self, now_mono_ms: u64) -> bool {
        self.state == ServiceState::Running
            && self
                .next_probe_mono_ms
                .is_some_and(|due| now_mono_ms >= due)
    }

    /// Returns true if backoff or circuit-breaker cooldown has elapsed and a restart should run.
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

    /// Marks the start of a single half-open trial after circuit cooldown expires.
    pub fn begin_half_open_trial(&mut self, generation: String, now_mono_ms: u64) {
        self.half_open_trial = true;
        self.mark_starting(generation, now_mono_ms);
    }

    /// Records a successful `system.ping` for `generation`.
    /// Resets consecutive failures to 0, returns to 60s cadence, and resets backoff after 60s healthy.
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
        self.next_probe_mono_ms = Some(now_mono_ms.saturating_add(NORMAL_PING_INTERVAL_MS));
        if let Some(since) = self.healthy_since_mono_ms {
            if now_mono_ms.saturating_sub(since) >= BACKOFF_RESET_HEALTHY_MS {
                self.backoff_level = 0;
            }
        }
        true
    }

    /// Records a failed `system.ping` for `generation`.
    /// Switches to 10s fast re-probe; returns `true` when 3 consecutive failures declare it hung.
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
        if self.consecutive_probe_failures >= MAX_CONSECUTIVE_PING_FAILURES {
            true
        } else {
            self.next_probe_mono_ms = Some(now_mono_ms.saturating_add(FAST_PING_INTERVAL_MS));
            false
        }
    }

    /// Records an unexpected exit, startup failure, or hung-service incident for `generation`.
    ///
    /// Deduplicates by `generation` so a hung-probe failure followed by process exit is only
    /// counted once (§5.1).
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

        // If this was a failed half-open trial after circuit cooldown, wait another full 15 minutes.
        if self.half_open_trial {
            self.half_open_trial = false;
            self.state = ServiceState::CircuitOpen;
            let retry_mono = now_mono_ms.saturating_add(CIRCUIT_COOLDOWN_MS);
            let retry_unix = now_unix_ms.saturating_add(CIRCUIT_COOLDOWN_MS);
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

        if self.recent_failures_unix_ms.len() >= CIRCUIT_FAILURE_THRESHOLD {
            self.state = ServiceState::CircuitOpen;
            let retry_mono = now_mono_ms.saturating_add(CIRCUIT_COOLDOWN_MS);
            let retry_unix = now_unix_ms.saturating_add(CIRCUIT_COOLDOWN_MS);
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

/// Update candidate 60-second observation window tracker (§7.1.5).
///
/// - Probes every 10s (5s timeout).
/// - A transient failure resets the continuous healthy clock.
/// - 3 consecutive failures (or any crash) triggers atomic rollback.
/// - Completion requires 60s of continuous health AND the final probe passing.
#[derive(Debug, Clone)]
pub struct ObservationTracker {
    pub continuous_healthy_since_mono_ms: Option<u64>,
    pub consecutive_failures: u32,
    pub last_probe_passed: bool,
    pub required_ms: u64,
}

impl ObservationTracker {
    pub fn new(start_mono_ms: u64, required_ms: u64) -> Self {
        Self {
            continuous_healthy_since_mono_ms: Some(start_mono_ms),
            consecutive_failures: 0,
            last_probe_passed: false,
            required_ms,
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
        if self.consecutive_failures >= MAX_CONSECUTIVE_PING_FAILURES {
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
    use crate::supervisor::{Clock, MockClock};

    #[test]
    fn ping_cadence_fast_reprobe_and_3_strike_hang_detection() {
        let clock = MockClock::new(1_000_000, 0);
        let mut h = ServiceHealthTracker::default();
        h.mark_starting("g-1".into(), clock.monotonic_ms());
        assert!(h.mark_running("g-1", clock.monotonic_ms(), clock.now_unix_ms()));
        assert!(!h.is_probe_due(59_999));
        assert!(h.is_probe_due(60_000));

        // 1st failure -> switches to 10s fast reprobe, not hung yet
        clock.advance_ms(60_000);
        assert!(!h.on_probe_failure("g-1", clock.monotonic_ms(), clock.now_unix_ms(), "timeout"));
        assert!(!h.is_probe_due(69_999));
        assert!(h.is_probe_due(70_000));

        // Single success resets consecutive count and restores 60s cadence
        clock.advance_ms(10_000);
        assert!(h.on_probe_success("g-1", clock.monotonic_ms(), clock.now_unix_ms()));
        assert_eq!(h.consecutive_probe_failures, 0);
        assert!(!h.is_probe_due(129_999));
        assert!(h.is_probe_due(130_000));

        // 3 consecutive failures -> declares hung
        clock.advance_ms(60_000);
        assert!(!h.on_probe_failure("g-1", clock.monotonic_ms(), clock.now_unix_ms(), "f1"));
        clock.advance_ms(10_000);
        assert!(!h.on_probe_failure("g-1", clock.monotonic_ms(), clock.now_unix_ms(), "f2"));
        clock.advance_ms(10_000);
        assert!(h.on_probe_failure("g-1", clock.monotonic_ms(), clock.now_unix_ms(), "f3"));
    }

    #[test]
    fn backoff_dedup_circuit_breaker_half_open_and_non_retryable() {
        let clock = MockClock::new(1_000_000, 0);
        let mut h = ServiceHealthTracker::default();

        // Backoff sequence: 1, 2, 4, 8, 16, 30, 30, 30, 30 -> 10th trips circuit!
        let expected_delays = [
            1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000, 30_000, 30_000,
        ];
        for (i, &exp) in expected_delays.iter().enumerate() {
            let gen = format!("g-{}", i + 1);
            h.mark_starting(gen.clone(), clock.monotonic_ms());
            let dec = h.record_failure(
                &gen,
                FailureKind::Retryable,
                true,
                false,
                clock.monotonic_ms(),
                clock.now_unix_ms(),
                "crash",
            );
            assert_eq!(
                dec,
                FailureDecision::ScheduleBackoff {
                    delay_ms: exp,
                    next_retry_mono_ms: clock.monotonic_ms() + exp
                }
            );
            // Duplicate exit callback for same generation MUST be ignored
            let dup = h.record_failure(
                &gen,
                FailureKind::Retryable,
                true,
                false,
                clock.monotonic_ms(),
                clock.now_unix_ms(),
                "exit after probe",
            );
            assert_eq!(dup, FailureDecision::Ignored);
            clock.advance_ms(1_000);
        }

        // 10th failure within 5 minutes opens circuit for 15 minutes
        h.mark_starting("g-10".into(), clock.monotonic_ms());
        let dec10 = h.record_failure(
            "g-10",
            FailureKind::Retryable,
            true,
            false,
            clock.monotonic_ms(),
            clock.now_unix_ms(),
            "crash 10",
        );
        assert!(matches!(dec10, FailureDecision::CircuitOpened { .. }));
        assert_eq!(h.state, ServiceState::CircuitOpen);
        assert!(!h.is_retry_due(clock.monotonic_ms() + CIRCUIT_COOLDOWN_MS - 1));
        assert!(h.is_retry_due(clock.monotonic_ms() + CIRCUIT_COOLDOWN_MS));

        // Half-open trial failure waits another 15 minutes
        clock.advance_ms(CIRCUIT_COOLDOWN_MS);
        h.begin_half_open_trial("g-11".into(), clock.monotonic_ms());
        let dec11 = h.record_failure(
            "g-11",
            FailureKind::Retryable,
            true,
            false,
            clock.monotonic_ms(),
            clock.now_unix_ms(),
            "half-open failed",
        );
        assert!(matches!(dec11, FailureDecision::CircuitOpened { .. }));
        assert_eq!(h.state, ServiceState::CircuitOpen);

        // Manual restart resets circuit; non-retryable error goes straight to Failed
        h.reset_for_manual_restart();
        h.mark_starting("g-12".into(), clock.monotonic_ms());
        let fatal = h.record_failure(
            "g-12",
            FailureKind::NonRetryable,
            true,
            false,
            clock.monotonic_ms(),
            clock.now_unix_ms(),
            "config invalid",
        );
        assert_eq!(fatal, FailureDecision::EnterFailed);
        assert_eq!(h.state, ServiceState::Failed);
        assert!(!h.is_retry_due(clock.monotonic_ms() + 1_000_000));
    }

    #[test]
    fn observation_tracker_resets_on_transient_failure_and_rolls_back_on_3() {
        let mut obs = ObservationTracker::new(0, UPDATE_OBSERVATION_MS);
        assert_eq!(obs.on_probe_ok(50_000), ObservationOutcome::Continue);
        // Transient failure resets continuous clock
        assert_eq!(obs.on_probe_fail(), ObservationOutcome::Continue);
        // Recovery starts a fresh 60s window at 60_000
        assert_eq!(obs.on_probe_ok(60_000), ObservationOutcome::Continue);
        assert_eq!(obs.on_probe_ok(119_999), ObservationOutcome::Continue);
        assert_eq!(obs.on_probe_ok(120_000), ObservationOutcome::Passed);

        // 3 consecutive failures trigger rollback
        let mut obs2 = ObservationTracker::new(0, UPDATE_OBSERVATION_MS);
        assert_eq!(obs2.on_probe_fail(), ObservationOutcome::Continue);
        assert_eq!(obs2.on_probe_fail(), ObservationOutcome::Continue);
        assert_eq!(obs2.on_probe_fail(), ObservationOutcome::Rollback);
    }
}
