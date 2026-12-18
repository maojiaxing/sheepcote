//! Re-exports per-service keepalive, probe cadence, exponential backoff, circuit breaker,
//! and observation tracker from `sheepcote-supervisor`.

pub use sheepcote_supervisor::process::health::{
    FailureDecision, FailureKind, HealthPolicy, ObservationOutcome, ObservationTracker,
    ServiceHealthTracker, BACKOFF_RESET_HEALTHY_MS, BACKOFF_SCHEDULE_MS, CIRCUIT_COOLDOWN_MS,
    CIRCUIT_FAILURE_THRESHOLD, CIRCUIT_WINDOW_MS, FAST_PING_INTERVAL_MS, GRACEFUL_STOP_TIMEOUT_MS,
    MAX_CONSECUTIVE_PING_FAILURES, NORMAL_PING_INTERVAL_MS, PING_TIMEOUT_MS, STARTUP_TIMEOUT_MS,
    UPDATE_OBSERVATION_MS,
};
