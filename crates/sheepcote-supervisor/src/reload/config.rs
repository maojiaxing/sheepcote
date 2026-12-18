//! Generic configuration hot-reloader (`ConfigReloader<T>`, OQ-4, ID-7):
//! - Cross-platform content SHA-256 polling (default 1s interval + 200ms stability debounce, zero `notify` dep)
//! - Explicit `trigger_reload()` support
//! - Two-phase Validate -> Apply:
//!   - Immutable field changes -> atomic batch rejection (`ReloadOutcome::RestartRequired { immutable_fields }`)
//!   - Parse/validation failure -> old snapshot preserved + failed digest cached to prevent log spam
//!   - `ConfigReloadHook::on_reload` -> reverse-order `rollback` if any hook fails
//! - Atomic publication via `tokio::sync::watch::Receiver<Arc<T>>`

use crate::update::sha256_bytes_hex;
use anyhow::{Context, Result};
use async_trait::async_trait;
use serde::de::DeserializeOwned;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, Mutex};

/// Validation result returned by a host's `ConfigValidator`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigValidation {
    /// All changed fields are hot-reloadable and semantically valid.
    Valid,
    /// One or more immutable fields changed; entire reload batch MUST be atomically rejected (ID-7).
    RestartRequired { immutable_fields: Vec<String> },
    /// Syntax or semantic validation error; preserve previous snapshot.
    Invalid { reason: String },
}

/// Host-supplied two-phase validator checking semantic rules and immutable fields.
pub trait ConfigValidator<T>: Send + Sync {
    fn validate(&self, old: &T, new: &T) -> ConfigValidation;
}

/// Default validator that allows all syntactically valid configs.
#[derive(Debug, Clone, Copy, Default)]
pub struct AllowAllValidator;

impl<T> ConfigValidator<T> for AllowAllValidator {
    fn validate(&self, _old: &T, _new: &T) -> ConfigValidation {
        ConfigValidation::Valid
    }
}

/// Process-local reload subscriber hook with automatic reverse-order rollback on failure.
#[async_trait]
pub trait ConfigReloadHook<T: Send + Sync>: Send + Sync {
    async fn on_reload(&self, old: &Arc<T>, new: &Arc<T>) -> Result<()>;

    async fn rollback(&self, old: &Arc<T>) {
        let _ = old;
    }
}

/// Outcome of a single reload evaluation cycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReloadOutcome {
    /// Content digest matches the currently applied configuration.
    Unchanged,
    /// Content digest matches the last rejected/restart-required digest (suppressed to avoid log spam, ID-7).
    SuppressedFailed { digest: String },
    /// New configuration validated and applied atomically.
    Applied { digest: String },
    /// Batch atomically rejected because immutable fields changed (ID-7).
    RestartRequired {
        digest: String,
        immutable_fields: Vec<String>,
    },
    /// Batch atomically rejected due to parse, validation, or hook failure.
    Rejected { digest: String, reason: String },
}

/// Options controlling `ConfigReloader` polling and debounce behavior.
#[derive(Debug, Clone)]
pub struct ConfigReloaderOptions {
    pub poll_interval: Duration,
    pub debounce: Duration,
}

impl Default for ConfigReloaderOptions {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(1),
            debounce: Duration::from_millis(200),
        }
    }
}

struct ReloaderState<T> {
    applied_digest: String,
    last_failed_digest: Option<String>,
    hooks: Vec<Arc<dyn ConfigReloadHook<T>>>,
}

/// Cross-platform TOML configuration hot-reloader with atomic two-phase Validate -> Apply.
pub struct ConfigReloader<T: DeserializeOwned + Send + Sync + 'static> {
    config_path: PathBuf,
    validator: Arc<dyn ConfigValidator<T>>,
    opts: ConfigReloaderOptions,
    tx: watch::Sender<Arc<T>>,
    state: Mutex<ReloaderState<T>>,
}

impl<T: DeserializeOwned + Send + Sync + 'static> ConfigReloader<T> {
    /// Loads the initial configuration from `config_path` and constructs a `ConfigReloader<T>`.
    pub fn load_initial(
        config_path: PathBuf,
        validator: Arc<dyn ConfigValidator<T>>,
        opts: ConfigReloaderOptions,
    ) -> Result<Arc<Self>> {
        let raw = std::fs::read(&config_path)
            .with_context(|| format!("failed reading initial config {}", config_path.display()))?;
        let text = std::str::from_utf8(&raw)
            .with_context(|| format!("config {} is not valid UTF-8", config_path.display()))?;
        let parsed: T = toml::from_str(text)
            .with_context(|| format!("failed parsing initial TOML {}", config_path.display()))?;
        let digest = sha256_bytes_hex(&raw);
        let (tx, _rx) = watch::channel(Arc::new(parsed));
        Ok(Arc::new(Self {
            config_path,
            validator,
            opts,
            tx,
            state: Mutex::new(ReloaderState {
                applied_digest: digest,
                last_failed_digest: None,
                hooks: Vec::new(),
            }),
        }))
    }

    /// Returns the currently active configuration snapshot.
    pub fn current(&self) -> Arc<T> {
        Arc::clone(&self.tx.borrow())
    }

    /// Subscribes to atomic configuration updates via `tokio::sync::watch`.
    pub fn subscribe(&self) -> watch::Receiver<Arc<T>> {
        self.tx.subscribe()
    }

    /// Registers an ordered `ConfigReloadHook` executed during Phase 2 Apply.
    pub async fn register_hook(&self, hook: Arc<dyn ConfigReloadHook<T>>) {
        self.state.lock().await.hooks.push(hook);
    }

    /// Returns the SHA-256 digest of the currently active applied config.
    pub async fn applied_digest(&self) -> String {
        self.state.lock().await.applied_digest.clone()
    }

    /// Explicitly triggers a reload evaluation right now (does not wait for debounce).
    pub async fn trigger_reload(&self) -> ReloadOutcome {
        self.evaluate_reload(false).await
    }

    /// Spawns the background SHA-256 polling task until `shutdown` becomes `true` (OQ-4).
    pub fn spawn_poller(
        self: &Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(this.opts.poll_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        let outcome = this.evaluate_reload(true).await;
                        match outcome {
                            ReloadOutcome::Unchanged | ReloadOutcome::SuppressedFailed { .. } => {}
                            ReloadOutcome::Applied { ref digest } => {
                                tracing::info!(digest = %digest, path = %this.config_path.display(), "config hot-reload applied");
                            }
                            ReloadOutcome::RestartRequired { ref digest, ref immutable_fields } => {
                                tracing::warn!(
                                    digest = %digest,
                                    ?immutable_fields,
                                    "config hot-reload rejected atomically: immutable fields changed (restart required)"
                                );
                            }
                            ReloadOutcome::Rejected { ref digest, ref reason } => {
                                tracing::warn!(
                                    digest = %digest,
                                    reason = %reason,
                                    "config hot-reload rejected; retaining previous snapshot"
                                );
                            }
                        }
                    }
                }
            }
        })
    }

    async fn evaluate_reload(&self, use_debounce: bool) -> ReloadOutcome {
        let raw1 = match std::fs::read(&self.config_path) {
            Ok(b) => b,
            Err(e) => {
                let err_digest = sha256_bytes_hex(format!("io:{e}").as_bytes());
                let mut st = self.state.lock().await;
                if st.last_failed_digest.as_deref() == Some(err_digest.as_str()) {
                    return ReloadOutcome::SuppressedFailed { digest: err_digest };
                }
                st.last_failed_digest = Some(err_digest.clone());
                return ReloadOutcome::Rejected {
                    digest: err_digest,
                    reason: format!("failed reading config: {e}"),
                };
            }
        };
        let digest1 = sha256_bytes_hex(&raw1);

        {
            let st = self.state.lock().await;
            if st.applied_digest == digest1 {
                return ReloadOutcome::Unchanged;
            }
            if st.last_failed_digest.as_deref() == Some(digest1.as_str()) {
                return ReloadOutcome::SuppressedFailed { digest: digest1 };
            }
        }

        // Stability debounce for polling: ensure file content stopped changing (guards multi-write editors)
        let (raw, digest) = if use_debounce && !self.opts.debounce.is_zero() {
            tokio::time::sleep(self.opts.debounce).await;
            let raw2 = match std::fs::read(&self.config_path) {
                Ok(b) => b,
                Err(_) => return ReloadOutcome::Unchanged,
            };
            let digest2 = sha256_bytes_hex(&raw2);
            if digest2 != digest1 {
                // Still changing; wait for next poll tick.
                return ReloadOutcome::Unchanged;
            }
            (raw2, digest2)
        } else {
            (raw1, digest1)
        };

        let mut st = self.state.lock().await;
        if st.applied_digest == digest {
            return ReloadOutcome::Unchanged;
        }
        if st.last_failed_digest.as_deref() == Some(digest.as_str()) {
            return ReloadOutcome::SuppressedFailed { digest };
        }

        // Phase 1: Validate (syntax + semantics + immutable field check)
        let text = match std::str::from_utf8(&raw) {
            Ok(s) => s,
            Err(e) => {
                st.last_failed_digest = Some(digest.clone());
                return ReloadOutcome::Rejected {
                    digest,
                    reason: format!("config is not valid UTF-8: {e}"),
                };
            }
        };
        let parsed: T = match toml::from_str(text) {
            Ok(v) => v,
            Err(e) => {
                st.last_failed_digest = Some(digest.clone());
                return ReloadOutcome::Rejected {
                    digest,
                    reason: format!("TOML parse error: {e}"),
                };
            }
        };

        let old_arc = self.current();
        match self.validator.validate(&old_arc, &parsed) {
            ConfigValidation::Valid => {}
            ConfigValidation::RestartRequired { immutable_fields } => {
                st.last_failed_digest = Some(digest.clone());
                return ReloadOutcome::RestartRequired {
                    digest,
                    immutable_fields,
                };
            }
            ConfigValidation::Invalid { reason } => {
                st.last_failed_digest = Some(digest.clone());
                return ReloadOutcome::Rejected { digest, reason };
            }
        }

        // Phase 2: Apply hooks in order; reverse-rollback on any hook error
        let new_arc = Arc::new(parsed);
        let mut applied_hooks: Vec<Arc<dyn ConfigReloadHook<T>>> = Vec::new();
        for hook in &st.hooks {
            if let Err(e) = hook.on_reload(&old_arc, &new_arc).await {
                for prev in applied_hooks.into_iter().rev() {
                    prev.rollback(&old_arc).await;
                }
                st.last_failed_digest = Some(digest.clone());
                return ReloadOutcome::Rejected {
                    digest,
                    reason: format!("reload hook failed: {e}"),
                };
            }
            applied_hooks.push(Arc::clone(hook));
        }

        // Atomic publish
        let _ = self.tx.send(new_arc);
        st.applied_digest = digest.clone();
        st.last_failed_digest = None;
        ReloadOutcome::Applied { digest }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use std::sync::atomic::{AtomicU32, Ordering};
    use tempfile::TempDir;

    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    struct TestCfg {
        listen_addr: String,
        log_level: String,
        max_conns: u32,
    }

    struct TestValidator;
    impl ConfigValidator<TestCfg> for TestValidator {
        fn validate(&self, old: &TestCfg, new: &TestCfg) -> ConfigValidation {
            let mut imm = Vec::new();
            if old.listen_addr != new.listen_addr {
                imm.push("listen_addr".to_string());
            }
            if !imm.is_empty() {
                return ConfigValidation::RestartRequired {
                    immutable_fields: imm,
                };
            }
            if new.max_conns == 0 {
                return ConfigValidation::Invalid {
                    reason: "max_conns must be >= 1".into(),
                };
            }
            ConfigValidation::Valid
        }
    }

    struct FailingSecondHook {
        calls: AtomicU32,
        rollbacks: AtomicU32,
        fail: bool,
    }

    #[async_trait]
    impl ConfigReloadHook<TestCfg> for FailingSecondHook {
        async fn on_reload(&self, _old: &Arc<TestCfg>, _new: &Arc<TestCfg>) -> Result<()> {
            self.calls.fetch_add(1, Ordering::AcqRel);
            if self.fail {
                anyhow::bail!("hook exploded");
            }
            Ok(())
        }

        async fn rollback(&self, _old: &Arc<TestCfg>) {
            self.rollbacks.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[tokio::test]
    async fn atomic_immutable_rejection_failed_digest_suppression_and_hook_rollback() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("app.toml");
        std::fs::write(
            &path,
            "listen_addr = \"127.0.0.1:8080\"\nlog_level = \"info\"\nmax_conns = 10\n",
        )
        .unwrap();

        let reloader = ConfigReloader::load_initial(
            path.clone(),
            Arc::new(TestValidator),
            ConfigReloaderOptions {
                poll_interval: Duration::from_millis(50),
                debounce: Duration::from_millis(10),
            },
        )
        .unwrap();

        // 1. Mixed mutable + immutable change -> ENTIRE batch rejected atomically (ID-7)
        std::fs::write(
            &path,
            "listen_addr = \"127.0.0.1:9090\"\nlog_level = \"debug\"\nmax_conns = 50\n",
        )
        .unwrap();
        let out1 = reloader.trigger_reload().await;
        assert!(matches!(
            out1,
            ReloadOutcome::RestartRequired { ref immutable_fields, .. } if immutable_fields == &vec!["listen_addr".to_string()]
        ));
        assert_eq!(reloader.current().log_level, "info");
        assert_eq!(reloader.current().max_conns, 10);

        // 2. Repeated poll on same failed digest is suppressed (no log spam!)
        let out2 = reloader.trigger_reload().await;
        assert!(matches!(out2, ReloadOutcome::SuppressedFailed { .. }));

        // 3. Invalid TOML -> rejected & suppressed on repeat
        std::fs::write(&path, "not valid = [toml").unwrap();
        assert!(matches!(
            reloader.trigger_reload().await,
            ReloadOutcome::Rejected { .. }
        ));
        assert!(matches!(
            reloader.trigger_reload().await,
            ReloadOutcome::SuppressedFailed { .. }
        ));

        // 4. Valid mutable-only change -> applied & watch notified
        let mut rx = reloader.subscribe();
        std::fs::write(
            &path,
            "listen_addr = \"127.0.0.1:8080\"\nlog_level = \"debug\"\nmax_conns = 42\n",
        )
        .unwrap();
        assert!(matches!(
            reloader.trigger_reload().await,
            ReloadOutcome::Applied { .. }
        ));
        rx.changed().await.unwrap();
        assert_eq!(rx.borrow().log_level, "debug");
        assert_eq!(rx.borrow().max_conns, 42);

        // 5. Hook failure rolls back earlier hooks in reverse order and preserves old snapshot
        let h1 = Arc::new(FailingSecondHook {
            calls: AtomicU32::new(0),
            rollbacks: AtomicU32::new(0),
            fail: false,
        });
        let h2 = Arc::new(FailingSecondHook {
            calls: AtomicU32::new(0),
            rollbacks: AtomicU32::new(0),
            fail: true,
        });
        reloader.register_hook(h1.clone()).await;
        reloader.register_hook(h2.clone()).await;

        std::fs::write(
            &path,
            "listen_addr = \"127.0.0.1:8080\"\nlog_level = \"trace\"\nmax_conns = 99\n",
        )
        .unwrap();
        assert!(matches!(
            reloader.trigger_reload().await,
            ReloadOutcome::Rejected { .. }
        ));
        assert_eq!(h1.calls.load(Ordering::Acquire), 1);
        assert_eq!(h1.rollbacks.load(Ordering::Acquire), 1);
        assert_eq!(h2.calls.load(Ordering::Acquire), 1);
        assert_eq!(h2.rollbacks.load(Ordering::Acquire), 0);
        assert_eq!(reloader.current().max_conns, 42);
    }
}
