//! Built-in L4 TCP/UDS Switchboard for `ProxyHandover` (OQ-5, ID-6).
//!
//! Zero `hyper` dependency: accepts inbound TCP connections on the public address and
//! bidirectionally relays them to the active Blue or Green slot (Unix private UDS or
//! loopback ephemeral TCP), with atomic <1ms target switching and per-slot in-flight
//! connection tracking for lossless Blue draining.

#[cfg(unix)]
use crate::ipc::LocalStream;
use anyhow::{Context, Result};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// Concrete backend target for a Blue or Green slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackendEndpoint {
    Tcp(String),
    #[cfg(unix)]
    Unix(PathBuf),
}

impl BackendEndpoint {
    pub fn parse(raw: &str) -> Self {
        #[cfg(unix)]
        if let Some(rest) = raw.strip_prefix("unix://") {
            return BackendEndpoint::Unix(PathBuf::from(rest));
        }
        #[cfg(unix)]
        if let Some(rest) = raw.strip_prefix("unix:") {
            return BackendEndpoint::Unix(PathBuf::from(rest));
        }
        #[cfg(unix)]
        if raw.starts_with('/') {
            return BackendEndpoint::Unix(PathBuf::from(raw));
        }
        BackendEndpoint::Tcp(raw.to_string())
    }

    pub fn as_bind_string(&self) -> String {
        match self {
            BackendEndpoint::Tcp(a) => a.clone(),
            #[cfg(unix)]
            BackendEndpoint::Unix(p) => p.to_string_lossy().into_owned(),
        }
    }
}

#[derive(Clone)]
struct ActiveTarget {
    slot_name: String,
    endpoint: BackendEndpoint,
    in_flight: Arc<AtomicUsize>,
}

struct InFlightGuard(Arc<AtomicUsize>);
impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Built-in cross-platform L4 Switchboard owning the public listening address.
pub struct L4Switchboard {
    public_addr: SocketAddr,
    active: Arc<RwLock<Option<ActiveTarget>>>,
    slot_counters: Arc<RwLock<std::collections::BTreeMap<String, Arc<AtomicUsize>>>>,
    shutdown_tx: watch::Sender<bool>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl L4Switchboard {
    /// Binds `public_listen` and starts the L4 forwarding loop.
    pub async fn bind(public_listen: &str) -> Result<Self> {
        let listener = TcpListener::bind(public_listen).await.with_context(|| {
            format!("ProxyHandover failed binding public address {public_listen}")
        })?;
        let public_addr = listener.local_addr()?;
        let active: Arc<RwLock<Option<ActiveTarget>>> = Arc::new(RwLock::new(None));
        let slot_counters: Arc<RwLock<std::collections::BTreeMap<String, Arc<AtomicUsize>>>> =
            Arc::new(RwLock::new(std::collections::BTreeMap::new()));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let active_bg = Arc::clone(&active);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok((mut client, _peer)) = accepted else {
                            continue;
                        };
                        let target_opt = active_bg.read().unwrap().clone();
                        let Some(target) = target_opt else {
                            drop(client);
                            continue;
                        };
                        target.in_flight.fetch_add(1, Ordering::AcqRel);
                        let guard = InFlightGuard(Arc::clone(&target.in_flight));
                        tokio::spawn(async move {
                            let _guard = guard;
                            match target.endpoint {
                                BackendEndpoint::Tcp(ref addr) => {
                                    if let Ok(mut upstream) = TcpStream::connect(addr).await {
                                        let _ = copy_bidirectional(&mut client, &mut upstream).await;
                                    }
                                }
                                #[cfg(unix)]
                                BackendEndpoint::Unix(ref path) => {
                                    if let Ok(mut upstream) = LocalStream::connect_path(path).await {
                                        let _ = copy_bidirectional(&mut client, &mut upstream).await;
                                    }
                                }
                            }
                        });
                    }
                }
            }
        });

        Ok(Self {
            public_addr,
            active,
            slot_counters,
            shutdown_tx,
            task: Some(task),
        })
    }

    pub fn public_addr(&self) -> SocketAddr {
        self.public_addr
    }

    /// Atomically switches new inbound traffic to `(slot_name, endpoint)` in <1ms.
    /// Existing in-flight connections on the previous slot continue uninterrupted until closed.
    pub fn switch_target(&self, slot_name: &str, endpoint: BackendEndpoint) {
        let counter = {
            let mut map = self.slot_counters.write().unwrap();
            Arc::clone(
                map.entry(slot_name.to_string())
                    .or_insert_with(|| Arc::new(AtomicUsize::new(0))),
            )
        };
        let mut guard = self.active.write().unwrap();
        *guard = Some(ActiveTarget {
            slot_name: slot_name.to_string(),
            endpoint,
            in_flight: counter,
        });
    }

    /// Returns the name of the currently active slot, if any.
    pub fn active_slot_name(&self) -> Option<String> {
        self.active
            .read()
            .unwrap()
            .as_ref()
            .map(|t| t.slot_name.clone())
    }

    /// Returns the number of currently active in-flight connections routed to `slot_name`.
    pub fn in_flight_for(&self, slot_name: &str) -> usize {
        self.slot_counters
            .read()
            .unwrap()
            .get(slot_name)
            .map(|c| c.load(Ordering::Acquire))
            .unwrap_or(0)
    }

    /// Waits until all in-flight connections on `slot_name` complete or `timeout` elapses.
    pub async fn wait_slot_drained(&self, slot_name: &str, timeout: std::time::Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        while std::time::Instant::now() < deadline {
            if self.in_flight_for(slot_name) == 0 {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        self.in_flight_for(slot_name) == 0
    }

    /// Stops accepting new connections on the public listener.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(t) = self.task.take() {
            let _ = t.await;
        }
    }
}

impl Drop for L4Switchboard {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}
