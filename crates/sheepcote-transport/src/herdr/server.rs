//! `herdr-core` compatible local Unix Socket / Windows Named Pipe server listener.
//!
//! Reuses `sheepcote_core::local_ipc::LocalIpcListener` (`0o700` dir, `0o600` socket,
//! stale socket probe on Unix; current-user SID DACL + `reject_remote_clients` on Windows).

use crate::herdr::handshake::handle_herdr_connection;
use crate::herdr::HerdrConfig;
use anyhow::{Context, Result};
use sheepcote_core::local_ipc::LocalIpcListener;
use sheepcote_core::ports::{RpcDispatcher, SessionAcceptor};
use std::path::Path;
use std::sync::Arc;

fn bind_herdr_listener(path: &Path) -> std::io::Result<LocalIpcListener> {
    #[cfg(unix)]
    {
        LocalIpcListener::bind_path(path.to_path_buf())
    }
    #[cfg(windows)]
    {
        LocalIpcListener::bind_name(path.to_string_lossy().to_string())
    }
}

/// Starts the `herdr-core` compatible local IPC listener and runs until `shutdown` fires.
pub async fn serve_herdr(
    cfg: HerdrConfig,
    dispatcher: Arc<dyn RpcDispatcher>,
    acceptor: Arc<dyn SessionAcceptor>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let socket_path = cfg.resolve_socket_path();
    let listener = bind_herdr_listener(&socket_path).with_context(|| {
        format!(
            "failed to bind herdr-core compat endpoint at {}",
            socket_path.display()
        )
    })?;

    tracing::info!(
        socket = %socket_path.display(),
        session = %cfg.session_name,
        principal_id = %cfg.local_principal.id,
        "herdr-core compat listener started"
    );

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok(stream) => {
                        let d = Arc::clone(&dispatcher);
                        let a = Arc::clone(&acceptor);
                        let c = cfg.clone();
                        tokio::spawn(async move {
                            if let Err(e) = handle_herdr_connection(stream, c, d, a).await {
                                tracing::debug!(error = %e, "herdr-core compat connection ended");
                            }
                        });
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "herdr-core compat accept error");
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }

    Ok(())
}
