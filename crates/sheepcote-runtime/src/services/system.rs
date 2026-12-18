//! `system` namespace service (`hello`, `ping`, `discover`, `status`,
//! `reload`, `inspect`, and admin-only `principal_*` / `token_create`).

#[cfg(feature = "cloud")]
use crate::cloud_relay::CloudRelay;
#[cfg(feature = "cloud")]
use crate::services::paginate_sorted;
use crate::session::SessionHandle;
#[cfg(feature = "cloud")]
use crate::session::SessionRegistry;
#[cfg(feature = "cloud")]
use rand::RngCore;
use sheepcote_core::ports::ConfigReloader;
use sheepcote_proto::methods::{FeatureFlag, HelloParams, HelloResult, PingResult, ReloadResult};
#[cfg(feature = "cloud")]
use sheepcote_proto::methods::{
    InspectResult, PrincipalListParams, PrincipalListResult, PrincipalRevokeParams,
    PrincipalRevokeResult, PrincipalUpsertParams, PrincipalUpsertResult, StatusResult,
    TokenCreateParams, TokenCreateResult, TokenMode,
};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
#[cfg(feature = "cloud")]
use sheepcote_storage::{
    sha256_hex, BlobManager, CommandResult, EnrollmentTokenRecord, StorageCommand, StorageHandle,
};
use std::sync::Arc;
#[cfg(feature = "cloud")]
use std::time::Instant;

/// Generates a 32-byte cryptographically random lowercase hex bearer/enrollment token.
#[cfg(feature = "cloud")]
pub fn generate_random_token() -> String {
    let mut raw = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut raw);
    hex::encode(raw)
}

pub fn handle_hello(
    session: Option<&SessionHandle>,
    params: HelloParams,
    epoch_id: &str,
) -> HelloResult {
    let mut negotiated = Vec::new();
    let supported = [
        FeatureFlag::FramedBinary,
        FeatureFlag::AutomaticInput,
        FeatureFlag::ResizeNotifications,
        FeatureFlag::LongPoll,
        FeatureFlag::Idempotency,
        FeatureFlag::ReverseTunnel,
        FeatureFlag::ExecStderrFrame,
    ];
    for f in &params.features {
        if supported.contains(f) && !negotiated.contains(f) {
            negotiated.push(f.clone());
        }
    }
    if params.wants_framed() && !negotiated.contains(&FeatureFlag::FramedBinary) {
        negotiated.push(FeatureFlag::FramedBinary);
    }
    if let Some(sess) = session {
        sess.set_negotiated_features(negotiated.clone());
    }
    HelloResult {
        server_version: env!("CARGO_PKG_VERSION").to_string(),
        protocol_generation: 1,
        features: negotiated,
        epoch_id: epoch_id.to_string(),
    }
}

pub fn handle_ping(now_ms: u64) -> PingResult {
    PingResult { ts_ms: now_ms }
}

#[cfg(feature = "cloud")]
pub fn handle_status(
    role: &str,
    started_at: Instant,
    registry: &SessionRegistry,
    relay: &CloudRelay,
    storage: &StorageHandle,
) -> StatusResult {
    let active_terminals = storage
        .list_terminals_active()
        .map(|v| v.len() as u32)
        .unwrap_or(0);
    StatusResult {
        role: role.to_string(),
        uptime_s: started_at.elapsed().as_secs(),
        active_sessions: registry.count(),
        active_tunnels: relay.active_tunnels_count(),
        active_terminals,
        version: Some(env!("CARGO_PKG_VERSION").to_string()),
        generation: None,
        managed: None,
        ready: Some(true),
        draining: Some(false),
        degraded: Some(false),
        local_route_ready: Some(relay.is_machine_online("local")),
        holder_status: None,
        listener_health: None,
        active_agent_turns: None,
        pending_approvals: None,
        active_transfers: None,
        schema_version: Some(sheepcote_storage::CURRENT_SCHEMA_VERSION),
    }
}

pub async fn handle_reload(
    reloader: Option<&Arc<dyn ConfigReloader>>,
) -> Result<ReloadResult, RpcError> {
    let Some(r) = reloader else {
        return Ok(ReloadResult {
            reloaded_keys: Vec::new(),
            restart_required: None,
            immutable_fields: None,
        });
    };
    let keys = r
        .reload_from_disk()
        .await
        .map_err(|e| RpcError::from_kind(ErrorKind::Internal, format!("reload failed: {e}")))?;
    Ok(ReloadResult {
        reloaded_keys: keys,
        restart_required: Some(false),
        immutable_fields: None,
    })
}

#[cfg(feature = "cloud")]
pub async fn handle_inspect(
    registry: &SessionRegistry,
    relay: &CloudRelay,
    storage: &StorageHandle,
    blobs: &BlobManager,
) -> Result<InspectResult, RpcError> {
    let stats = storage.inspect_stats(storage.now_ms())?;
    let blobs_bytes = blobs.total_disk_blobs_bytes().await;
    Ok(InspectResult {
        active_sessions: registry.count(),
        relay_buffer_reserved_bytes: relay.reserved_bytes(),
        credit_stalled_channels: registry.credit_stalled_channels(),
        held_leases_count: stats.held_leases_count,
        oldest_held_lease_age_s: stats.oldest_held_lease_age_s,
        gc_pending_count: stats.gc_pending_count,
        blobs_bytes,
    })
}

#[cfg(feature = "cloud")]
pub async fn handle_principal_upsert(
    storage: &StorageHandle,
    params: PrincipalUpsertParams,
) -> Result<PrincipalUpsertResult, RpcError> {
    if params.record.id.trim().is_empty() {
        return Err(RpcError::from_kind(
            ErrorKind::InvalidParams,
            "principal.id must not be empty",
        ));
    }

    let existing = storage.get_principal(&params.record.id);
    let mut record = params.record;
    let mode = params.token_mode.unwrap_or(TokenMode::Keep);

    let raw_token = match mode {
        TokenMode::Keep => {
            if record.token_hashes.is_empty() {
                if let Some(ex) = existing {
                    record.token_hashes = ex.token_hashes;
                }
            }
            None
        }
        TokenMode::Append => {
            if let Some(ex) = existing {
                for h in ex.token_hashes {
                    if !record.token_hashes.contains(&h) {
                        record.token_hashes.push(h);
                    }
                }
            }
            let raw = generate_random_token();
            record.token_hashes.push(sha256_hex(raw.as_bytes()));
            Some(raw)
        }
        TokenMode::Replace => {
            let raw = generate_random_token();
            record.token_hashes = vec![sha256_hex(raw.as_bytes())];
            Some(raw)
        }
    };

    let pid = record.id.clone();
    storage
        .execute(StorageCommand::UpsertPrincipal { record })
        .await?;

    Ok(PrincipalUpsertResult {
        principal_id: pid,
        raw_token,
    })
}

#[cfg(feature = "cloud")]
pub async fn handle_principal_revoke(
    storage: &StorageHandle,
    registry: &SessionRegistry,
    params: PrincipalRevokeParams,
) -> Result<PrincipalRevokeResult, RpcError> {
    let existed = match storage
        .execute(StorageCommand::DeletePrincipal {
            principal_id: params.principal_id.clone(),
        })
        .await?
    {
        CommandResult::Bool(b) => b,
        _ => false,
    };
    if !existed {
        return Err(RpcError::from_kind(
            ErrorKind::NotFound,
            format!("principal `{}` not found", params.principal_id),
        ));
    }
    let evicted = registry.evict_principal(&params.principal_id);
    Ok(PrincipalRevokeResult {
        evicted_sessions: evicted,
    })
}

#[cfg(feature = "cloud")]
pub fn handle_principal_list(
    storage: &StorageHandle,
    params: PrincipalListParams,
) -> PrincipalListResult {
    let all: Vec<_> = storage
        .list_principals()
        .into_iter()
        .map(|p| p.redacted())
        .collect();
    let (items, next_cursor) = paginate_sorted(all, params.cursor.as_deref(), params.limit, |p| {
        p.id.as_str()
    });
    PrincipalListResult { items, next_cursor }
}

#[cfg(feature = "cloud")]
pub async fn handle_token_create(
    storage: &StorageHandle,
    params: TokenCreateParams,
) -> Result<TokenCreateResult, RpcError> {
    if params.ttl_seconds == 0 || params.ttl_seconds > 86_400 {
        return Err(RpcError::from_kind(
            ErrorKind::InvalidParams,
            "ttl_seconds must be between 1 and 86400",
        ));
    }
    if !matches!(params.role.as_str(), "node" | "member" | "admin") {
        return Err(RpcError::from_kind(
            ErrorKind::InvalidParams,
            format!("unsupported role `{}`", params.role),
        ));
    }

    let now = storage.now_ms();
    let expires_at_ms = now.saturating_add(params.ttl_seconds.saturating_mul(1000));
    let token_id = format!("tok_{}", ulid::Ulid::new());
    let raw_token = generate_random_token();
    let token_hash = sha256_hex(raw_token.as_bytes());

    storage
        .execute(StorageCommand::CreateEnrollmentToken {
            record: EnrollmentTokenRecord {
                token_id: token_id.clone(),
                token_hash,
                role: params.role,
                owner_user_id: None,
                allowed_machines: params.allowed_machines,
                created_at_ms: now,
                expires_at_ms,
                consumed_at_ms: None,
            },
        })
        .await?;

    Ok(TokenCreateResult {
        token_id,
        raw_token,
        expires_at_ms,
    })
}
