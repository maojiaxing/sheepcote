//! All 8 kernel OpenRPC namespace services and unified `CloudRuntime` / `WorkerRuntime` routers.

#[cfg(feature = "cloud")]
pub mod agent;
#[cfg(feature = "cloud")]
pub mod events;
#[cfg(feature = "worker")]
pub mod filesystem;
#[cfg(feature = "cloud")]
pub mod inbox;
pub mod machine;
pub mod router;
#[cfg(feature = "cloud")]
pub mod store;
pub mod system;
#[cfg(feature = "worker")]
pub mod terminal;

use base64::Engine;
use sheepcote_proto::methods::{AgentAccessLevel, AgentSessionRecord, AgentSessionState};
use sheepcote_proto::rpc::{ErrorKind, RpcError};
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

/// Maximum parent-child subagent nesting depth (`root -> child -> grandchild`).
pub const MAX_SUBAGENT_DEPTH: usize = 2;

pub fn access_level_rank(access: AgentAccessLevel) -> u8 {
    match access {
        AgentAccessLevel::ReadOnly => 0,
        AgentAccessLevel::Workspace => 1,
        AgentAccessLevel::Full => 2,
    }
}

/// Validates a child session's parent chain (existence, active state, nesting depth, and access ceiling).
pub fn validate_child_session_chain<F>(
    parent_session_id: &str,
    requested_access: Option<AgentAccessLevel>,
    lookup: F,
) -> Result<(AgentSessionRecord, AgentAccessLevel), RpcError>
where
    F: Fn(&str) -> Option<AgentSessionRecord>,
{
    let parent = lookup(parent_session_id).ok_or_else(|| {
        RpcError::from_kind(
            ErrorKind::NotFound,
            format!("parent_session_id `{parent_session_id}` not found"),
        )
    })?;
    if parent.state != AgentSessionState::Active {
        return Err(RpcError::from_kind(
            ErrorKind::Conflict,
            format!("parent session `{parent_session_id}` is closed"),
        ));
    }
    let mut depth: usize = 1;
    let mut cur = parent.parent_session_id.clone();
    let mut seen = HashSet::new();
    seen.insert(parent.session_id.clone());
    while let Some(pid) = cur {
        if !seen.insert(pid.clone()) {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                "parent_session_id chain contains a cycle",
            ));
        }
        depth += 1;
        if depth > MAX_SUBAGENT_DEPTH {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                format!("max subagent nesting depth ({MAX_SUBAGENT_DEPTH}) exceeded"),
            ));
        }
        cur = lookup(&pid).and_then(|r| r.parent_session_id);
    }
    let effective_access = requested_access.unwrap_or(parent.access);
    if access_level_rank(effective_access) > access_level_rank(parent.access) {
        return Err(RpcError::from_kind(
            ErrorKind::Forbidden,
            format!(
                "child session access `{effective_access:?}` exceeds parent session access `{:?}`",
                parent.access
            ),
        ));
    }
    Ok((parent, effective_access))
}

/// Shared 60-second sliding-window rate limiter used by Cloud RPC and Inbox services.
#[derive(Default)]
pub struct SlidingWindowRateLimiter {
    windows: HashMap<String, VecDeque<Instant>>,
}

impl SlidingWindowRateLimiter {
    /// Records one event for `key` if under `limit_per_min` (`0` = unlimited),
    /// otherwise returns `Err(retry_after_ms)`.
    pub fn check_and_record(&mut self, key: &str, limit_per_min: u32) -> Result<(), u64> {
        if limit_per_min == 0 {
            return Ok(());
        }
        let now = Instant::now();
        let cutoff = now.checked_sub(Duration::from_secs(60)).unwrap_or(now);
        let q = self.windows.entry(key.to_string()).or_default();
        while q.front().is_some_and(|&t| t <= cutoff) {
            q.pop_front();
        }
        if q.len() as u32 >= limit_per_min {
            let oldest = q.front().copied().unwrap_or(now);
            let wait = Duration::from_secs(60)
                .saturating_sub(now.saturating_duration_since(oldest))
                .as_millis() as u64;
            return Err(wait.max(100));
        }
        q.push_back(now);
        Ok(())
    }
}

/// Encodes a simple pagination cursor (last returned ID) as URL-safe base64.
pub fn encode_cursor(last_key: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(last_key.as_bytes())
}

/// Decodes a cursor produced by `encode_cursor`.
pub fn decode_cursor(cursor: &str) -> Option<String> {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor.as_bytes())
        .ok()?;
    String::from_utf8(bytes).ok()
}

/// Applies cursor pagination over an already-sorted slice keyed by `key_fn`.
pub fn paginate_sorted<T, F>(
    items: Vec<T>,
    cursor: Option<&str>,
    limit: Option<u32>,
    key_fn: F,
) -> (Vec<T>, Option<String>)
where
    F: Fn(&T) -> &str,
{
    let lim = sheepcote_proto::methods::clamp_list_limit(limit);
    let after = cursor.and_then(decode_cursor);
    let mut filtered: Vec<T> = match after {
        Some(ref c) => items
            .into_iter()
            .filter(|it| key_fn(it) > c.as_str())
            .collect(),
        None => items,
    };
    let next_cursor = if filtered.len() > lim {
        filtered.truncate(lim);
        filtered.last().map(|last| encode_cursor(key_fn(last)))
    } else {
        None
    };
    (filtered, next_cursor)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sliding_window_rate_limiter_enforces_limit_and_zero_unlimited() {
        let mut rl = SlidingWindowRateLimiter::default();
        assert!(rl.check_and_record("k", 0).is_ok());
        assert!(rl.check_and_record("k", 2).is_ok());
        assert!(rl.check_and_record("k", 2).is_ok());
        assert!(rl.check_and_record("k", 2).is_err());
    }
}
