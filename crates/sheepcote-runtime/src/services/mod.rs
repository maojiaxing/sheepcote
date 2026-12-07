//! All 8 kernel OpenRPC namespace services and unified `HubRuntime` / `WorkerRuntime` routers.

pub mod agent;
pub mod events;
pub mod filesystem;
pub mod inbox;
pub mod machine;
pub mod router;
pub mod store;
pub mod system;
pub mod terminal;

use base64::Engine;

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
