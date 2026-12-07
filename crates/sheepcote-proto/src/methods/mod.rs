//! All 8 OpenRPC kernel namespace contract definitions.

pub mod agent;
pub mod events;
pub mod filesystem;
pub mod inbox;
pub mod machine;
pub mod store;
pub mod system;
pub mod terminal;

pub use agent::*;
pub use events::*;
pub use filesystem::*;
pub use inbox::*;
pub use machine::*;
pub use store::*;
pub use system::*;
pub use terminal::*;

/// Default pagination limit across `*.list` RPCs.
pub const DEFAULT_LIST_LIMIT: u32 = 50;
/// Maximum pagination limit across `*.list` RPCs.
pub const MAX_LIST_LIMIT: u32 = 200;

/// Clamps an optional pagination limit into `[1, MAX_LIST_LIMIT]`.
pub fn clamp_list_limit(limit: Option<u32>) -> usize {
    limit.unwrap_or(DEFAULT_LIST_LIMIT).clamp(1, MAX_LIST_LIMIT) as usize
}
