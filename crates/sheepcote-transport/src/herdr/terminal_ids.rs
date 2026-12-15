//! Stable, herdr-core-compatible addresses for Sheepcote terminal IDs.
//!
//! Herdr terminal addresses are numeric `t...` IDs, while Sheepcote terminal IDs
//! are ULIDs. This map keeps the public address stable and stores the reverse
//! mapping needed to route later attach/read/kill requests back to the PTY.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const SYMBOLS: &[u8; 30] = b"0123456789bcdfghjkmnpqrstvwxyz";
const MAP_FILE: &str = "herdr_terminal_addresses.json";

#[derive(Debug, Default, Serialize, Deserialize)]
struct Entries {
    #[serde(default)]
    by_terminal: BTreeMap<String, String>,
    #[serde(default)]
    by_address: BTreeMap<String, String>,
}

/// A cloneable bidirectional map shared by all Herdr connections served by a Cloud.
#[derive(Debug, Clone, Default)]
pub struct HerdrTerminalAddressMap {
    entries: Arc<Mutex<Entries>>,
    path: Option<Arc<PathBuf>>,
}

impl HerdrTerminalAddressMap {
    /// Opens (or creates) the persisted mapping under the configured Cloud state directory.
    pub fn open(state_dir: &Path) -> Self {
        let path = state_dir.join(MAP_FILE);
        let entries = std::fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default();
        Self {
            entries: Arc::new(Mutex::new(entries)),
            path: Some(Arc::new(path)),
        }
    }

    /// Returns the stable public Herdr address for an internal terminal ID.
    pub fn address_for(&self, terminal_id: &str) -> String {
        if let Some(address) = self.entries.lock().unwrap().by_terminal.get(terminal_id) {
            return address.clone();
        }

        let digest = Sha256::digest(terminal_id.as_bytes());
        let mut candidate = u32::from_be_bytes(digest[..4].try_into().unwrap()).max(1);
        let mut entries = self.entries.lock().unwrap();
        if let Some(address) = entries.by_terminal.get(terminal_id) {
            return address.clone();
        }
        let address = loop {
            let address = encode_id(candidate);
            match entries.by_address.get(&address) {
                None => break address,
                Some(existing) if existing == terminal_id => break address,
                Some(_) => candidate = candidate.wrapping_add(1).max(1),
            }
        };
        entries
            .by_terminal
            .insert(terminal_id.to_string(), address.clone());
        entries
            .by_address
            .insert(address.clone(), terminal_id.to_string());
        self.persist(&entries);
        address
    }

    /// Resolves a Herdr terminal address to its native ID. Machine-qualified addresses
    /// retain their machine prefix in `address_for_request`.
    pub fn terminal_id_for(&self, address: &str) -> Option<String> {
        let local = address.split_once('/').map_or(address, |(machine, local)| {
            if machine.is_empty() || local.contains('/') {
                ""
            } else {
                local
            }
        });
        (!local.is_empty())
            .then(|| self.entries.lock().unwrap().by_address.get(local).cloned())
            .flatten()
    }

    /// Converts a native terminal address (optionally machine-qualified) to a public Herdr address.
    pub fn public_address_for(&self, address: &str) -> String {
        match address.split_once('/') {
            Some((machine, local)) if !machine.is_empty() && !local.contains('/') => {
                format!("{machine}/{}", self.address_for(local))
            }
            Some(_) => address.to_string(),
            None => self.address_for(address),
        }
    }

    /// Rewrites a public address (optionally `machine/address`) to its native terminal ID.
    /// Unknown strings pass through so existing direct Sheepcote IDs remain accepted.
    pub fn address_for_request(&self, address: &str) -> String {
        let (machine, local) = match address.split_once('/') {
            Some((machine, local)) if !machine.is_empty() && !local.contains('/') => {
                (Some(machine), local)
            }
            Some(_) => return address.to_string(),
            None => (None, address),
        };
        let entries = self.entries.lock().unwrap();
        let Some(native) = entries.by_address.get(local) else {
            return address.to_string();
        };
        match machine {
            Some(machine) => format!("{machine}/{native}"),
            None => native.clone(),
        }
    }

    fn persist(&self, entries: &Entries) {
        let Some(path) = &self.path else { return };
        let path = path.as_path();
        let result = (|| {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let bytes = serde_json::to_vec(entries).map_err(std::io::Error::other)?;
            let tmp = path.with_extension("json.tmp");
            std::fs::write(&tmp, bytes)?;
            match std::fs::rename(&tmp, path) {
                Ok(()) => Ok(()),
                Err(first) if path.exists() => {
                    std::fs::remove_file(path)?;
                    std::fs::rename(&tmp, path).map_err(|_| first)
                }
                Err(e) => Err(e),
            }
        })();
        if let Err(error) = result {
            tracing::warn!(path = %path.display(), %error, "failed persisting Herdr terminal addresses");
        }
    }
}

/// Encodes a positive u32 as the base-30 spelling accepted by herdr-core's `t` IDs.
fn encode_id(id: u32) -> String {
    debug_assert!(id > 0);
    let mut rest = u64::from(id) - 1;
    let mut size = 9u64;
    let mut len = 0usize;
    while rest >= size {
        rest -= size;
        size *= 30;
        len += 1;
    }
    let mut tail = vec![0u8; len];
    for byte in tail.iter_mut().rev() {
        *byte = SYMBOLS[(rest % 30) as usize];
        rest /= 30;
    }
    format!(
        "t{}{}",
        rest + 1,
        String::from_utf8(tail).expect("ASCII alphabet")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir() -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "sheepcote-herdr-terminal-addresses-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    fn parse_core_id(address: &str) -> Option<u32> {
        let rest = address.strip_prefix('t')?;
        if rest.is_empty() || !rest.starts_with(|c: char| ('1'..='9').contains(&c)) {
            return None;
        }
        let mut symbols = rest.bytes().map(|byte| {
            SYMBOLS
                .iter()
                .position(|&symbol| symbol == byte)
                .map(|n| n as u64)
        });
        let mut value = symbols.next()?? - 1;
        let mut before = 0u64;
        let mut size = 9u64;
        for digit in symbols {
            let digit = digit?;
            value = value.checked_mul(30)?.checked_add(digit)?;
            before = before.checked_add(size)?;
            size = size.checked_mul(30)?;
        }
        u32::try_from(before.checked_add(value)?.checked_add(1)?).ok()
    }

    #[test]
    fn maps_addresses_to_core_ids_and_back_across_reload() {
        let temp = temp_dir();
        let first = HerdrTerminalAddressMap::open(&temp);
        let native = "term_01JGF5DK1ZB8K3T95P6M7AQ4RX";
        let address = first.address_for(native);
        assert!(parse_core_id(&address).is_some());
        assert_eq!(first.terminal_id_for(&address).as_deref(), Some(native));
        assert_eq!(
            first.address_for_request(&format!("remote/{address}")),
            format!("remote/{native}")
        );

        let after_restart = HerdrTerminalAddressMap::open(&temp);
        assert_eq!(after_restart.address_for(native), address);
        assert_eq!(
            after_restart.terminal_id_for(&address).as_deref(),
            Some(native)
        );
        assert_eq!(after_restart.address_for_request(&address), native);
        std::fs::remove_dir_all(temp).unwrap();
    }

    #[test]
    fn distinct_terminals_never_share_a_public_address() {
        let map = HerdrTerminalAddressMap::default();
        let a = map.address_for("term_a");
        let b = map.address_for("term_b");
        assert_ne!(a, b);
        assert_eq!(map.terminal_id_for(&a).as_deref(), Some("term_a"));
        assert_eq!(map.terminal_id_for(&b).as_deref(), Some("term_b"));
    }
}
