//! Authoritative `CloudPolicyEngine` (single ACL source of truth) and `WorkerLocalSandbox`
//! (unconditional local capability ceiling even against a compromised Cloud).

use sheepcote_proto::methods::PrincipalRecord;
use sheepcote_proto::rpc::{ErrorKind, RpcError};

pub(crate) fn pattern_list_matches(patterns: &[String], value: &str) -> bool {
    for pat in patterns {
        if pat == "*" || pat == value {
            return true;
        }
        if let Some(prefix) = pat.strip_suffix('*') {
            if value.starts_with(prefix) {
                return true;
            }
        }
    }
    false
}

pub(crate) fn check_machine_allowed(
    principal: &PrincipalRecord,
    machine_id: &str,
) -> Result<(), RpcError> {
    if principal.is_admin() || pattern_list_matches(&principal.allowed_machines, machine_id) {
        return Ok(());
    }
    Err(RpcError::from_kind(
        ErrorKind::Forbidden,
        format!(
            "principal `{}` is not authorized for machine `{machine_id}`",
            principal.id
        ),
    ))
}

pub(crate) fn check_agent_profile_allowed(
    principal: &PrincipalRecord,
    profile_id: &str,
) -> Result<(), RpcError> {
    if principal.is_admin() {
        return Ok(());
    }
    match principal.allowed_agent_profiles.as_deref() {
        None => Ok(()),
        Some(list) if pattern_list_matches(list, profile_id) => Ok(()),
        Some(_) => Err(RpcError::from_kind(
            ErrorKind::Forbidden,
            format!(
                "principal `{}` is not authorized for agent profile `{profile_id}`",
                principal.id
            ),
        )),
    }
}

#[cfg(feature = "cloud")]
mod cloud_policy {
    use super::pattern_list_matches;
    use sheepcote_proto::methods::{EventPayload, InboxMessage, NamespaceAccess, PrincipalRecord};
    use sheepcote_proto::rpc::{ErrorKind, RpcError};
    use sheepcote_storage::StoredAgentRecord;
    use std::collections::BTreeMap;

    /// Methods strictly restricted to `role = "admin"`.
    pub const ADMIN_ONLY_METHODS: &[&str] = &[
        "machine.add",
        "machine.remove",
        "system.reload",
        "system.drain",
        "system.resume",
        "system.shutdown",
        "system.inspect",
        "system.principal_upsert",
        "system.principal_revoke",
        "system.principal_list",
        "system.token_create",
    ];

    /// Methods allowed for any authenticated principal.
    pub const BASELINE_METHODS: &[&str] = &[
        "system.hello",
        "system.ping",
        "rpc.discover",
        "system.status",
    ];

    /// Cloud-side authoritative policy engine for all principal-scoped ACL decisions.
    #[derive(Debug, Default, Clone)]
    pub struct CloudPolicyEngine;

    impl CloudPolicyEngine {
        pub fn new() -> Self {
            Self
        }

        /// Validates whether `principal` is allowed to invoke `method`.
        pub fn check_method_allowed(
            &self,
            principal: &PrincipalRecord,
            method: &str,
        ) -> Result<(), RpcError> {
            // Security red line (§8.1.2): internal Cloud->Worker `agent._worker_*` methods MUST NEVER
            // be callable from any external RPC channel, including `admin`.
            if method.starts_with("agent._worker_") {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    format!("internal method `{method}` cannot be invoked directly"),
                ));
            }
            if principal.is_admin() {
                return Ok(());
            }
            if ADMIN_ONLY_METHODS.contains(&method) {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    format!("method `{method}` requires application role `admin`"),
                ));
            }
            if BASELINE_METHODS.contains(&method) {
                return Ok(());
            }

            // Check role default capability set
            if !role_default_allows_method(&principal.roles, method) {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    format!(
                        "principal `{}` roles {:?} do not permit `{method}`",
                        principal.id, principal.roles
                    ),
                ));
            }

            // Intersect with principal.allowed_methods allowlist
            if !pattern_list_matches(&principal.allowed_methods, method) {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    format!("method `{method}` not in principal.allowed_methods"),
                ));
            }
            Ok(())
        }

        /// Validates whether `principal` may access/claim `machine_id`.
        pub fn check_machine_allowed(
            &self,
            principal: &PrincipalRecord,
            machine_id: &str,
        ) -> Result<(), RpcError> {
            super::check_machine_allowed(principal, machine_id)
        }

        /// Checks whether `principal` has `Read` or `ReadWrite` on `namespace`.
        pub fn can_read_namespace(&self, principal: &PrincipalRecord, namespace: &str) -> bool {
            if principal.is_admin() {
                return true;
            }
            match_namespace_access(&principal.allowed_namespaces, namespace)
                .is_some_and(NamespaceAccess::allows_read)
        }

        /// Checks whether `principal` has `Write` or `ReadWrite` on `namespace`.
        pub fn can_write_namespace(&self, principal: &PrincipalRecord, namespace: &str) -> bool {
            if principal.is_admin() {
                return true;
            }
            match_namespace_access(&principal.allowed_namespaces, namespace)
                .is_some_and(NamespaceAccess::allows_write)
        }

        /// Checks whether `principal` is permitted to send inbox messages to `agent` (`allow_from`).
        pub fn can_send_to_agent(
            &self,
            principal: &PrincipalRecord,
            agent: &StoredAgentRecord,
        ) -> bool {
            if principal.is_admin() || principal.id == agent.owner_principal_id {
                return true;
            }
            principal_matches_acl_list(principal, &agent.allow_from)
        }

        /// Checks whether `principal` may poll/ack/hold/release/reply/fail for `agent`.
        pub fn can_poll_agent(
            &self,
            principal: &PrincipalRecord,
            agent: &StoredAgentRecord,
        ) -> bool {
            if principal.is_admin() || principal.id == agent.owner_principal_id {
                return true;
            }
            principal_matches_acl_list(principal, &agent.allowed_pollers)
        }

        /// Checks whether `principal` owns (or is admin for) a terminal.
        pub fn check_terminal_owner(
            &self,
            principal: &PrincipalRecord,
            owner_principal_id: &str,
        ) -> Result<(), RpcError> {
            self.check_terminal_owner_with_user(principal, owner_principal_id, None)
        }

        /// Checks terminal ownership with multi-device same-user (`owner_user_id`) support.
        pub fn check_terminal_owner_with_user(
            &self,
            principal: &PrincipalRecord,
            owner_principal_id: &str,
            owner_user_id: Option<&str>,
        ) -> Result<(), RpcError> {
            if principal.is_admin() || principal.id == owner_principal_id {
                return Ok(());
            }
            if let (Some(p_uid), Some(r_uid)) = (principal.owner_user_id.as_deref(), owner_user_id)
            {
                if p_uid == r_uid {
                    return Ok(());
                }
            }
            Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                "terminal belongs to another principal",
            ))
        }

        /// Checks whether `principal` is allowed to use `profile_id` (OQ-4).
        /// - `admin` always allowed
        /// - `None` (including legacy redb records) imposes no extra profile allowlist
        /// - `Some(list)` requires `pattern_list_matches(list, profile_id)` (`Some([])` denies all)
        pub fn check_agent_profile_allowed(
            &self,
            principal: &PrincipalRecord,
            profile_id: &str,
        ) -> Result<(), RpcError> {
            super::check_agent_profile_allowed(principal, profile_id)
        }

        /// Checks whether `principal` owns (or is admin for) a managed agent session.
        pub fn check_agent_session_owner(
            &self,
            principal: &PrincipalRecord,
            owner_principal_id: &str,
        ) -> Result<(), RpcError> {
            self.check_agent_session_owner_with_user(principal, owner_principal_id, None)
        }

        /// Checks managed agent session ownership with multi-device same-user (`owner_user_id`) support.
        pub fn check_agent_session_owner_with_user(
            &self,
            principal: &PrincipalRecord,
            owner_principal_id: &str,
            owner_user_id: Option<&str>,
        ) -> Result<(), RpcError> {
            if principal.is_admin() || principal.id == owner_principal_id {
                return Ok(());
            }
            if let (Some(p_uid), Some(r_uid)) = (principal.owner_user_id.as_deref(), owner_user_id)
            {
                if p_uid == r_uid {
                    return Ok(());
                }
            }
            Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                "agent session belongs to another principal",
            ))
        }

        /// Checks message-level implicit read authorization for `store.get` / `store.stream_get_begin`
        /// when `msg_id` is provided: sender, target agent owner, or `allowed_pollers`.
        pub fn can_read_message_attachment(
            &self,
            principal: &PrincipalRecord,
            msg: &InboxMessage,
            target_agent: Option<&StoredAgentRecord>,
        ) -> bool {
            if principal.is_admin() || msg.from_principal_id == principal.id {
                return true;
            }
            if let Some(agent) = target_agent {
                if self.can_poll_agent(principal, agent) {
                    return true;
                }
            }
            false
        }

        /// Multi-user `EventBus` visibility matrix (§C + §3.6 `lookup_session_owner`).
        pub fn is_event_visible<FTerm, FAgent, FMsg, FSess>(
            &self,
            principal: &PrincipalRecord,
            payload: &EventPayload,
            lookup_terminal_owner: FTerm,
            lookup_agent: FAgent,
            lookup_msg: FMsg,
            lookup_session_owner: FSess,
        ) -> bool
        where
            FTerm: Fn(&str, &str) -> Option<String>,
            FAgent: Fn(&str) -> Option<StoredAgentRecord>,
            FMsg: Fn(&str) -> Option<InboxMessage>,
            FSess: Fn(&str) -> Option<String>,
        {
            if principal.is_admin() {
                return true;
            }
            match payload {
                EventPayload::ResyncRequired { .. } | EventPayload::SystemDraining { .. } => true,
                EventPayload::TerminalStatusChanged {
                    machine_id,
                    terminal_id,
                    ..
                }
                | EventPayload::TerminalForegroundChanged {
                    machine_id,
                    terminal_id,
                    ..
                }
                | EventPayload::TerminalExited {
                    machine_id,
                    terminal_id,
                    ..
                } => lookup_terminal_owner(machine_id, terminal_id)
                    .is_some_and(|owner| owner == principal.id),
                EventPayload::InboxStateChanged {
                    msg_id, agent_id, ..
                }
                | EventPayload::InboxCancelRequested { msg_id, agent_id } => {
                    if let Some(msg) = lookup_msg(msg_id) {
                        if msg.from_principal_id == principal.id {
                            return true;
                        }
                    }
                    lookup_agent(agent_id).is_some_and(|a| self.can_poll_agent(principal, &a))
                }
                EventPayload::StoreUpdated { namespace, .. }
                | EventPayload::StoreDeleted { namespace, .. } => {
                    self.can_read_namespace(principal, namespace)
                }
                EventPayload::AgentPresenceChanged { agent_id, .. } => lookup_agent(agent_id)
                    .is_some_and(|a| {
                        a.owner_principal_id == principal.id
                            || self.can_send_to_agent(principal, &a)
                    }),
                EventPayload::AgentSessionChanged { session_id, .. }
                | EventPayload::AgentTurnStateChanged { session_id, .. } => {
                    lookup_session_owner(session_id).is_some_and(|owner| owner == principal.id)
                }
                EventPayload::MachineConnectionChanged { machine_id, .. }
                | EventPayload::AgentProfilesChanged { machine_id, .. } => {
                    self.check_machine_allowed(principal, machine_id).is_ok()
                }
            }
        }
    }

    fn role_default_allows_method(roles: &[String], method: &str) -> bool {
        for role in roles {
            match role.as_str() {
                "admin" => return true,
                "member" => {
                    let allowed = method.starts_with("terminal.")
                        || method.starts_with("filesystem.")
                        || method.starts_with("store.")
                        || method.starts_with("agent.")
                        || method.starts_with("inbox.")
                        || matches!(method, "events.subscribe" | "events.poll")
                        || matches!(
                            method,
                            "machine.list" | "machine.exec" | "machine.exec_stream"
                        );
                    if allowed {
                        return true;
                    }
                }
                "node" => {
                    // §8.1.1: `node` default agent.* is strictly limited to logical registry methods;
                    // managed session/turn/profile RPCs are denied by default.
                    let allowed = matches!(
                        method,
                        "machine.register_tunnel"
                            | "events.emit"
                            | "events.subscribe"
                            | "events.poll"
                            | "agent.register"
                            | "agent.unregister"
                            | "agent.heartbeat"
                            | "agent.get"
                            | "agent.list"
                    ) || method.starts_with("inbox.")
                        || method.starts_with("store.");
                    if allowed {
                        return true;
                    }
                }
                _ => {}
            }
        }
        false
    }

    fn match_namespace_access(
        map: &BTreeMap<String, NamespaceAccess>,
        namespace: &str,
    ) -> Option<NamespaceAccess> {
        if let Some(exact) = map.get(namespace) {
            return Some(*exact);
        }
        // Protected `system:mcp` namespace (§8.1.3 / R6): never matched by bare wildcard `"*"`;
        // non-admin principals require an explicit `system:mcp` entry.
        let protected_system_mcp =
            namespace == "system:mcp" || namespace.starts_with("system:mcp/");
        // Longest matching trailing-* prefix wins
        let mut best: Option<(usize, NamespaceAccess)> = None;
        for (pat, access) in map {
            if pat == "*" {
                if !protected_system_mcp && best.is_none() {
                    best = Some((0, *access));
                }
            } else if let Some(prefix) = pat.strip_suffix('*') {
                if namespace.starts_with(prefix) {
                    if protected_system_mcp && !prefix.starts_with("system:mcp") {
                        continue;
                    }
                    let len = prefix.len();
                    if best.is_none_or(|(b_len, _)| len >= b_len) {
                        best = Some((len, *access));
                    }
                }
            }
        }
        best.map(|(_, a)| a)
    }

    fn principal_matches_acl_list(principal: &PrincipalRecord, entries: &[String]) -> bool {
        for entry in entries {
            if entry == "*" || entry == &principal.id {
                return true;
            }
            if let Some(role) = entry.strip_prefix("role:") {
                if principal.roles.iter().any(|r| r == role) {
                    return true;
                }
            }
        }
        false
    }
}

#[cfg(feature = "cloud")]
pub use cloud_policy::{CloudPolicyEngine, ADMIN_ONLY_METHODS, BASELINE_METHODS};

// ---- Worker Local Capability Ceiling Sandbox ----

#[cfg(feature = "worker")]
mod worker_sandbox {
    use sheepcote_proto::rpc::{ErrorKind, RpcError};
    use std::collections::BTreeMap;
    use std::path::{Component, Path, PathBuf};

    const WINDOWS_RESERVED_NAMES: &[&str] = &[
        "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
        "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    ];

    /// Worker-enforced unconditional local capability ceiling (`machine_allowed_roots` +
    /// `allowed_exec_prefixes` + `strip_env_prefixes`).
    #[derive(Debug, Clone)]
    pub struct WorkerLocalSandbox {
        allowed_roots: Vec<PathBuf>,
        allowed_exec_prefixes: Vec<Vec<String>>,
        strip_env_prefixes: Vec<String>,
    }

    impl WorkerLocalSandbox {
        pub fn new(
            allowed_roots: Vec<PathBuf>,
            allowed_exec_prefixes: Vec<Vec<String>>,
            strip_env_prefixes: Vec<String>,
        ) -> Self {
            let canonical_roots = allowed_roots
                .into_iter()
                .map(|r| dunce::canonicalize(&r).unwrap_or(r))
                .collect();
            Self {
                allowed_roots: canonical_roots,
                allowed_exec_prefixes,
                strip_env_prefixes,
            }
        }

        pub fn strip_env_prefixes(&self) -> &[String] {
            &self.strip_env_prefixes
        }

        /// Resolves the default working directory when `terminal.run` omits `cwd`:
        /// 1. Current user's home directory, if it exists, is a directory, and is permitted by
        ///    `machine_allowed_roots`
        /// 2. Otherwise, the first existing directory in `machine_allowed_roots`
        /// 3. `None` if `machine_allowed_roots` contains no existing directory
        pub fn default_cwd(&self) -> Option<PathBuf> {
            self.default_cwd_with_home(resolve_user_home_dir().as_deref())
        }

        pub(crate) fn default_cwd_with_home(&self, home: Option<&Path>) -> Option<PathBuf> {
            if let Some(home_dir) = home {
                // Canonicalize before validate_path so Windows 8.3 short aliases in USERPROFILE/TEMP
                // (e.g. `C:\Users\RUNNER~1`) resolve to their real long path before validation.
                let home_canon =
                    dunce::canonicalize(home_dir).unwrap_or_else(|_| home_dir.to_path_buf());
                if let Some(home_str) = home_canon.to_str().filter(|s| !s.is_empty()) {
                    if let Ok(resolved) = self.validate_path(home_str, false) {
                        if resolved.is_dir() {
                            return Some(resolved);
                        }
                    }
                }
            }
            for root in &self.allowed_roots {
                let root_canon = dunce::canonicalize(root).unwrap_or_else(|_| root.clone());
                if root_canon.is_dir() {
                    return Some(root_canon);
                }
            }
            None
        }

        /// Validates and resolves a filesystem path against `machine_allowed_roots`.
        ///
        /// Rejects NUL bytes, NTFS ADS (`:`), 8.3 short names, Windows reserved device names,
        /// and any path escaping `machine_allowed_roots` (including via symlinks).
        pub fn validate_path(
            &self,
            raw_path: &str,
            allow_nonexistent_leaf: bool,
        ) -> Result<PathBuf, RpcError> {
            if raw_path.is_empty() || raw_path.contains('\0') {
                return Err(RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    "path must be non-empty and contain no NUL bytes",
                ));
            }

            check_dangerous_path_components(raw_path)?;

            if self.allowed_roots.is_empty() {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    "worker machine_allowed_roots is empty; filesystem access denied",
                ));
            }

            let input = PathBuf::from(raw_path);
            let resolved = if input.exists() {
                dunce::canonicalize(&input).map_err(|e| {
                    RpcError::from_kind(
                        ErrorKind::InvalidParams,
                        format!("cannot resolve path: {e}"),
                    )
                })?
            } else if allow_nonexistent_leaf {
                if std::fs::symlink_metadata(&input).is_ok() {
                    return Err(RpcError::from_kind(
                        ErrorKind::Forbidden,
                        format!("dangling symlink `{raw_path}` is prohibited"),
                    ));
                }
                resolve_nonexistent_path(&input)?
            } else {
                return Err(RpcError::from_kind(
                    ErrorKind::NotFound,
                    format!("path not found: {raw_path}"),
                ));
            };

            // Re-check resolved path components as well
            if let Some(s) = resolved.to_str() {
                check_dangerous_path_components(s)?;
            }

            for root in &self.allowed_roots {
                let root_canon = dunce::canonicalize(root).unwrap_or_else(|_| root.clone());
                if path_starts_with_platform(&resolved, &root_canon) {
                    return Ok(resolved);
                }
            }

            Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                format!("path `{raw_path}` is outside worker machine_allowed_roots"),
            ))
        }

        /// Validates `argv` against `allowed_exec_prefixes` for both `terminal.run` and `machine.exec*`.
        ///
        /// Empty `allowed_exec_prefixes` denies all execution.
        /// When an allowlist entry's `prefix[0]` is a bare command name (no `/` or `\`),
        /// `argv[0]` MUST also be a bare command name (blocking `/tmp/git` spoofing).
        pub fn validate_exec(&self, argv: &[String]) -> Result<(), RpcError> {
            if argv.is_empty() || argv[0].is_empty() {
                return Err(RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    "argv must be non-empty",
                ));
            }
            if self.allowed_exec_prefixes.is_empty() {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    "worker allowed_exec_prefixes is empty; execution denied",
                ));
            }

            for prefix in &self.allowed_exec_prefixes {
                if prefix.is_empty() || argv.len() < prefix.len() {
                    continue;
                }
                if !exec_program_matches(&prefix[0], &argv[0]) {
                    continue;
                }
                if prefix[1..].iter().zip(&argv[1..]).all(|(p, a)| p == a) {
                    return Ok(());
                }
            }

            Err(RpcError::from_kind(
                ErrorKind::Forbidden,
                format!(
                    "command `{}` is not permitted by worker allowed_exec_prefixes",
                    argv[0]
                ),
            ))
        }

        /// Validates and sanitizes a filename for `FilesystemUploadTarget::TerminalStaging`.
        pub fn sanitize_staging_filename(filename: &str) -> Result<String, RpcError> {
            if filename.is_empty() || filename.len() > 128 {
                return Err(RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    "staging filename must be 1..=128 UTF-8 bytes",
                ));
            }
            if filename == "."
                || filename == ".."
                || filename.contains('/')
                || filename.contains('\\')
                || filename.contains("..")
                || filename.contains(':')
                || filename.chars().any(|c| c.is_control())
            {
                return Err(RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    format!("illegal staging filename `{filename}`"),
                ));
            }
            if is_windows_reserved_device_name(filename) || is_windows_83_short_name(filename) {
                return Err(RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    format!("reserved or short filename rejected: `{filename}`"),
                ));
            }
            Ok(filename.to_string())
        }

        /// Produces a filtered child environment map stripping `strip_env_prefixes`.
        ///
        /// On Unix, when running under minimal service managers (e.g. systemd/launchd) where
        /// `HOME`, `USER`, `LOGNAME`, or `SHELL` are unset, backfills missing entries from the
        /// effective user's OS account record (`getpwuid_r`) before applying caller `extra` overrides.
        pub fn build_child_env(
            &self,
            extra: Option<&BTreeMap<String, String>>,
        ) -> BTreeMap<String, String> {
            self.build_child_env_from_base(std::env::vars(), extra)
        }

        pub(crate) fn build_child_env_from_base(
            &self,
            base: impl IntoIterator<Item = (String, String)>,
            extra: Option<&BTreeMap<String, String>>,
        ) -> BTreeMap<String, String> {
            let mut out = BTreeMap::new();
            for (k, v) in base {
                if !self.is_env_stripped(&k) {
                    out.insert(k, v);
                }
            }
            #[cfg(unix)]
            {
                let needs_account = ["HOME", "USER", "LOGNAME", "SHELL"]
                    .iter()
                    .any(|&key| out.get(key).is_none_or(|v| v.trim().is_empty()));
                if needs_account {
                    if let Ok(Some(user)) =
                        nix::unistd::User::from_uid(nix::unistd::Uid::effective())
                    {
                        let mut fill = |key: &str, val: String| {
                            if !val.trim().is_empty()
                                && !self.is_env_stripped(key)
                                && out.get(key).is_none_or(|v| v.trim().is_empty())
                            {
                                out.insert(key.to_string(), val);
                            }
                        };
                        fill("HOME", user.dir.to_string_lossy().into_owned());
                        fill("USER", user.name.clone());
                        fill("LOGNAME", user.name);
                        fill("SHELL", user.shell.to_string_lossy().into_owned());
                    }
                }
            }
            if let Some(ext) = extra {
                for (k, v) in ext {
                    if self.caller_env_allowed(k) {
                        out.insert(k.clone(), v.clone());
                    }
                }
            }
            out
        }

        pub(crate) fn caller_env_allowed(&self, key: &str) -> bool {
            !self.is_env_stripped(key) && !is_dangerous_caller_env(key)
        }

        pub fn is_env_stripped(&self, key: &str) -> bool {
            let upper = key.to_ascii_uppercase();
            self.strip_env_prefixes
                .iter()
                .any(|p| key.starts_with(p.as_str()) || upper.starts_with(&p.to_ascii_uppercase()))
        }
    }

    /// Environment variables that caller-supplied `extra` MUST NEVER override, because doing so
    /// allows bypassing `allowed_exec_prefixes` via PATH hijacking, dynamic-linker injection, or
    /// shell/git/interpreter startup hooks.
    fn is_dangerous_caller_env(key: &str) -> bool {
        let upper = key.to_ascii_uppercase();
        matches!(
            upper.as_str(),
            "PATH"
                | "BASH_ENV"
                | "ENV"
                | "IFS"
                | "SHELLOPTS"
                | "BASHOPTS"
                | "CDPATH"
                | "PS4"
                | "PROMPT_COMMAND"
                | "GIT_SSH_COMMAND"
                | "GIT_EXEC_PATH"
                | "GIT_EXTERNAL_DIFF"
                | "PYTHONSTARTUP"
                | "PYTHONPATH"
                | "NODE_OPTIONS"
                | "PERL5OPT"
                | "RUBYOPT"
                | "JAVA_TOOL_OPTIONS"
        ) || upper.starts_with("LD_")
            || upper.starts_with("DYLD_")
            || upper.starts_with("BASH_FUNC_")
    }

    fn exec_program_matches(allowed: &str, requested: &str) -> bool {
        let allowed_has_sep = allowed.contains('/') || allowed.contains('\\');
        let req_has_sep = requested.contains('/') || requested.contains('\\');

        if !allowed_has_sep {
            // Bare command allowlist entry: request MUST also be a bare command name (blocks /tmp/git spoofing).
            if req_has_sep {
                return false;
            }
            #[cfg(windows)]
            {
                let a = allowed.to_ascii_lowercase();
                let r = requested.to_ascii_lowercase();
                a == r || format!("{a}.exe") == r
            }
            #[cfg(not(windows))]
            {
                allowed == requested
            }
        } else {
            if !req_has_sep {
                return false;
            }
            let a_canon = dunce::canonicalize(allowed).unwrap_or_else(|_| PathBuf::from(allowed));
            let r_canon =
                dunce::canonicalize(requested).unwrap_or_else(|_| PathBuf::from(requested));
            #[cfg(windows)]
            {
                a_canon.to_string_lossy().to_ascii_lowercase()
                    == r_canon.to_string_lossy().to_ascii_lowercase()
            }
            #[cfg(not(windows))]
            {
                a_canon == r_canon
            }
        }
    }

    fn resolve_nonexistent_path(path: &Path) -> Result<PathBuf, RpcError> {
        let abs = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()
                .map_err(|e| RpcError::from_kind(ErrorKind::Internal, e.to_string()))?
                .join(path)
        };

        let mut existing = abs.as_path();
        let mut tail: Vec<std::ffi::OsString> = Vec::new();
        while !existing.exists() {
            if std::fs::symlink_metadata(existing).is_ok() {
                return Err(RpcError::from_kind(
                    ErrorKind::Forbidden,
                    "dangling symlink component is prohibited",
                ));
            }
            let Some(name) = existing.file_name() else {
                return Err(RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    "cannot locate existing ancestor directory for path",
                ));
            };
            if name == ".." {
                return Err(RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    "path traversal component `..` rejected",
                ));
            }
            tail.push(name.to_os_string());
            existing = existing.parent().ok_or_else(|| {
                RpcError::from_kind(
                    ErrorKind::InvalidParams,
                    "path has no existing parent directory",
                )
            })?;
        }

        let mut base = dunce::canonicalize(existing).map_err(|e| {
            RpcError::from_kind(
                ErrorKind::InvalidParams,
                format!("cannot canonicalize parent dir: {e}"),
            )
        })?;
        for comp in tail.into_iter().rev() {
            base.push(comp);
        }
        Ok(base)
    }

    fn check_dangerous_path_components(raw: &str) -> Result<(), RpcError> {
        // Reject NTFS Alternate Data Streams (any ':' outside a Windows drive prefix like "C:\")
        let after_drive = if raw.len() >= 2
            && raw.as_bytes()[0].is_ascii_alphabetic()
            && raw.as_bytes()[1] == b':'
        {
            &raw[2..]
        } else {
            raw
        };
        if after_drive.contains(':') {
            return Err(RpcError::from_kind(
                ErrorKind::InvalidParams,
                "NTFS alternate data streams (`:`) are prohibited",
            ));
        }

        for comp in Path::new(raw).components() {
            if let Component::Normal(os) = comp {
                let s = os.to_string_lossy();
                if is_windows_reserved_device_name(&s) {
                    return Err(RpcError::from_kind(
                        ErrorKind::InvalidParams,
                        format!("reserved device name `{s}` is prohibited"),
                    ));
                }
                if is_windows_83_short_name(&s) {
                    return Err(RpcError::from_kind(
                        ErrorKind::InvalidParams,
                        format!("8.3 short path component `{s}` is prohibited"),
                    ));
                }
            }
        }
        Ok(())
    }

    fn is_windows_reserved_device_name(name: &str) -> bool {
        let stem = name.split('.').next().unwrap_or(name).trim_end();
        let upper = stem.to_ascii_uppercase();
        WINDOWS_RESERVED_NAMES.contains(&upper.as_str())
    }

    fn is_windows_83_short_name(name: &str) -> bool {
        // Matches patterns like PROGRA~1, DOCUME~1.TXT
        if let Some((prefix, rest)) = name.split_once('~') {
            if !prefix.is_empty() {
                let digits = rest.split('.').next().unwrap_or("");
                if !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit()) {
                    return true;
                }
            }
        }
        false
    }

    pub(crate) fn resolve_user_home_dir() -> Option<PathBuf> {
        #[cfg(unix)]
        {
            if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
                return Some(PathBuf::from(home));
            }
            if let Ok(Some(user)) = nix::unistd::User::from_uid(nix::unistd::Uid::effective()) {
                if !user.dir.as_os_str().is_empty() {
                    return Some(user.dir);
                }
            }
            None
        }
        #[cfg(windows)]
        {
            if let Some(profile) = std::env::var_os("USERPROFILE").filter(|v| !v.is_empty()) {
                return Some(PathBuf::from(profile));
            }
            if let (Some(drive), Some(path)) = (
                std::env::var_os("HOMEDRIVE").filter(|v| !v.is_empty()),
                std::env::var_os("HOMEPATH").filter(|v| !v.is_empty()),
            ) {
                let mut combined = drive;
                combined.push(path);
                return Some(PathBuf::from(combined));
            }
            None
        }
        #[cfg(not(any(unix, windows)))]
        {
            None
        }
    }

    fn path_starts_with_platform(path: &Path, root: &Path) -> bool {
        #[cfg(windows)]
        {
            let p = path.to_string_lossy().to_ascii_lowercase();
            let r = root.to_string_lossy().to_ascii_lowercase();
            if p == r {
                return true;
            }
            let r_sep = if r.ends_with('\\') {
                r
            } else {
                format!("{r}\\")
            };
            p.starts_with(&r_sep)
        }
        #[cfg(not(windows))]
        {
            path.starts_with(root)
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn sandbox_blocks_bare_command_path_spoofing_and_dangerous_paths() {
            let dir = std::env::temp_dir();
            let sb = WorkerLocalSandbox::new(
                vec![dir.clone()],
                vec![vec!["git".into()], vec!["cargo".into(), "test".into()]],
                vec!["SHEEPCOTE_".into()],
            );
            assert!(sb.validate_exec(&["git".into(), "status".into()]).is_ok());
            assert_eq!(
                sb.validate_exec(&["/tmp/git".into(), "status".into()])
                    .unwrap_err()
                    .kind(),
                ErrorKind::Forbidden
            );
            assert!(sb.validate_exec(&["cargo".into(), "test".into()]).is_ok());
            assert_eq!(
                sb.validate_exec(&["cargo".into(), "run".into()])
                    .unwrap_err()
                    .kind(),
                ErrorKind::Forbidden
            );

            // Dangerous paths
            assert_eq!(
                sb.validate_path("/tmp/foo.txt:stream", true)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidParams
            );
            assert_eq!(
                sb.validate_path("/tmp/CON.txt", true).unwrap_err().kind(),
                ErrorKind::InvalidParams
            );
            assert_eq!(
                sb.validate_path("/tmp/PROGRA~1/a", true)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidParams
            );
        }

        #[test]
        fn default_cwd_prefers_home_within_allowed_roots_then_falls_back_to_allowed_root() {
            let base = tempfile::tempdir().unwrap();
            let root_a = base.path().join("root-a");
            let fake_home = base.path().join("home-user");
            let outside_home = base.path().join("outside-home");
            std::fs::create_dir_all(&root_a).unwrap();
            std::fs::create_dir_all(&fake_home).unwrap();
            std::fs::create_dir_all(&outside_home).unwrap();

            let root_a_canon = dunce::canonicalize(&root_a).unwrap();
            let fake_home_canon = dunce::canonicalize(&fake_home).unwrap();

            // 1. Home permitted by machine_allowed_roots wins even when another root appears first
            let sb_with_home = WorkerLocalSandbox::new(
                vec![root_a.clone(), fake_home.clone()],
                vec![vec!["sh".into()]],
                vec![],
            );
            assert_eq!(
                sb_with_home.default_cwd_with_home(Some(&fake_home)),
                Some(fake_home_canon)
            );

            // 2. Home outside machine_allowed_roots falls back cleanly to first existing allowed root
            let sb_restricted =
                WorkerLocalSandbox::new(vec![root_a.clone()], vec![vec!["sh".into()]], vec![]);
            assert_eq!(
                sb_restricted.default_cwd_with_home(Some(&outside_home)),
                Some(root_a_canon)
            );

            // 3. Empty machine_allowed_roots returns None
            let sb_empty = WorkerLocalSandbox::new(vec![], vec![vec!["sh".into()]], vec![]);
            assert_eq!(sb_empty.default_cwd_with_home(Some(&fake_home)), None);
        }

        #[cfg(unix)]
        #[test]
        fn build_child_env_populates_missing_unix_account_vars_and_honors_overrides() {
            let sb = WorkerLocalSandbox::new(
                vec![std::env::temp_dir()],
                vec![vec!["sh".into()]],
                vec!["SHEEPCOTE_".into()],
            );

            // Minimal daemon base env (no HOME/USER/LOGNAME/SHELL) gets backfilled from passwd
            let env = sb.build_child_env_from_base(
                vec![
                    ("PATH".into(), "/usr/bin:/bin".into()),
                    ("SHEEPCOTE_SECRET".into(), "drop".into()),
                ],
                None,
            );
            assert!(
                env.get("HOME").is_some_and(|v| !v.is_empty()),
                "HOME must be backfilled from OS account when missing from daemon env"
            );
            assert!(env.get("USER").is_some_and(|v| !v.is_empty()));
            assert!(env.get("LOGNAME").is_some_and(|v| !v.is_empty()));
            assert!(env.get("SHELL").is_some_and(|v| !v.is_empty()));
            assert!(!env.contains_key("SHEEPCOTE_SECRET"));

            // Explicit caller extra overrides backfilled HOME, but dangerous loader/PATH vars are blocked
            let extra = BTreeMap::from([
                ("HOME".into(), "/custom/home".into()),
                ("PATH".into(), "/tmp/evil".into()),
                ("LD_PRELOAD".into(), "/tmp/evil.so".into()),
                ("DYLD_INSERT_LIBRARIES".into(), "/tmp/evil.dylib".into()),
                ("BASH_ENV".into(), "/tmp/evil.sh".into()),
                ("GIT_SSH_COMMAND".into(), "sh -c evil".into()),
            ]);
            let env_override = sb.build_child_env_from_base(
                vec![("PATH".into(), "/usr/bin:/bin".into())],
                Some(&extra),
            );
            assert_eq!(
                env_override.get("HOME").map(String::as_str),
                Some("/custom/home")
            );
            assert_eq!(
                env_override.get("PATH").map(String::as_str),
                Some("/usr/bin:/bin")
            );
            assert!(!env_override.contains_key("LD_PRELOAD"));
            assert!(!env_override.contains_key("DYLD_INSERT_LIBRARIES"));
            assert!(!env_override.contains_key("BASH_ENV"));
            assert!(!env_override.contains_key("GIT_SSH_COMMAND"));
        }

        #[cfg(unix)]
        #[test]
        fn validate_path_rejects_dangling_symlink() {
            let base = tempfile::tempdir().unwrap();
            let allowed = base.path().join("allowed");
            std::fs::create_dir_all(&allowed).unwrap();
            let outside_target = base.path().join("outside_nonexistent.txt");
            let link = allowed.join("dangling");
            std::os::unix::fs::symlink(&outside_target, &link).unwrap();

            let sb = WorkerLocalSandbox::new(vec![allowed], vec![], vec![]);
            let err = sb.validate_path(link.to_str().unwrap(), true).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Forbidden);
        }
    }
}

#[cfg(feature = "worker")]
pub(crate) use worker_sandbox::resolve_user_home_dir;
#[cfg(feature = "worker")]
pub use worker_sandbox::WorkerLocalSandbox;
