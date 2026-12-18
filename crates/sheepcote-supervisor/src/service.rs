//! Generic service specifications (`ServiceSpec`), declarative `services.d/*.toml` loading
//! with strict System-mode permissions & duplicate rejection (ID-1), and DAG topological sorting.

use crate::layout::validate_id_segment;
#[cfg(any(feature = "daemon", feature = "reload"))]
use crate::layout::InstallMode;
use crate::process::health::HealthPolicy;
#[cfg(any(feature = "daemon", feature = "reload"))]
use anyhow::Context;
use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
#[cfg(any(feature = "daemon", feature = "reload"))]
use std::fs;
use std::path::{Path, PathBuf};

/// Validated service identifier (`[a-z0-9][a-z0-9_-]{0,63}`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ServiceId(String);

impl ServiceId {
    pub fn new(id: impl Into<String>) -> Result<Self> {
        let s = id.into();
        validate_id_segment(&s).map_err(|e| anyhow!(e))?;
        Ok(Self(s))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ServiceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for ServiceId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Service lifecycle model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ServiceLifecycle {
    /// Kept alive automatically by Supervisor while enabled & desired.
    Persistent,
    /// Started only on explicit `service.ensure` (e.g. PTY Holder); never auto-restarted on idle exit.
    OnDemand {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        idle_timeout_ms: Option<u64>,
    },
}

impl Default for ServiceLifecycle {
    fn default() -> Self {
        Self::Persistent
    }
}

/// Process invocation command specification (supports `${track_bin}` placeholder).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CommandSpec {
    /// Executable path or `${track_bin}` placeholder resolved from the service's release track.
    pub program: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<PathBuf>,
}

impl CommandSpec {
    /// Resolves `${track_bin}` in `program` and `args`.
    pub fn resolve_program(&self, track_bin: Option<&Path>) -> Result<PathBuf> {
        if self.program == "${track_bin}" || self.program.is_empty() {
            let bin = track_bin.ok_or_else(|| {
                anyhow!("command uses ${{track_bin}} but no release track binary is available")
            })?;
            return Ok(bin.to_path_buf());
        }
        if let Some(bin) = track_bin {
            let replaced = self.program.replace("${track_bin}", &bin.to_string_lossy());
            Ok(PathBuf::from(replaced))
        } else {
            Ok(PathBuf::from(&self.program))
        }
    }
}

/// Blue-Green traffic handover mechanism (OQ-5, ID-5, ID-6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum BlueGreenMode {
    /// Built-in L4 TCP/UDS Switchboard proxy (default, cross-platform).
    ProxyHandover,
    /// Unix standard systemd `LISTEN_FDS` / `LISTEN_PID` socket inheritance (zero proxy overhead).
    FdHandover {
        #[serde(default)]
        fallback_to_proxy: bool,
    },
}

impl Default for BlueGreenMode {
    fn default() -> Self {
        Self::ProxyHandover
    }
}

/// Blue-Green deployment settings for a service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct BlueGreenSpec {
    pub mode: BlueGreenMode,
    /// External address owned by Supervisor (e.g. `"127.0.0.1:8080"` or `"127.0.0.1:0"`).
    pub public_listen: String,
    /// Force ephemeral loopback TCP (`127.0.0.1:0`) slot bindings even on Unix (ID-6).
    pub use_tcp_slots: bool,
    /// Keep Blue warm during Green observation for <10ms rollback (default `true`).
    pub keep_blue_warm: bool,
    /// Graceful drain timeout for old Blue slot after traffic switches to Green.
    pub drain_timeout_ms: u64,
    /// Observation period before committing Green and draining Blue (default 60s).
    pub observation_ms: u64,
}

impl Default for BlueGreenSpec {
    fn default() -> Self {
        Self {
            mode: BlueGreenMode::ProxyHandover,
            public_listen: "127.0.0.1:0".to_string(),
            use_tcp_slots: cfg!(windows),
            keep_blue_warm: true,
            drain_timeout_ms: 30_000,
            observation_ms: 60_000,
        }
    }
}

/// How a service is upgraded or handed over between versions.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "strategy", rename_all = "snake_case")]
pub enum HandoverStrategy {
    /// Drain -> Stop old -> Start new -> Observe -> Commit/Rollback (required for exclusive DB locks).
    #[default]
    StopThenStart,
    /// Dual-slot zero-downtime handover (stateless / shared-storage HTTP/Web backends).
    BlueGreen(BlueGreenSpec),
}

/// How a service reacts to `config.reload` or `service.reload`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReloadStrategy {
    #[default]
    None,
    SignalSighup,
    DriverReload,
    Restart,
    BlueGreen,
}

/// How a service participates in track updates.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdatePolicy {
    #[default]
    Coupled,
    DeferUntilIdle,
    Independent,
}

/// Configuration for the built-in `HttpDriver` (ID-4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HttpDriverConfig {
    /// Health probe path (default `"/healthz"`).
    pub health_path: String,
    /// Control endpoint prefix (default `"/_supervisor"`).
    pub control_prefix: String,
    /// Optional explicit HTTP endpoint (`"127.0.0.1:8080"` or `"unix:/path/to.sock"`).
    /// When omitted, discovered from `<service>.json`'s `listen_addr` or `endpoint`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
}

impl Default for HttpDriverConfig {
    fn default() -> Self {
        Self {
            health_path: "/healthz".to_string(),
            control_prefix: "/_supervisor".to_string(),
            endpoint: None,
        }
    }
}

/// Configuration for the built-in `LocalRpcDriver`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct LocalRpcDriverConfig {
    /// Local socket / pipe endpoint name inside `runtime_dir` (defaults to `<service_id>.sock`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint_name: Option<String>,
    /// Expected `role` reported by `system.status` during adoption (defaults to service ID).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_role: Option<String>,
}

impl Default for LocalRpcDriverConfig {
    fn default() -> Self {
        Self {
            endpoint_name: None,
            expected_role: None,
        }
    }
}

/// Generic declarative/programmatic specification of a supervised service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ServiceSpec {
    pub id: ServiceId,
    pub enabled: bool,
    pub lifecycle: ServiceLifecycle,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track_id: Option<String>,
    /// Driver identifier: `"process"`, `"http"`, `"local_rpc"`, or custom host driver name.
    pub driver_kind: String,
    pub command: CommandSpec,
    pub depends_on: Vec<ServiceId>,
    pub handover: HandoverStrategy,
    pub reload: ReloadStrategy,
    pub update_policy: UpdatePolicy,
    pub health: HealthPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpDriverConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_rpc: Option<LocalRpcDriverConfig>,
    /// For `OnDemand` services: if non-empty, only verified active processes belonging to these
    /// managed service IDs may invoke `service.ensure`.
    #[serde(default)]
    pub allowed_ensure_callers: Vec<ServiceId>,
    /// If true, service failure does not prevent dependents or siblings from starting.
    #[serde(default)]
    pub soft_dependency: bool,
}

impl Default for ServiceSpec {
    fn default() -> Self {
        Self {
            id: ServiceId("service".to_string()),
            enabled: true,
            lifecycle: ServiceLifecycle::Persistent,
            track_id: None,
            driver_kind: "process".to_string(),
            command: CommandSpec::default(),
            depends_on: Vec::new(),
            handover: HandoverStrategy::StopThenStart,
            reload: ReloadStrategy::None,
            update_policy: UpdatePolicy::Coupled,
            health: HealthPolicy::default(),
            state_dir: None,
            http: None,
            local_rpc: None,
            allowed_ensure_callers: Vec::new(),
            soft_dependency: false,
        }
    }
}

impl ServiceSpec {
    pub fn new(id: impl Into<String>, driver_kind: impl Into<String>) -> Result<Self> {
        Ok(Self {
            id: ServiceId::new(id)?,
            driver_kind: driver_kind.into(),
            ..Default::default()
        })
    }

    pub fn validate(&self) -> Result<()> {
        validate_id_segment(self.id.as_str()).map_err(|e| anyhow!(e))?;
        if let Some(ref tid) = self.track_id {
            validate_id_segment(tid).map_err(|e| anyhow!(e))?;
        }
        if self.driver_kind.trim().is_empty() {
            return Err(anyhow!("service `{}` has empty driver_kind", self.id));
        }
        for dep in &self.depends_on {
            validate_id_segment(dep.as_str()).map_err(|e| anyhow!(e))?;
            if dep == &self.id {
                return Err(anyhow!("service `{}` cannot depend on itself", self.id));
            }
        }
        #[cfg(windows)]
        if let HandoverStrategy::BlueGreen(ref bg) = self.handover {
            if let BlueGreenMode::FdHandover {
                fallback_to_proxy: false,
            } = bg.mode
            {
                return Err(anyhow!(
                    "service `{}` requested FdHandover on Windows without fallback_to_proxy = true",
                    self.id
                ));
            }
        }
        Ok(())
    }
}

/// Top-level TOML container for `[services.<id>]` sections in main config or `services.d/*.toml`.
#[cfg(any(feature = "daemon", feature = "reload"))]
#[derive(Debug, Clone, Default, Deserialize)]
struct ServicesFileContainer {
    #[serde(default)]
    services: BTreeMap<String, ServiceSpecFileEntry>,
    /// Alternative single-service drop-in format (`id = "..."`, `driver_kind = "..."`, ...).
    #[serde(default)]
    service: Option<ServiceSpec>,
}

/// Entry inside `[services.<id>]` where `id` is inferred from the table key if omitted.
#[cfg(any(feature = "daemon", feature = "reload"))]
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
struct ServiceSpecFileEntry {
    id: Option<String>,
    enabled: bool,
    lifecycle: ServiceLifecycle,
    track_id: Option<String>,
    driver_kind: String,
    command: CommandSpec,
    depends_on: Vec<String>,
    handover: HandoverStrategy,
    reload: ReloadStrategy,
    update_policy: UpdatePolicy,
    health: HealthPolicy,
    state_dir: Option<PathBuf>,
    http: Option<HttpDriverConfig>,
    local_rpc: Option<LocalRpcDriverConfig>,
    allowed_ensure_callers: Vec<String>,
    soft_dependency: bool,
}

#[cfg(any(feature = "daemon", feature = "reload"))]
impl Default for ServiceSpecFileEntry {
    fn default() -> Self {
        let def = ServiceSpec::default();
        Self {
            id: None,
            enabled: def.enabled,
            lifecycle: def.lifecycle,
            track_id: def.track_id,
            driver_kind: def.driver_kind,
            command: def.command,
            depends_on: Vec::new(),
            handover: def.handover,
            reload: def.reload,
            update_policy: def.update_policy,
            health: def.health,
            state_dir: def.state_dir,
            http: def.http,
            local_rpc: def.local_rpc,
            allowed_ensure_callers: Vec::new(),
            soft_dependency: def.soft_dependency,
        }
    }
}

#[cfg(any(feature = "daemon", feature = "reload"))]
impl ServiceSpecFileEntry {
    fn into_spec(self, key: &str) -> Result<ServiceSpec> {
        let id_str = self.id.unwrap_or_else(|| key.to_string());
        if id_str != key {
            return Err(anyhow!(
                "service table key `[services.{key}]` mismatches explicit `id = \"{id_str}\"`"
            ));
        }
        let mut depends_on = Vec::with_capacity(self.depends_on.len());
        for d in self.depends_on {
            depends_on.push(ServiceId::new(d)?);
        }
        let mut allowed_ensure_callers = Vec::with_capacity(self.allowed_ensure_callers.len());
        for c in self.allowed_ensure_callers {
            allowed_ensure_callers.push(ServiceId::new(c)?);
        }
        let spec = ServiceSpec {
            id: ServiceId::new(id_str)?,
            enabled: self.enabled,
            lifecycle: self.lifecycle,
            track_id: self.track_id,
            driver_kind: self.driver_kind,
            command: self.command,
            depends_on,
            handover: self.handover,
            reload: self.reload,
            update_policy: self.update_policy,
            health: self.health,
            state_dir: self.state_dir,
            http: self.http,
            local_rpc: self.local_rpc,
            allowed_ensure_callers,
            soft_dependency: self.soft_dependency,
        };
        spec.validate()?;
        Ok(spec)
    }
}

/// Checks Unix ownership and permissions for `services.d` and its `.toml` files in `System` mode (ID-1).
#[cfg(any(feature = "daemon", feature = "reload"))]
pub fn verify_declarative_path_permissions(path: &Path, mode: InstallMode) -> Result<()> {
    if mode != InstallMode::System {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = fs::metadata(path)
            .with_context(|| format!("failed inspecting permissions of {}", path.display()))?;
        let file_mode = meta.mode();
        if (file_mode & 0o022) != 0 {
            return Err(anyhow!(
                "refusing group/world-writable service config path {} (mode {:o}) in system mode",
                path.display(),
                file_mode & 0o777
            ));
        }
        let owner = meta.uid();
        let euid = unsafe { nix::libc::geteuid() };
        if owner != 0 && owner != euid {
            return Err(anyhow!(
                "refusing service config path {} owned by uid {owner} (expected root or euid {euid}) in system mode",
                path.display()
            ));
        }
    }
    let _ = path;
    Ok(())
}

/// Loads declarative service definitions from:
/// 1. Programmatically registered base specs
/// 2. Main TOML config `[services.<id>]` (if present)
/// 3. `<services_d_dir>/*.toml` (sorted lexicographically)
///
/// Enforces ID-1 rules:
/// - System-mode strict permissions (`mode & 0o022 == 0`, root or service-account owner)
/// - Whole-batch rejection on ANY duplicate `service_id` across sources
/// - Strict DAG validation (no cycles, no dangling `depends_on` references)
#[cfg(any(feature = "daemon", feature = "reload"))]
pub fn load_and_merge_services(
    programmatic: &[ServiceSpec],
    main_config_toml: Option<&str>,
    services_d_dir: Option<&Path>,
    install_mode: InstallMode,
) -> Result<(BTreeMap<ServiceId, ServiceSpec>, Vec<ServiceId>)> {
    let mut merged: BTreeMap<ServiceId, ServiceSpec> = BTreeMap::new();
    let mut sources: BTreeMap<ServiceId, String> = BTreeMap::new();

    let mut insert_unique = |spec: ServiceSpec, source: String| -> Result<()> {
        spec.validate()?;
        if let Some(existing_src) = sources.get(&spec.id) {
            return Err(anyhow!(
                "duplicate service_id `{}` defined in both `{existing_src}` and `{source}`; rejecting entire batch",
                spec.id
            ));
        }
        sources.insert(spec.id.clone(), source);
        merged.insert(spec.id.clone(), spec);
        Ok(())
    };

    for spec in programmatic {
        insert_unique(spec.clone(), "programmatic".to_string())?;
    }

    if let Some(raw) = main_config_toml {
        let parsed: ServicesFileContainer =
            toml::from_str(raw).context("failed parsing [services.*] in main config")?;
        for (key, entry) in parsed.services {
            let spec = entry.into_spec(&key)?;
            insert_unique(spec, "main_config".to_string())?;
        }
        if let Some(single) = parsed.service {
            insert_unique(single, "main_config".to_string())?;
        }
    }

    if let Some(dir) = services_d_dir {
        if dir.exists() {
            verify_declarative_path_permissions(dir, install_mode)?;
            let mut files: Vec<PathBuf> = Vec::new();
            for entry in fs::read_dir(dir)
                .with_context(|| format!("failed reading services.d dir {}", dir.display()))?
            {
                let entry = entry?;
                let p = entry.path();
                if p.extension().and_then(|e| e.to_str()) == Some("toml") {
                    files.push(p);
                }
            }
            files.sort();

            for file in files {
                verify_declarative_path_permissions(&file, install_mode)?;
                let raw = fs::read_to_string(&file)
                    .with_context(|| format!("failed reading {}", file.display()))?;
                let parsed: ServicesFileContainer = toml::from_str(&raw)
                    .with_context(|| format!("failed parsing TOML in {}", file.display()))?;
                let src = file.display().to_string();
                for (key, entry) in parsed.services {
                    let spec = entry.into_spec(&key)?;
                    insert_unique(spec, src.clone())?;
                }
                if let Some(single) = parsed.service {
                    insert_unique(single, src)?;
                }
            }
        }
    }

    let topo_order = compute_dag_start_order(&merged)?;
    Ok((merged, topo_order))
}

/// Computes deterministic DAG startup order (dependencies first).
/// Rejects dangling `depends_on` references and dependency cycles (ID-1).
pub fn compute_dag_start_order(
    services: &BTreeMap<ServiceId, ServiceSpec>,
) -> Result<Vec<ServiceId>> {
    let mut in_degree: BTreeMap<ServiceId, usize> = BTreeMap::new();
    let mut dependents: BTreeMap<ServiceId, Vec<ServiceId>> = BTreeMap::new();

    for (id, spec) in services {
        in_degree.entry(id.clone()).or_insert(0);
        let mut seen = BTreeSet::new();
        for dep in &spec.depends_on {
            if !services.contains_key(dep) {
                return Err(anyhow!("service `{id}` depends on unknown service `{dep}`"));
            }
            if seen.insert(dep.clone()) {
                *in_degree.entry(id.clone()).or_insert(0) += 1;
                dependents.entry(dep.clone()).or_default().push(id.clone());
            }
        }
    }

    let mut ready: VecDeque<ServiceId> = in_degree
        .iter()
        .filter_map(|(id, &deg)| if deg == 0 { Some(id.clone()) } else { None })
        .collect();

    let mut order = Vec::with_capacity(services.len());
    while let Some(id) = ready.pop_front() {
        order.push(id.clone());
        if let Some(children) = dependents.get(&id) {
            let mut next_ready = Vec::new();
            for child in children {
                if let Some(deg) = in_degree.get_mut(child) {
                    *deg -= 1;
                    if *deg == 0 {
                        next_ready.push(child.clone());
                    }
                }
            }
            next_ready.sort();
            for c in next_ready {
                ready.push_back(c);
            }
        }
    }

    if order.len() != services.len() {
        let remaining: Vec<String> = in_degree
            .into_iter()
            .filter_map(|(id, deg)| if deg > 0 { Some(id.to_string()) } else { None })
            .collect();
        return Err(anyhow!(
            "dependency cycle detected among services: {}",
            remaining.join(", ")
        ));
    }

    Ok(order)
}

#[cfg(all(test, any(feature = "daemon", feature = "reload")))]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn dag_order_and_cycle_and_dangling_rejection() {
        let mut s_db = ServiceSpec::new("db", "process").unwrap();
        s_db.command.program = "/bin/true".into();

        let mut s_api = ServiceSpec::new("api", "http").unwrap();
        s_api.depends_on = vec![ServiceId::new("db").unwrap()];

        let mut s_web = ServiceSpec::new("web", "http").unwrap();
        s_web.depends_on = vec![ServiceId::new("api").unwrap()];

        let (_, order) =
            load_and_merge_services(&[s_web, s_db, s_api], None, None, InstallMode::User).unwrap();
        let names: Vec<&str> = order.iter().map(ServiceId::as_str).collect();
        assert_eq!(names, vec!["db", "api", "web"]);

        // Cycle A -> B -> A rejected
        let mut a = ServiceSpec::new("a", "process").unwrap();
        a.depends_on = vec![ServiceId::new("b").unwrap()];
        let mut b = ServiceSpec::new("b", "process").unwrap();
        b.depends_on = vec![ServiceId::new("a").unwrap()];
        assert!(load_and_merge_services(&[a, b], None, None, InstallMode::User).is_err());

        // Dangling dependency rejected
        let mut c = ServiceSpec::new("c", "process").unwrap();
        c.depends_on = vec![ServiceId::new("missing").unwrap()];
        assert!(load_and_merge_services(&[c], None, None, InstallMode::User).is_err());
    }

    #[test]
    fn services_d_rejects_duplicates_and_system_world_writable() {
        let dir = TempDir::new().unwrap();
        let sd = dir.path().join("services.d");
        fs::create_dir_all(&sd).unwrap();

        let main_toml = r#"
[services.web]
driver_kind = "http"
[services.web.command]
program = "/bin/echo"
"#;
        // Duplicate in services.d -> whole batch rejected
        fs::write(
            sd.join("dup.toml"),
            r#"
[services.web]
driver_kind = "process"
[services.web.command]
program = "/bin/true"
"#,
        )
        .unwrap();
        assert!(
            load_and_merge_services(&[], Some(main_toml), Some(&sd), InstallMode::User).is_err()
        );

        // Unique name succeeds in User mode
        fs::remove_file(sd.join("dup.toml")).unwrap();
        let api_file = sd.join("api.toml");
        fs::write(
            &api_file,
            r#"
[services.api]
driver_kind = "http"
depends_on = ["web"]
[services.api.command]
program = "/bin/true"
"#,
        )
        .unwrap();
        let (map, order) =
            load_and_merge_services(&[], Some(main_toml), Some(&sd), InstallMode::User).unwrap();
        assert_eq!(map.len(), 2);
        assert_eq!(order[0].as_str(), "web");
        assert_eq!(order[1].as_str(), "api");

        // System mode rejects group/world-writable file
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&sd, fs::Permissions::from_mode(0o755)).unwrap();
            fs::set_permissions(&api_file, fs::Permissions::from_mode(0o666)).unwrap();
            assert!(
                load_and_merge_services(&[], Some(main_toml), Some(&sd), InstallMode::System)
                    .is_err()
            );
        }
    }
}
