use super::*;
use crate::handle::*;
use cairn_uri::normalize_executor_name;

type Fleet = crate::Fleet<()>;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExecutorOccupancy {
    pub running: usize,
    pub queued: usize,
    pub resident_cells: usize,
    pub resident_processes: usize,
}

impl ExecutorOccupancy {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    pub fn summary(&self) -> String {
        let mut parts = Vec::new();
        if self.running > 0 {
            parts.push(format!("{} running", self.running));
        }
        if self.queued > 0 {
            parts.push(format!("{} queued", self.queued));
        }
        if self.resident_cells > 0 {
            parts.push(format!(
                "{} resident execution environment(s)",
                self.resident_cells
            ));
        }
        if self.resident_processes > 0 {
            parts.push(format!("{} resident process(es)", self.resident_processes));
        }
        if parts.is_empty() {
            "nothing".to_string()
        } else {
            parts.join(", ")
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OccupancyReading {
    pub occupancy: ExecutorOccupancy,
    pub silence_ms: Option<u64>,
}

impl OccupancyReading {
    pub fn is_empty(&self) -> bool {
        self.occupancy.is_empty()
    }

    pub fn is_current(&self) -> bool {
        self.silence_ms.is_none()
    }

    pub fn summary(&self) -> String {
        self.occupancy.summary()
    }
}

pub trait ManagementFleetInternal {
    fn management_occupancy(&self, executor_id: &str, now: u64) -> OccupancyReading;
    fn attached_executor_id(&self, reference: &str) -> Option<String>;
    fn attached_executor_names(&self) -> Vec<String>;
    fn has_attached_executor(&self, executor_id: &str) -> bool;
    fn attached_executor_device_id(&self, executor_id: &str) -> Option<String>;
    fn attached_executor_platform(&self, name: &str) -> Option<RemotePlatform>;
}

impl ManagementFleetInternal for Fleet {
    fn management_occupancy(&self, executor_id: &str, now: u64) -> OccupancyReading {
        let connections = self.lock_connections();
        let Some(entry) = connections.get(executor_id) else {
            return OccupancyReading::default();
        };
        let snapshot = entry.occupancy();
        OccupancyReading {
            occupancy: ExecutorOccupancy {
                running: snapshot.executing_requests.len(),
                queued: snapshot.queued_requests.len(),
                resident_cells: snapshot
                    .cells
                    .iter()
                    .filter(|cell| cell.residency.is_some())
                    .count(),
                resident_processes: snapshot
                    .cells
                    .iter()
                    .map(|cell| cell.occupancy.processes.len())
                    .sum(),
            },
            silence_ms: crate::connection::link_silence_ms(entry, now),
        }
    }

    fn attached_executor_id(&self, reference: &str) -> Option<String> {
        self.lock_connections()
            .values()
            .filter_map(|entry| {
                let name = crate::connection::executor_public_name(entry);
                (executor_names_match(&name, reference) || entry.identity.executor_id == reference)
                    .then_some((name, &entry.identity.executor_id))
            })
            .min_by(|(a, _), (b, _)| a.cmp(b))
            .map(|(_, id)| id.clone())
    }

    fn attached_executor_names(&self) -> Vec<String> {
        self.lock_connections()
            .values()
            .map(crate::connection::executor_public_name)
            .collect()
    }

    fn has_attached_executor(&self, executor_id: &str) -> bool {
        self.lock_connections().contains_key(executor_id)
    }

    fn attached_executor_device_id(&self, executor_id: &str) -> Option<String> {
        self.lock_connections()
            .get(executor_id)
            .map(|entry| entry.identity.device_id.clone())
    }

    fn attached_executor_platform(&self, name: &str) -> Option<RemotePlatform> {
        let connections = self.lock_connections();
        let entry = connections
            .values()
            .find(|entry| crate::connection::executor_public_name(entry) == name)?;
        let capabilities = &entry.advertisement.capabilities;
        RemotePlatform::from_os_arch(&capabilities.os, &capabilities.arch)
    }
}

pub fn occupancy(orch: &dyn ManagementHost, executor_id: &str) -> OccupancyReading {
    orch.fleet()
        .management_occupancy(executor_id, unix_time_ms())
}

pub fn refuse_removal_while_occupied(
    orch: &dyn ManagementHost,
    executor_id: &str,
    name: &str,
    acknowledged: bool,
) -> Result<(), String> {
    removal_refusal(occupancy(orch, executor_id), name, acknowledged)
}

pub fn removal_refusal(
    reading: OccupancyReading,
    name: &str,
    acknowledged: bool,
) -> Result<(), String> {
    if reading.is_empty() || acknowledged {
        return Ok(());
    }
    match reading.silence_ms {
        None => Err(format!(
            "{name} still has {}. Enable draining first so it stops accepting new work, wait for what is on it to finish, then remove it. Removing it now would strand that work; remove it with confirm to do that deliberately.",
            reading.summary()
        )),
        Some(silence_ms) => Err(format!(
            "{name} last reported {} ago and it counted {} at the time. Those counts are history, not occupancy: a machine that is not answering is not finishing anything, so draining cannot empty it. Remove it with confirm to strand what the counts describe — the lanes behind them re-arm on another machine.",
            silence_phrase(silence_ms),
            reading.summary()
        )),
    }
}

pub(super) fn silence_phrase(ms: u64) -> String {
    let seconds = ms / 1_000;
    if seconds < 60 {
        return format!("{seconds}s");
    }
    let minutes = seconds / 60;
    if minutes < 60 {
        format!("{minutes}m")
    } else {
        format!("{}h", minutes / 60)
    }
}

pub fn resolve_executor_reference(
    orch: &dyn ManagementHost,
    reference: &str,
) -> Result<String, String> {
    let configured = cairn_config::settings::load_fleet(orch.config_dir());
    if let Some(config) = configured.remote_executors.values().find(|config| {
        executor_names_match(&config.display_name, reference) || config.executor_id == reference
    }) {
        return Ok(config.executor_id.clone());
    }
    let by_host: Vec<_> = configured
        .remote_executors
        .values()
        .filter(|config| {
            config
                .host
                .as_deref()
                .is_some_and(|host| executor_names_match(host, reference))
        })
        .collect();
    match by_host.as_slice() {
        [] => {}
        [config] => return Ok(config.executor_id.clone()),
        several => {
            let names: Vec<_> = several
                .iter()
                .map(|config| config.display_name.as_str())
                .collect();
            return Err(format!(
                "{reference} is the host of {} enrolled executors ({}); name the one you mean",
                several.len(),
                names.join(", ")
            ));
        }
    }
    if let Some(executor_id) = orch.fleet().attached_executor_id(reference) {
        return Ok(executor_id);
    }
    let operations = orch.fleet().management().operations().all();
    if let Some(operation) = operations.iter().rev().find(|operation| {
        executor_names_match(&operation.name, reference) || operation.executor_id == reference
    }) {
        return Ok(operation.executor_id.clone());
    }
    let mut by_host: Vec<_> = operations
        .iter()
        .rev()
        .filter(|operation| executor_names_match(&operation.host, reference))
        .map(|operation| operation.executor_id.as_str())
        .collect();
    by_host.dedup();
    if let [executor_id] = by_host.as_slice() {
        return Ok(executor_id.to_string());
    }
    let mut known: Vec<_> = configured
        .remote_executors
        .values()
        .filter_map(|config| normalize_executor_name(&config.display_name))
        .chain(orch.fleet().attached_executor_names())
        .chain(operations.iter().map(|operation| operation.name.clone()))
        .collect();
    known.sort();
    known.dedup();
    let known = if known.is_empty() {
        "no executor is configured".to_string()
    } else {
        known.join(", ")
    };
    Err(format!(
        "no executor is named {reference}. Known executors: {known}. Read cairn://executors for live state."
    ))
}

pub fn refuse_removal_while_leased(
    orch: &dyn ManagementHost,
    executor_id: &str,
    name: &str,
) -> Result<(), String> {
    match orch.fleet().active_lease(executor_id) {
        None => Ok(()),
        Some(view) => Err(format!(
            "{name} is leased to {} (lease {}); end the lease before removing the machine (cairn://executors/{name}/lease)",
            view.lease.holder_node_uri, view.lease.id
        )),
    }
}

pub fn public_name(orch: &dyn ManagementHost, executor_id: &str) -> String {
    if let Some(live) = orch.fleet().executor_public_name(executor_id) {
        return live;
    }
    let configured = cairn_config::settings::load_fleet(orch.config_dir());
    configured
        .remote_executors
        .get(executor_id)
        .and_then(|config| normalize_executor_name(&config.display_name))
        .unwrap_or_else(|| executor_id.to_string())
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemoryDiagnosticSelection {
    pub run_id: String,
    pub duration_ms: u64,
}

pub fn resolve_memory_diagnostic(
    orch: &dyn ManagementHost,
    name: &str,
    expected_generation: u64,
    selection: Option<&MemoryDiagnosticSelection>,
) -> Result<Option<cairn_common::executor_protocol::MemoryDiagnosticAttach>, String> {
    if !cfg!(debug_assertions) {
        return Err("memory diagnostics are development-only".into());
    }
    let executor_id = resolve_executor_reference(orch, name)?;
    if executor_id != cairn_config::fleet::COLOCATED_EXECUTOR_ID {
        return Err("memory diagnostics are available only on cairn://executors/local".into());
    }
    ensure_current_generation(orch, &executor_id, expected_generation)?;
    selection.map(|selection| {
        let anchor = orch.process_anchor(&selection.run_id)
            .ok_or_else(|| "memory diagnostic runId is not a currently registered runner process with a captured leader".to_string())?;
        let attach = cairn_common::executor_protocol::MemoryDiagnosticAttach {
            run_id: selection.run_id.clone(), anchor, duration_ms: selection.duration_ms,
        };
        attach.validate()?;
        Ok(attach)
    }).transpose()
}

pub async fn set_memory_diagnostic(
    orch: &dyn ManagementHost,
    name: &str,
    expected_generation: u64,
    selection: Option<&MemoryDiagnosticSelection>,
) -> Result<(), String> {
    let attach = resolve_memory_diagnostic(orch, name, expected_generation, selection)?;
    orch.fleet()
        .set_memory_diagnostic(expected_generation, attach)
        .await
}

pub fn ensure_current_generation(
    orch: &dyn ManagementHost,
    executor_id: &str,
    expected_generation: u64,
) -> Result<(), String> {
    let current = orch
        .fleet()
        .executor_health(unix_time_ms())
        .into_iter()
        .find(|executor| executor.identity.executor_id == executor_id)
        .map(|executor| executor.connection_generation);
    if current != Some(expected_generation) {
        return Err("executor connection generation is stale".into());
    }
    Ok(())
}
