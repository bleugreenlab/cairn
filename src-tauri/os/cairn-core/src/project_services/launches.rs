use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use cairn_common::executor_protocol::ProcessSandboxMode;
use cairn_db::turso::params;

use crate::config::mcp_servers::FleetLaunchMark;
use crate::orchestrator::Orchestrator;
use cairn_fleet::project_services::declaration::{LaunchSource, NativeLaunch};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchPath {
    Resident,
    FleetGateway,
}

impl LaunchPath {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Resident => "resident",
            Self::FleetGateway => "fleet_gateway",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MachineServiceLaunch {
    pub at_ms: u64,
    pub machine: String,
    pub service_key: String,
    pub path: LaunchPath,
    pub source: &'static str,
    pub program: String,
    pub set_by_json: Option<String>,
    pub confinement: &'static str,
    pub session_id: Option<String>,
}

impl MachineServiceLaunch {
    #[doc(hidden)]
    pub fn resident(service_key: &str, machine: &str, native: &NativeLaunch) -> Self {
        Self {
            at_ms: cairn_fleet::unix_time_ms(),
            machine: machine.to_string(),
            service_key: service_key.to_string(),
            path: LaunchPath::Resident,
            source: native.source.as_str(),
            program: native.program.clone(),
            set_by_json: native
                .set_by
                .as_ref()
                .and_then(|set_by| serde_json::to_string(set_by).ok()),
            confinement: confinement(native.sandbox_mode),
            session_id: None,
        }
    }

    pub fn gateway(mark: &FleetLaunchMark, program: &str, session: Option<&str>) -> Self {
        Self {
            at_ms: cairn_fleet::unix_time_ms(),
            machine: mark.machine.clone(),
            service_key: mark.service_key.clone(),
            path: LaunchPath::FleetGateway,
            source: if mark.overridden {
                LaunchSource::Override.as_str()
            } else {
                LaunchSource::Artifact.as_str()
            },
            program: program.to_string(),
            set_by_json: mark.set_by_json.clone(),
            confinement: if mark.credential_floor {
                "credential_floor"
            } else {
                "unconfined"
            },
            session_id: session.map(str::to_string),
        }
    }

    pub fn sentence(&self) -> String {
        let set_by = self
            .set_by_json
            .as_deref()
            .and_then(|json| serde_json::from_str::<cairn_config::fleet::SetBy>(json).ok());
        let at = chrono::DateTime::from_timestamp_millis(self.at_ms as i64)
            .map(|at| {
                at.with_timezone(&chrono::Local)
                    .format("%m-%d %H:%M")
                    .to_string()
            })
            .unwrap_or_default();
        let via = match self.path {
            LaunchPath::Resident => "as a resident".to_string(),
            LaunchPath::FleetGateway => match &self.session_id {
                Some(session) => format!("by the gateway for session {session}"),
                None => "by the gateway".to_string(),
            },
        };
        let chooser = match (self.source, set_by.as_ref()) {
            ("artifact", None) => "the pack's pinned artifact".to_string(),
            (_, set_by) => cairn_fleet::management::describe_setter(set_by),
        };
        format!(
            "{at}: {} {} {via}, {} ({chooser})",
            self.source,
            self.program,
            self.confinement.replace('_', " "),
        )
    }
}

fn confinement(mode: ProcessSandboxMode) -> &'static str {
    match mode {
        ProcessSandboxMode::CredentialFloor => "credential_floor",
        _ => "unconfined",
    }
}

type LatestKey = (String, String);

fn latest_launches() -> &'static Mutex<HashMap<LatestKey, MachineServiceLaunch>> {
    static LATEST: OnceLock<Mutex<HashMap<LatestKey, MachineServiceLaunch>>> = OnceLock::new();
    LATEST.get_or_init(Mutex::default)
}

pub(crate) async fn record(orch: &Orchestrator, launch: MachineServiceLaunch) {
    let written = orch
        .db
        .local
        .execute(
            "INSERT INTO machine_service_launches
               (at_ms, machine, service_key, path, source, program, set_by_json, confinement, session_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                launch.at_ms as i64,
                launch.machine.as_str(),
                launch.service_key.as_str(),
                launch.path.as_str(),
                launch.source,
                launch.program.as_str(),
                launch.set_by_json.clone(),
                launch.confinement,
                launch.session_id.clone()
            ],
        )
        .await;
    if let Err(error) = written {
        log::warn!(
            "could not record the launch of {} on {}: {error}",
            launch.service_key,
            launch.machine
        );
    }
    latest_launches()
        .lock()
        .unwrap()
        .insert((launch.service_key.clone(), launch.machine.clone()), launch);
}

pub async fn record_gateway_spawn(
    orch: &Orchestrator,
    mark: &FleetLaunchMark,
    program: &str,
    session: Option<&str>,
) {
    record(orch, MachineServiceLaunch::gateway(mark, program, session)).await;
}

pub fn latest_sentence(service_key: &str, machine: &str) -> Option<String> {
    latest_launches()
        .lock()
        .unwrap()
        .get(&(service_key.to_string(), machine.to_string()))
        .map(MachineServiceLaunch::sentence)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub async fn record(orch: &Orchestrator, launch: MachineServiceLaunch) {
        super::record(orch, launch).await;
    }
}
