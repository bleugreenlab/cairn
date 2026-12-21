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
    pub(crate) fn resident(service_key: &str, machine: &str, native: &NativeLaunch) -> Self {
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
            (_, set_by) => crate::fleet::management::describe_setter(set_by),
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

#[cfg(test)]
pub(crate) async fn recorded(
    orch: &Orchestrator,
    service_key: &str,
) -> Vec<(String, String, String, Option<String>)> {
    use cairn_core_base::storage::RowExt;
    orch.db
        .local
        .query_all(
            "SELECT path, source, confinement, session_id FROM machine_service_launches
              WHERE service_key = ?1 ORDER BY id DESC",
            params![service_key],
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?)),
        )
        .await
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_fleet::project_services::declaration::NativeLaunch;

    #[tokio::test]
    async fn each_launch_is_recorded_on_its_path() {
        let orch = crate::orchestrator::models::testing::seeded_orchestrator().await;
        let set_by = cairn_config::fleet::SetBy {
            kind: cairn_config::fleet::SetByKind::Agent,
            principal: "cairn://p/cairn/1/1/builder".to_string(),
            node_uri: Some("cairn://p/cairn/1/1/builder".to_string()),
            approval: Some("grant-1".to_string()),
            at_unix_ms: 0,
        };
        record(
            &orch,
            MachineServiceLaunch::resident(
                "kit/launched",
                "lab",
                &NativeLaunch::overriding("/opt/probe".to_string(), vec![], Some(set_by.clone())),
            ),
        )
        .await;
        let mark = FleetLaunchMark {
            service_key: "kit/launched".to_string(),
            machine: "local".to_string(),
            overridden: false,
            credential_floor: false,
            set_by_json: None,
        };
        record_gateway_spawn(
            &orch,
            &mark,
            "/home/u/.cairn/tools/probe",
            Some("session-1"),
        )
        .await;
        assert_eq!(
            recorded(&orch, "kit/launched").await,
            [
                (
                    "fleet_gateway".to_string(),
                    "artifact".to_string(),
                    "unconfined".to_string(),
                    Some("session-1".to_string())
                ),
                (
                    "resident".to_string(),
                    "override".to_string(),
                    "credential_floor".to_string(),
                    None
                ),
            ]
        );
    }
}
