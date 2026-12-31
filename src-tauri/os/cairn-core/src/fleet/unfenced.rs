use std::sync::OnceLock;

use cairn_common::executor_protocol::{ExecutorSelector, ResidencyHolder};
use cairn_config::fleet::{FleetConfig, MachineRole, COLOCATED_EXECUTOR_ID};
use cairn_config::settings::UnfencedExecutor;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use super::management;
use crate::internal::orchestrator::Orchestrator;
use crate::orchestrator::owned_workspace_settings::WorkspacePreview;
use crate::runs::batches::sandbox_policy::RunCheckout;

pub const SETTING: &str = "cairn://settings/unfencedExecutors";

const OWN_HOST: &str = "it is the computer Cairn itself runs on, where a command with no sandbox could read Cairn's own credentials and approve its own requests. A setup with one Linux machine and no Landlock can't use this setting";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnfencedMachine {
    pub executor_id: String,
    pub name: String,
    pub gap: String,
}

impl UnfencedMachine {
    pub fn note(&self) -> String {
        format!(
            "**No sandbox:** **{}** can't fence commands ({}), and the operator allows that there in {SETTING}.",
            self.name, self.gap
        )
    }
}

fn barred(fleet: &FleetConfig, executor_id: &str, this_host: Option<&str>) -> Option<String> {
    if executor_id == COLOCATED_EXECUTOR_ID {
        return Some(OWN_HOST.into());
    }
    if !fleet.remote_executors.contains_key(executor_id) {
        return Some("it is not an enrolled machine".into());
    }
    if fleet.machine_role(executor_id) == MachineRole::PublishOnly {
        return Some("it publishes releases, so its account holds release credentials".into());
    }
    let known = |host: &&str| !host.is_empty() && *host != "unknown";
    let host = fleet
        .remote_host_identities
        .get(executor_id)
        .map(|host| host.trim())
        .filter(known);
    match (host, this_host.map(str::trim).filter(known)) {
        (Some(host), Some(here)) if host.eq_ignore_ascii_case(here) => Some(OWN_HOST.into()),
        (Some(_), Some(_)) => None,
        _ => Some(
            "Cairn can't tell whether it is the computer Cairn itself runs on, because one of the two has no known machine ID".into(),
        ),
    }
}

async fn this_host() -> Option<String> {
    static HERE: OnceLock<String> = OnceLock::new();
    if let Some(here) = HERE.get() {
        return Some(here.clone());
    }
    let here = tokio::task::spawn_blocking(cairn_common::machine::machine_id)
        .await
        .ok()
        .flatten()?;
    Some(HERE.get_or_init(|| here).clone())
}

async fn live_entry(
    orch: &Orchestrator,
    executor_id: &str,
) -> Result<Option<UnfencedExecutor>, String> {
    let enrollment = cairn_core_base::account::device_enrollment::live_executor_enrollment(
        &orch.db.local,
        executor_id,
        &orch.anon_device_manager.device_id(),
    )
    .await?;
    Ok(enrollment.map(|live| UnfencedExecutor {
        executor_id: executor_id.to_string(),
        device_id: live.device_id,
        enrolled_at: live.enrolled_at,
    }))
}

pub async fn current(orch: &Orchestrator, executor_id: &str) -> Option<UnfencedMachine> {
    let gap = orch.fleet.fence_gap(executor_id)?;
    let entry = cairn_config::settings::load_unfenced_executors(&orch.config_dir)
        .inspect_err(|error| tracing::warn!(%error, "no machine runs unfenced"))
        .ok()?
        .into_iter()
        .find(|entry| entry.executor_id == executor_id)?;
    let name = management::public_name(orch, executor_id);
    let fleet = crate::config::settings::load_fleet(&orch.config_dir);
    if let Some(reason) = barred(&fleet, executor_id, this_host().await.as_deref()) {
        tracing::warn!(executor = %name, %reason, "ignoring this machine's unfencedExecutors entry");
        return None;
    }
    orch.fleet
        .managed_generation(executor_id, &entry.device_id)?;
    (live_entry(orch, executor_id).await.ok()? == Some(entry)).then(|| UnfencedMachine {
        executor_id: executor_id.to_string(),
        name,
        gap,
    })
}

// WHY: only work that names the machine, or whose environment is already there, may lose its
// fence. Anything else would let a busy or absent fencing machine push work out of its sandbox.
pub async fn for_placement(
    orch: &Orchestrator,
    selector: Option<&ExecutorSelector>,
    home: Option<&str>,
) -> Option<UnfencedMachine> {
    let selector = selector.filter(|selector| !selector.is_empty());
    let executor_id = match selector {
        Some(selector) => match selector.name.as_deref() {
            Some(name) => orch.fleet.executor_id_named(name)?,
            None => home
                .filter(|home| {
                    orch.fleet
                        .recorded_executor_satisfies_selector(home, selector)
                        == Some(true)
                })?
                .to_string(),
        },
        None => home?.to_string(),
    };
    current(orch, &executor_id).await
}

pub async fn for_resident(
    orch: &Orchestrator,
    fenced: bool,
    checkout: RunCheckout,
    holder: &ResidencyHolder,
    selector: Option<&ExecutorSelector>,
) -> Option<UnfencedMachine> {
    if !fenced || checkout.is_project_live() {
        return None;
    }
    let home = orch.fleet.residency_route_executor(holder);
    for_placement(orch, selector, home.as_deref()).await
}

// WHY: the environment may have moved between the placement decision and the start, so the start
// is judged by the machine that holds it now, which must be the one `for_resident` allowed.
pub async fn on_landing(
    orch: &Orchestrator,
    fenced: bool,
    allowed: Option<&UnfencedMachine>,
    holder: &ResidencyHolder,
    surface: &str,
) -> Result<Option<UnfencedMachine>, String> {
    if !fenced {
        return Ok(None);
    }
    let Some(executor_id) = orch.fleet.residency_route_executor(holder) else {
        return Ok(None);
    };
    let Some(gap) = orch.fleet.fence_gap(&executor_id) else {
        return Ok(None);
    };
    if allowed.is_some_and(|allowed| allowed.executor_id == executor_id) {
        if let Some(machine) = current(orch, &executor_id).await {
            tracing::warn!(
                executor = %machine.name,
                gap = %machine.gap,
                "{surface} runs without a sandbox: unfencedExecutors lists this machine"
            );
            return Ok(Some(machine));
        }
    }
    Err(format!(
        "{surface} was not started: it must run inside a fence, and **{}** can't fence it: {gap}. Nothing was started.",
        management::public_name(orch, &executor_id)
    ))
}

pub fn forget(orch: &Orchestrator, executor_id: &str) {
    let forgotten =
        cairn_config::settings::mutate_unfenced_executors(&orch.config_dir, |entries| {
            entries.retain(|entry| entry.executor_id != executor_id);
            Ok(())
        });
    if let Err(error) = forgotten {
        tracing::warn!(
            %error,
            executor_id,
            "could not drop the removed machine's unfencedExecutors entry; a new enrollment does not match it"
        );
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase", deny_unknown_fields)]
enum Intent {
    Allow {
        executor: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        enrollment: Option<UnfencedExecutor>,
    },
    Revoke {
        executor: String,
    },
}

pub struct Candidate {
    pub value: Value,
    pub preview: WorkspacePreview,
    pub summary: String,
    entries: Vec<UnfencedExecutor>,
}

fn digest(entries: &[UnfencedExecutor]) -> Result<String, String> {
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(entries).map_err(|error| error.to_string())?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn projection(orch: &Orchestrator, entries: &[UnfencedExecutor]) -> Value {
    Value::Object(
        entries
            .iter()
            .map(|entry| {
                (
                    management::public_name(orch, &entry.executor_id),
                    json!("No sandbox"),
                )
            })
            .collect::<Map<_, _>>(),
    )
}

pub fn snapshot(orch: &Orchestrator) -> Result<(Value, String), String> {
    let entries = cairn_config::settings::load_unfenced_executors(&orch.config_dir)?;
    let value = entries
        .iter()
        .map(|entry| {
            json!({
                "executor": management::public_name(orch, &entry.executor_id),
                "executorId": entry.executor_id,
                "enrolledAt": entry.enrolled_at,
            })
        })
        .collect();
    Ok((Value::Array(value), digest(&entries)?))
}

async fn projects_served(orch: &Orchestrator, project_ids: &[String]) -> Result<String, String> {
    if project_ids.is_empty() {
        return Ok("any project".into());
    }
    let mut keys = Vec::new();
    for id in project_ids {
        let key = orch
            .db
            .local
            .query_opt_text("SELECT key FROM projects WHERE id = ?1", (id.clone(),))
            .await
            .map_err(|error| error.to_string())?;
        keys.push(key.unwrap_or_else(|| id.clone()));
    }
    keys.sort();
    Ok(keys.join(", "))
}

pub async fn candidate(
    orch: &Orchestrator,
    value: &Value,
    expected: Option<&str>,
) -> Result<Candidate, String> {
    let intent: Intent = serde_json::from_value(value.clone())
        .map_err(|_| "Expected {op: \"allow\" | \"revoke\", executor: \"<machine name>\"}")?;
    let entries = cairn_config::settings::load_unfenced_executors(&orch.config_dir)?;
    let from_digest = digest(&entries)?;
    if expected.is_some_and(|expected| expected != from_digest) {
        return Err("Settings changed; read this section and propose again".into());
    }
    let before = projection(orch, &entries);
    let mut next = entries.clone();
    let mut consequences = Vec::new();
    let (intent, requires_luv, summary) = match intent {
        Intent::Allow {
            executor,
            enrollment,
        } => {
            let executor_id = management::resolve_executor_reference(orch, &executor)?;
            let name = management::public_name(orch, &executor_id);
            let refuse = |reason: &str| format!("{name} can't be listed: {reason}.");
            let fleet = crate::config::settings::load_fleet(&orch.config_dir);
            if let Some(reason) = barred(&fleet, &executor_id, this_host().await.as_deref()) {
                return Err(refuse(&reason));
            }
            let config = fleet
                .remote_executors
                .get(&executor_id)
                .ok_or_else(|| refuse("it is not an enrolled machine"))?;
            let entry = live_entry(orch, &executor_id)
                .await?
                .ok_or_else(|| refuse("it has no live enrollment"))?;
            // WHY: the approval covers the enrollment that was proposed, never one that replaced it.
            if enrollment.is_some_and(|proposed| proposed != entry) {
                return Err(refuse(
                    "it was enrolled again after this was proposed, so propose it again",
                ));
            }
            if orch
                .fleet
                .managed_generation(&executor_id, &entry.device_id)
                .is_none()
            {
                return Err(refuse(
                    "it is not connected, so Cairn can't tell whether it can fence commands",
                ));
            }
            let gap = orch.fleet.fence_gap(&executor_id).ok_or_else(|| {
                refuse("it can fence agents' commands, so they keep their fence there")
            })?;
            next.retain(|held| held.executor_id != executor_id);
            next.push(entry.clone());
            let account = &config.ssh_user;
            consequences.push(format!(
                "Agents' commands on this machine can read and change anything the {account} account can, including this machine's Cairn enrollment credential. Any agent in {} can choose this machine by name. This ends if the machine is removed or enrolled again.",
                projects_served(orch, &config.project_ids).await?
            ));
            consequences.push(format!("Why it has no sandbox: {gap}."));
            let summary = format!("Let agents run without a sandbox on {name} (account {account})");
            let intent = Intent::Allow {
                executor,
                enrollment: Some(entry),
            };
            (intent, true, summary)
        }
        Intent::Revoke { executor } => {
            let listed = entries.iter().find(|entry| {
                entry.executor_id == executor
                    || cairn_common::executor_protocol::executor_names_match(
                        &management::public_name(orch, &entry.executor_id),
                        &executor,
                    )
            });
            if let Some(listed) = listed {
                next.retain(|entry| entry != listed);
                consequences.push("Nothing new starts there without a sandbox. A command, terminal or REPL already running there continues until it ends or someone stops it.".into());
            }
            let summary = format!("Stop letting agents run without a sandbox on {executor}");
            (Intent::Revoke { executor }, false, summary)
        }
    };
    Ok(Candidate {
        value: serde_json::to_value(intent).map_err(|error| error.to_string())?,
        preview: WorkspacePreview {
            from_digest,
            before,
            after: projection(orch, &next),
            consequences,
            requires_luv,
        },
        summary,
        entries: next,
    })
}

pub async fn apply(orch: &Orchestrator, value: &Value, expected: &str) -> Result<(), String> {
    let next = candidate(orch, value, Some(expected)).await?.entries;
    cairn_config::settings::mutate_unfenced_executors(&orch.config_dir, |entries| {
        if digest(entries)? != expected {
            return Err("Settings changed; read this section and propose again".into());
        }
        *entries = next;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fleet(role: MachineRole, host: Option<&str>) -> FleetConfig {
        let mut fleet = FleetConfig::default();
        fleet.remote_executors.insert(
            "pi".into(),
            serde_json::from_value(json!({
                "host": "pi.local", "sshUser": "agent", "binaryPath": "/b", "cairnHome": "/h",
                "executorId": "pi", "deviceId": "d", "displayName": "pi", "projectIds": [],
            }))
            .unwrap(),
        );
        fleet.set_machine_role("pi", role);
        if let Some(host) = host {
            fleet
                .remote_host_identities
                .insert("pi".into(), host.into());
        }
        fleet
    }

    #[test]
    fn only_a_general_machine_known_to_be_another_computer_can_be_listed() {
        let general = |host| fleet(MachineRole::General, host);
        assert_eq!(barred(&general(Some("other")), "pi", Some("here")), None);
        for (case, config, executor, here, says) in [
            (
                "colocated",
                general(Some("other")),
                COLOCATED_EXECUTOR_ID,
                Some("here"),
                "one Linux machine",
            ),
            (
                "own host",
                general(Some("HERE")),
                "pi",
                Some("here"),
                "one Linux machine",
            ),
            (
                "publisher",
                fleet(MachineRole::PublishOnly, Some("other")),
                "pi",
                Some("here"),
                "release",
            ),
            (
                "unenrolled",
                general(Some("other")),
                "gone",
                Some("here"),
                "not an enrolled",
            ),
            (
                "no host ID",
                general(None),
                "pi",
                Some("here"),
                "machine ID",
            ),
            (
                "unknown host ID",
                general(Some("unknown")),
                "pi",
                Some("here"),
                "machine ID",
            ),
            (
                "no local ID",
                general(Some("other")),
                "pi",
                None,
                "machine ID",
            ),
        ] {
            let reason = barred(&config, executor, here).unwrap_or_else(|| panic!("{case}"));
            assert!(reason.contains(says), "{case}: {reason}");
        }
    }
}
