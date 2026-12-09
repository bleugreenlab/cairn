//! Services: long-running processes supervised by the runner and reachable
//! from pages only through the bridge's `service` verb. A project declares one
//! in its repository (`cairn://p/<project>/services/<id>`); a thread writes
//! one like a page (`cairn://p/<project>/<thread>/services/<name>`). The design
//! is in `docs/services.md`.
//!
//! Named `project_services` because `crate::services` is the dependency
//! injection module.

pub mod authority;
pub mod declaration;
pub(crate) mod host;
pub mod launches;
pub mod log;
pub mod pack_source;
pub mod protocol;
pub mod rows;
pub mod schedule;
pub mod supervisor;
pub mod thread_store;

use crate::orchestrator::Orchestrator;

/// `jobs.agent_config_id` of a service's job.
pub(crate) const SERVICE_AGENT_CONFIG: &str = "service";
/// `runs.start_mode` of every service run.
pub(crate) const SERVICE_START_MODE: &str = "service";

/// Who owns a service. The owner decides where its packages come from, what
/// its home is, and who may write it and call it; everything else about a
/// service (the supervisor, the protocol, the delegated authority of a call)
/// is the same for both.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceOwner {
    /// Declared in the project's selected config source: `.cairn/services/<id>/`
    /// at the InTree base tip, or `services/<id>/` at Workspace store HEAD.
    Project,
    /// Written by one thread at `cairn:~/services/<name>`. `id` keys every
    /// record the service has; `name` is the thread's address, for its home.
    Thread { id: String, name: String },
    /// Shipped by an installed pack and run on one machine the fleet row
    /// (`buildSlots.machineServices`) selects it on: one cell per machine.
    /// Belongs to no project. `key` is `pack:<pack>@<machine>`, held so
    /// [`Self::key`] can lend it; build one with [`Self::pack`].
    Pack {
        pack: String,
        machine: String,
        key: String,
    },
}

impl ServiceOwner {
    /// The pack `pack`'s services on the machine `machine`.
    pub(crate) fn pack(pack: &str, machine: &str) -> Self {
        ServiceOwner::Pack {
            pack: pack.to_string(),
            machine: machine.to_string(),
            key: format!("pack:{pack}@{machine}"),
        }
    }

    pub fn thread_id(&self) -> Option<&str> {
        match self {
            ServiceOwner::Project | ServiceOwner::Pack { .. } => None,
            ServiceOwner::Thread { id, .. } => Some(id),
        }
    }

    /// The owner as one stored value: the thread's id, empty for the project,
    /// or `pack:<pack>@<machine>` (`service_log.owner_thread`, and the
    /// supervisor's cell key).
    pub fn key(&self) -> &str {
        match self {
            ServiceOwner::Project => "",
            ServiceOwner::Thread { id, .. } => id,
            ServiceOwner::Pack { key, .. } => key,
        }
    }

    /// The home a call from the owner itself acts for: the project, or the
    /// owning thread. A scheduled call's `actingFor`.
    pub(crate) fn acting_home(&self, project_key: &str) -> String {
        match self {
            ServiceOwner::Project => cairn_uri::build_project_uri(project_key),
            ServiceOwner::Thread { name, .. } => {
                cairn_uri::build_thread_uri(project_key, &cairn_uri::ThreadHome::top(name))
            }
            ServiceOwner::Pack { machine, .. } => executor_uri(machine),
        }
    }

    /// The service's home, which is also its resource.
    pub fn home(&self, project_key: &str, service: &str) -> String {
        match self {
            ServiceOwner::Project => cairn_uri::build_project_service_uri(project_key, service),
            ServiceOwner::Thread { name, .. } => cairn_uri::build_thread_service_uri(
                project_key,
                &cairn_uri::ThreadHome::top(name),
                service,
            ),
            ServiceOwner::Pack { machine, .. } => executor_uri(machine),
        }
    }
}

/// A machine service's home: the machine it runs on.
fn executor_uri(machine: &str) -> String {
    format!("cairn://executors/{machine}")
}

/// The one refusal every project-only path gives a machine service.
pub(crate) const MACHINE_SERVICE_REFUSAL: &str =
    "machine services are reached over MCP, not called as a service";

/// Deliver a notice to a service's owning thread and wake it, once per
/// `dedupe_key`: the one way a service reaches its thread's attention. Two
/// things send one: the first failure of a schedule's streak, and a service
/// whose services-only machine was lost under it. A project's service has no
/// owning thread, so its notices are recorded in its log and status only.
pub(crate) async fn notify_owner(
    orch: &Orchestrator,
    db: &crate::storage::LocalDb,
    owner: &ServiceOwner,
    dedupe_key: &str,
    content: &str,
) -> Result<(), String> {
    use crate::storage::RowExt;
    let Some(thread_id) = owner.thread_id() else {
        return Ok(());
    };
    let (thread_id, dedupe_key, content) = (
        thread_id.to_string(),
        dedupe_key.to_string(),
        content.to_string(),
    );
    let nudge = db
        .write(move |conn| {
            let (thread_id, dedupe_key, content) =
                (thread_id.clone(), dedupe_key.clone(), content.clone());
            Box::pin(async move {
                let session_job =
                    crate::threads::ensure_thread_session_conn(conn, &thread_id, None).await?;
                let mut rows = conn
                    .query(
                        "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, id DESC LIMIT 1",
                        cairn_db::turso::params![session_job.as_str()],
                    )
                    .await?;
                let recipient_run = rows.next().await?.map(|row| row.text(0)).transpose()?;
                drop(rows);
                let Some(recipient_run) = recipient_run else {
                    return Ok(None);
                };
                crate::messages::delivery::insert_system_direct_push_with_key_conn(
                    conn,
                    &session_job,
                    &recipient_run,
                    &content,
                    crate::models::DeliveryUrgency::Steer,
                    Some(&dedupe_key),
                )
                .await?;
                Ok(Some(session_job))
            })
        })
        .await
        .map_err(|error| format!("Failed to record the notice: {error}"))?;
    // The notice is durable by now and the thread's next idle drain delivers
    // it; a wake that cannot be issued this instant is not a lost notice.
    if let Some(job_id) = nudge {
        if let Err(error) = crate::messages::delivery::nudge_job_for_urgency(
            orch,
            &job_id,
            crate::models::DeliveryUrgency::Steer,
        ) {
            tracing::warn!(%error, job_id, "recorded a service notice but could not wake its thread");
        }
    }
    Ok(())
}

/// The runner's project-services state, held on the orchestrator.
#[derive(Default)]
pub struct ProjectServices {
    pub runs: authority::ServiceRuns,
    pub supervisor: supervisor::ServiceSupervisor,
}

impl std::fmt::Debug for ProjectServices {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProjectServices")
            .field("runs", &self.runs)
            .finish_non_exhaustive()
    }
}

/// What confinement does and does not cover for a service process today.
/// Shown in `/status` and repeated in `docs/services.md`; a service is never
/// described as confined without it.
pub const CONFINEMENT_NOTE: &str = "Confinement: the process runs under the executor's \
     confined sandbox with a write fence, and its only channel to Cairn is its own stdio pipe \
     (no listening endpoint). Not covered today: on Linux, filesystem reads are not enforced \
     (cairn/5492) and pathname unix sockets are reachable below Landlock ABI 9 (cairn/5505); on \
     macOS, outbound unix sockets and XPC are not blocked (cairn/5493). The measured edges for \
     each machine are at cairn://executors.";

/// The project id for a project key.
pub async fn project_id_for_key(orch: &Orchestrator, key: &str) -> Result<String, String> {
    let key = cairn_uri::canonical_project(key);
    orch.db
        .local
        .query_text(
            "SELECT id FROM projects WHERE key = ?1 LIMIT 1",
            (key.clone(),),
        )
        .await
        .map_err(|error| format!("Failed to load project: {error}"))?
        .ok_or_else(|| format!("No project found with key '{key}'"))
}

/// Record a refused tool call in the service's log.
pub(crate) async fn note_refusal(
    orch: &Orchestrator,
    run: &authority::ServiceRun,
    tool: &str,
    refusal: &str,
) {
    let Ok(db) = crate::execution::routing::owning_db_for_project(&orch.db, &run.project_id).await
    else {
        return;
    };
    let policy = crate::security::redaction_policy(&orch.config_dir);
    let role = match &run.role {
        authority::ServiceRunRole::Standing => serde_json::json!({"role": "standing"}),
        authority::ServiceRunRole::Delegated {
            caller_kind,
            acting_for,
            scope,
        } => serde_json::json!({
            "role": "delegated",
            "callerKind": caller_kind.as_str(),
            "actingFor": acting_for,
            "scope": match scope {
                authority::DelegatedScope::ProjectAgent { .. } => "project_agent",
                authority::DelegatedScope::Owner { .. } => "owner",
                authority::DelegatedScope::PageCall { .. } => "page_call",
                authority::DelegatedScope::Empty { .. } => "empty",
            },
        }),
    };
    let entry = log::LogEntry {
        project_id: &run.project_id,
        owner_thread: run.owner.key(),
        service: &run.service,
        generation: run.generation,
        kind: log::LogKind::Lifecycle,
        text: &format!("refused `{tool}`: {refusal}"),
        detail: serde_json::json!({"event": "refused", "tool": tool, "run": role}),
    };
    if let Err(error) = log::record(&db, &policy, &entry).await {
        tracing::warn!(%error, service = %run.service, "could not log a refused service call");
    }
}

/// Record a tool target a call invoked (an MCP tool or a skill script) in the
/// service's log: every one the owner scope admits is a row naming it.
pub(crate) async fn note_target(orch: &Orchestrator, run: &authority::ServiceRun, target: &str) {
    let Ok(db) = crate::execution::routing::owning_db_for_project(&orch.db, &run.project_id).await
    else {
        return;
    };
    let policy = crate::security::redaction_policy(&orch.config_dir);
    let acting_for = match &run.role {
        authority::ServiceRunRole::Delegated { acting_for, .. } => acting_for.as_str(),
        authority::ServiceRunRole::Standing => "",
    };
    let entry = log::LogEntry {
        project_id: &run.project_id,
        owner_thread: run.owner.key(),
        service: &run.service,
        generation: run.generation,
        kind: log::LogKind::Call,
        text: &format!("target `{target}` for {acting_for}"),
        detail: serde_json::json!({"event": "target", "target": target, "actingFor": acting_for}),
    };
    if let Err(error) = log::record(&db, &policy, &entry).await {
        tracing::warn!(%error, service = %run.service, "could not log a service's tool target");
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use crate::storage::LocalDb;

    /// Project `p`, key `cairn`, in the migrated default workspace.
    pub async fn seed_project(db: &LocalDb) {
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('p', 'default', 'Cairn', 'cairn', '/tmp/cairn', 'main', 1, 1)",
            (),
        )
        .await
        .unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::Fence;

    /// The fence a service run gets is fixed, and a job with no execution
    /// snapshot must not fall through to "no fence configured".
    #[tokio::test]
    async fn a_service_run_is_always_fenced_deny() {
        let (orch, _config) = crate::fleet::service_placement::tests::attached_orchestrator().await;
        let db = orch.db.local.clone();
        testing::seed_project(&db).await;
        let job = rows::ensure_service_job(&db, "p", &ServiceOwner::Project, "echo")
            .await
            .unwrap();
        let run = rows::mint_run(&db, "p", &job).await.unwrap();
        assert_eq!(
            crate::mcp::handlers::permission::resolve_fence_policy(&orch, Some(&run)).await,
            Some(Fence::Deny)
        );

        // A service run the supervisor does not hold is refused at the gate,
        // never served as an ordinary agent run; an ordinary run passes.
        let request = |run_id: &str| crate::mcp::types::McpCallbackRequest {
            tool: "read_batch".into(),
            payload: serde_json::json!({"paths": ["cairn://help"]}),
            run_id: Some(run_id.to_string()),
            ..Default::default()
        };
        authority::refuse(&orch, &request(&run))
            .await
            .expect("an unheld service run is refused");
        db.execute(
            "INSERT INTO jobs (id, project_id, agent_config_id, status, created_at, updated_at)
             VALUES ('agent-job', 'p', 'build', 'running', 1, 1);
             ",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
             VALUES ('agent-run', 'p', 'agent-job', 'live', 1, 1)",
            (),
        )
        .await
        .unwrap();
        assert!(authority::refuse(&orch, &request("agent-run"))
            .await
            .is_none());

        // And the run authenticates as the service's own Agent principal.
        let agent = crate::mcp::handlers::run_context::authenticated_agent_for_run(&orch.db, &run)
            .await
            .unwrap();
        assert_eq!(agent.home, "cairn://p/cairn/services/echo");
    }
}
