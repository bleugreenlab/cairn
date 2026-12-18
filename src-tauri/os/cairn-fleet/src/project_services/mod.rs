pub mod authority;
pub mod boot;
pub mod calls;
pub mod declaration;
pub mod host;
pub mod log;
pub mod machine;
pub mod pack_source;
pub mod protocol;
pub mod rows;
pub mod runs;
pub mod schedule;
pub mod sources;
pub mod state;

/// `jobs.agent_config_id` of a service's job.
pub const SERVICE_AGENT_CONFIG: &str = "service";
/// `runs.start_mode` of every service run.
pub const SERVICE_START_MODE: &str = "service";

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
    /// record the service has; `home` is the thread's address, for its home.
    Thread {
        id: String,
        home: cairn_uri::ThreadHome,
    },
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
    pub fn pack(pack: &str, machine: &str) -> Self {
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
    pub fn acting_home(&self, project_key: &str) -> String {
        match self {
            ServiceOwner::Project => cairn_uri::build_project_uri(project_key),
            ServiceOwner::Thread { home, .. } => cairn_uri::build_thread_uri(project_key, home),
            ServiceOwner::Pack { machine, .. } => executor_uri(machine),
        }
    }

    /// The service's home, which is also its resource.
    pub fn home(&self, project_key: &str, service: &str) -> String {
        match self {
            ServiceOwner::Project => cairn_uri::build_project_service_uri(project_key, service),
            ServiceOwner::Thread { home, .. } => {
                cairn_uri::build_thread_service_uri(project_key, home, service)
            }
            ServiceOwner::Pack { machine, .. } => executor_uri(machine),
        }
    }
}

/// A machine service's home: the machine it runs on.
fn executor_uri(machine: &str) -> String {
    format!("cairn://executors/{machine}")
}

/// The one refusal every project-only path gives a machine service.
pub const MACHINE_SERVICE_REFUSAL: &str =
    "machine services are reached over MCP, not called as a service";

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use cairn_core_base::storage::LocalDb;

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

pub mod types;
