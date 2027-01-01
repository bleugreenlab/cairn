pub mod authority;
pub mod boot;
pub mod calls;
pub mod declaration;
pub mod host;
pub mod log;
pub mod machine;
pub mod network;
pub mod pack_source;
pub mod protocol;
pub mod rows;
pub mod runs;
pub mod schedule;
pub mod sources;
pub mod state;

pub const SERVICE_AGENT_CONFIG: &str = "service";
pub const SERVICE_START_MODE: &str = "service";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceOwner {
    Project,
    Thread {
        id: String,
        home: cairn_uri::ThreadHome,
    },
    Pack {
        pack: String,
        machine: String,
        key: String,
    },
}

impl ServiceOwner {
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

    pub fn key(&self) -> &str {
        match self {
            ServiceOwner::Project => "",
            ServiceOwner::Thread { id, .. } => id,
            ServiceOwner::Pack { key, .. } => key,
        }
    }

    pub fn acting_home(&self, project_key: &str) -> String {
        match self {
            ServiceOwner::Project => cairn_uri::build_project_uri(project_key),
            ServiceOwner::Thread { home, .. } => cairn_uri::build_thread_uri(project_key, home),
            ServiceOwner::Pack { machine, .. } => executor_uri(machine),
        }
    }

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

fn executor_uri(machine: &str) -> String {
    format!("cairn://executors/{machine}")
}

pub const MACHINE_SERVICE_REFUSAL: &str =
    "machine services are reached over MCP, not called as a service";

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use cairn_core_base::storage::LocalDb;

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
