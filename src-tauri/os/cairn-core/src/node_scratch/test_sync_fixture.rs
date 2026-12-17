//! Two executor replicas syncing through the runner's real scratch HTTP router.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_common::executor_protocol::{
    NodeScratchGrant, ScratchSyncReport, ScratchWriteBackOutcome,
};
use cairn_exec::node_scratch::{self as replica, Replicas, ScratchTransport};

use cairn_core_base::{
    db::DbState,
    services::testing::TestServicesBuilder,
    storage::{LocalDb, SearchIndex},
};

use super::engine::{
    node_scratch::{
        owner::{self, NodeScratch, ScratchOwner},
        plane,
    },
    orchestrator::Orchestrator,
};

pub(super) struct Machine {
    pub(super) replicas: Replicas,
    pub(super) transport: ScratchTransport,
    pub(super) writer: &'static str,
}

pub(super) struct World {
    pub(super) _temp: tempfile::TempDir,
    pub(super) orch: Orchestrator,
    #[allow(dead_code)]
    pub(super) base_url: String,
    pub(super) scratch_id: String,
    pub(super) a: Machine,
    pub(super) b: Machine,
}

impl World {
    pub(super) async fn scratch(&self) -> NodeScratch {
        owner::load(&self.orch.db.local, &self.scratch_id)
            .await
            .unwrap()
            .unwrap()
    }

    /// A grant as the runner would issue it now.
    pub(super) async fn grant(&self) -> NodeScratchGrant {
        let scratch = self.scratch().await;
        let ceiling = owner::ceiling_bytes(&self.orch, &scratch.project_id).await;
        scratch.grant(ceiling)
    }
}

impl Machine {
    pub(super) async fn prepare(&self, grant: &NodeScratchGrant) -> replica::Prepared {
        replica::prepare(&self.replicas, Some(&self.transport), grant, self.writer)
            .await
            .expect("prepare the scratch")
    }

    pub(super) async fn finish(&self, prepared: replica::Prepared) -> ScratchSyncReport {
        replica::finish(&self.replicas, Some(&self.transport), prepared, self.writer).await
    }
}

/// A project whose repository carries `config` as its `.cairn/config.yaml`.
pub(super) async fn world(config: Option<&str>) -> World {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    if let Some(config) = config {
        std::fs::write(repo.join(".cairn/config.yaml"), config).unwrap();
    }
    let config_dir = temp.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let local = LocalDb::open_migrated_for_test(config_dir.join("sync.db"))
        .await
        .unwrap();
    local
        .execute(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'nsc', ?1, 1, 1)",
            (repo.display().to_string(),),
        )
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir,
        super::resource_port(),
    )
    .build();
    let scratch = owner::open_for_owner(
        &orch.db.local,
        &ScratchOwner {
            job_id: "job".into(),
            uri: "cairn://p/nsc/1/1/builder".into(),
            project_id: "p".into(),
            thread_id: None,
            issue_id: Some("issue".into()),
        },
    )
    .await
    .unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = axum::Router::new().nest_service("/scratch", plane::router(orch.clone()));
    cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let machine = |id: &'static str, writer: &'static str, root: PathBuf| {
        let (token, _) = orch
            .object_plane
            .issue_credential(
                id,
                &format!("{id}-device"),
                "runner",
                1,
                chrono::Utc::now().timestamp_millis() as u64,
            )
            .expect("a first generation is issued");
        orch.object_plane.scratch.authorize(id, 1, &scratch.id);
        Machine {
            replicas: Replicas::new(root),
            transport: ScratchTransport::new(format!("http://{address}"), token),
            writer,
        }
    };
    let a = machine("machine-a", "wa", temp.path().join("a/node-scratch"));
    let b = machine("machine-b", "wb", temp.path().join("b/node-scratch"));
    World {
        scratch_id: scratch.id,
        base_url: format!("http://{address}"),
        _temp: temp,
        orch,
        a,
        b,
    }
}

pub(super) fn applied(report: &ScratchSyncReport) -> &ScratchWriteBackOutcome {
    &report.write_back.as_ref().expect("a write-back").outcome
}

pub(super) fn read(tree: &Path, path: &str) -> Option<String> {
    std::fs::read_to_string(tree.join(path)).ok()
}
