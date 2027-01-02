use cairn_core::execution::checks::handoff::{BATCH, CARRIED, HANDOFF};
use cairn_core::execution::checks::requests;
use cairn_core::execution::checks::requests::testing::commit;
use cairn_core::execution::checks::requests::{
    load_request, subscribe_settlements, CheckRequestAnswer, CheckRequestRow, FiledRequest,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use std::sync::Arc;

pub(crate) const AGENT_BRANCH: &str = "agent/proj-7-builder-0";
pub(crate) const HOME: &str = "cairn://p/proj/7/1/builder";

pub(crate) const CONTRACT: &str = "checks:
  a-lane:
    command: echo a
    executor: {requiredToolchains: [bun]}
    when: write
    impact: [a/**]
  b-lane:
    command: echo b
    executor: {requiredToolchains: [bun]}
    when: write
    impact: [b/**]
  heavy:
    command: echo heavy
    when: handoff
    impact: [a/**, b/**]
";

pub(crate) const BATCH_CONTRACT: &str = "checks:
  heavy:
    command: echo related {changedFiles}
    fullCommand: echo heavy
    when: batch
    impact: [a/**]
  light:
    command: echo light
    when: handoff
    impact: [a/**]
";

pub(crate) const BASE_RELATIVE_CONTRACT: &str = "checks:
  fmt:
    command: echo fmt
    executor: {requiredToolchains: [bun]}
    when: write
    baseRelative: true
    impact: [a/**]
  heavy:
    command: echo heavy
    executor: {requiredToolchains: [bun]}
    when: handoff
    baseRelative: true
    impact: [a/**]
";

fn recipe_snapshot() -> String {
    serde_json::json!({
        "recipe": {
            "id": "r", "name": "Recipe", "description": null, "trigger": "manual",
            "nodes": [
                {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}},
                {"id": "pr", "nodeType": "pr", "name": "PR", "position": {"x": 1.0, "y": 0.0}}
            ],
            "edges": [
                {"id": "edge-1", "edgeType": "context", "sourceNodeId": "builder", "sourceHandle": "context-out", "targetNodeId": "pr", "targetHandle": "context-in"}
            ]
        },
        "agents": {}, "skills": {},
        "triggerContext": {"issueId": "i", "projectId": "p", "triggerType": "manual"},
        "createdAt": 1
    })
    .to_string()
}

pub(crate) struct Fixture {
    _home: tempfile::TempDir,
    _project: tempfile::TempDir,
    pub(crate) orch: Orchestrator,
    pub(crate) local: Arc<LocalDb>,
    pub(crate) repo: std::path::PathBuf,
    pub(crate) main: String,
    pub(crate) agent: String,
}

impl Fixture {
    pub(crate) fn import(&self) {
        let jj = cairn_core_base::jj::environment(&self.orch.jj_binary_path, &self.orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&self.orch.config_dir, &self.repo);
        cairn_core_base::jj::ensure_project_store(&jj, &store, &self.repo).unwrap();
    }

    pub(crate) async fn rows_of(&self, job: &str) -> Vec<CheckRequestRow> {
        let mut rows = Vec::new();
        for cadence in [HANDOFF, BATCH, CARRIED] {
            rows.extend(
                requests::requests_of_cadence(&self.local, job, cadence, 50)
                    .await
                    .unwrap(),
            );
        }
        rows
    }
}

pub(crate) async fn fixture(bin: &str) -> Fixture {
    fixture_with(bin, CONTRACT).await
}

pub(crate) async fn fixture_with(bin: &str, contract: &str) -> Fixture {
    fixture_on(bin, contract, &[]).await
}

pub(crate) async fn fixture_on(bin: &str, contract: &str, tree: &[(&str, &str)]) -> Fixture {
    use cairn_core_base::jj::testing::{git, init_project};
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path().to_path_buf();
    init_project(&repo);
    let mut files = vec![(".cairn/config.yaml", contract), ("a/x", "1"), ("b/y", "1")];
    files.extend_from_slice(tree);
    let main = commit(&repo, &files, "contract");
    git(&repo, &["checkout", "-q", "-b", AGENT_BRANCH]);
    let agent = commit(&repo, &[("a/x", "2"), ("b/y", "2")], "agent work");
    git(&repo, &["checkout", "-q", "main"]);

    let config_dir = home.path().to_path_buf();
    let local = Arc::new(
        LocalDb::open_migrated_for_test(config_dir.join("checks.db"))
            .await
            .unwrap(),
    );
    local
        .execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('ws','w',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','ws','P','proj','{repo}','main',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',7,'I','active','active','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('x','p','i','running','helper','helper','{AGENT_BRANCH}','main',1,1);",
            repo = repo.to_string_lossy()
        ))
        .await
        .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&local, "p").await;
    local
        .execute(
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,snapshot,started_at,seq)
               VALUES('e','r','i','p','running',?1,1,1)",
            (recipe_snapshot(),),
        )
        .await
        .unwrap();
    local
        .execute(
            "INSERT INTO jobs(id,project_id,issue_id,execution_id,recipe_node_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('j','p','i','e','builder','running','builder','builder',?1,'main',1,1)",
            (AGENT_BRANCH,),
        )
        .await
        .unwrap();
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join("search")).unwrap(),
    );
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(local.clone(), search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.to_string())
    .build();
    orch.fleet.enter_test_admission();
    let fixture = Fixture {
        _home: home,
        _project: project,
        orch,
        local,
        repo,
        main,
        agent,
    };
    fixture.import();
    fixture
}

pub(crate) async fn settle_all(local: &LocalDb, ids: &[String]) {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        loop {
            let mut settled = subscribe_settlements();
            let mut open = false;
            for id in ids {
                open |= load_request(local, "p", id)
                    .await
                    .unwrap()
                    .unwrap()
                    .is_open();
            }
            if !open {
                return;
            }
            let _ = tokio::time::timeout(std::time::Duration::from_millis(500), settled.changed())
                .await;
        }
    })
    .await
    .expect("the lanes settle");
}

pub(crate) async fn disposition(local: &LocalDb, filed: &FiledRequest) -> String {
    let row = load_request(local, "p", &filed.id).await.unwrap().unwrap();
    match CheckRequestAnswer::of_settled(&row) {
        Some(CheckRequestAnswer::Complete { result }) => {
            assert!(result.passed && result.no_verdict.is_none(), "{row:?}");
            result.disposition.clone()
        }
        other => panic!("{} settled without a verdict: {other:?}", filed.suite),
    }
}
