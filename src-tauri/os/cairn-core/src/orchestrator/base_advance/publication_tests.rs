//! The managed publisher against a real store and a real origin: what it may
//! publish sideways, what it refuses, and what an accepted or unknown push
//! leaves behind.

use super::*;
use cairn_core_base::db::DbState;
use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;
use std::path::PathBuf;

const BRANCH: &str = "agent/proj-1-builder-1";

struct Fixture {
    db: Arc<LocalDb>,
    orch: Orchestrator,
    jj: cairn_core_base::jj::JjEnv,
    store: PathBuf,
    origin: PathBuf,
    workspace: PathBuf,
    _dirs: Vec<tempfile::TempDir>,
}

impl Fixture {
    /// A project whose job owns `BRANCH`, with an open pull request on it, a
    /// store, and an origin holding `main`.
    async fn new(db_name: &str) -> Option<Self> {
        let bin = jj_bin()?;
        let (home, project, origin, workspaces) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        git(origin.path(), &["init", "-q", "--bare", "-b", "main"]);
        init_project(project.path());
        git(
            project.path(),
            &["remote", "add", "origin", &origin.path().to_string_lossy()],
        );
        git(project.path(), &["push", "-q", "origin", "main"]);

        let db = Arc::new(cairn_core_base::storage::migrated_test_db(db_name).await);
        db.execute_script(format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('proj-1', 'default', 'Project', 'proj', '{repo}', 'main', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('issue-1', 'proj-1', 1, 'Issue', 'active', 1, 1);
             INSERT INTO jobs (id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
               VALUES ('job-1', 'issue-1', 'proj-1', 'running', '{BRANCH}', 'main', 1, 1);
             INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch,
                status, github_state, github_mergeable, github_fetched_at, opened_at, updated_at)
             VALUES ('mr-1', 'job-1', 'proj-1', 'issue-1', 'PR', '{BRANCH}', 'main',
                'open', 'OPEN', 'MERGEABLE', 100, 1, 1);",
            repo = project.path().to_string_lossy().replace('\'', "''"),
        ))
        .await
        .unwrap();

        let root = home.path().to_path_buf();
        let orch = Self::orchestrator(&db, &root, bin.clone(), "search");
        let jj = cairn_core_base::jj::environment(&bin, &root);
        let store = cairn_core_base::jj::project_store_dir(&root, project.path());
        cairn_core_base::jj::ensure_project_store(&jj, &store, project.path()).unwrap();
        let workspace = workspaces.path().join("builder");
        cairn_core_base::jj::add_workspace(&jj, &store, &workspace, BRANCH, "main", None).unwrap();
        Some(Self {
            db,
            orch,
            jj,
            store,
            origin: origin.path().to_path_buf(),
            workspace,
            _dirs: vec![home, project, origin, workspaces],
        })
    }

    fn orchestrator(db: &Arc<LocalDb>, root: &Path, bin: String, search: &str) -> Orchestrator {
        Orchestrator::builder(
            Arc::new(DbState::new(
                db.clone(),
                Arc::new(SearchIndex::open_or_create(root.join(search)).unwrap()),
            )),
            Arc::new(TestServicesBuilder::new().build()),
            root.to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(bin)
        .build()
    }

    async fn publish(&self) -> Result<(), String> {
        publish_managed_branch(
            &self.orch,
            &self.store,
            BRANCH,
            crate::orchestrator::BatchAdmission::None,
        )
        .await
    }

    fn tip(&self) -> String {
        cairn_core_base::jj::bookmark_commit(&self.jj, &self.store, BRANCH).unwrap()
    }

    fn export_tip(&self) -> String {
        let tip = self.tip();
        cairn_core_base::jj::export_git_verified(
            &self.jj,
            &self.store,
            true,
            "test commit",
            &[(BRANCH, &tip)],
        )
        .unwrap();
        tip
    }

    /// Seal a new file onto the branch, exported.
    fn commit(&self, file: &str) -> String {
        std::fs::write(self.workspace.join(file), format!("{file}\n")).unwrap();
        cairn_core_base::jj::seal(&self.jj, &self.workspace, &format!("edit {file}"), None)
            .unwrap();
        self.export_tip()
    }

    /// Origin's `BRANCH`, or empty when origin has none.
    fn origin_tip(&self) -> String {
        git_stdout(
            &self.origin,
            &[
                "for-each-ref",
                "--format=%(objectname)",
                &format!("refs/heads/{BRANCH}"),
            ],
        )
    }
}

macro_rules! fixture_or_skip {
    ($name:literal) => {
        match Fixture::new(concat!($name, ".db")).await {
            Some(fixture) => fixture,
            None => {
                eprintln!(concat!("skipping ", $name, ": jj not resolvable"));
                return;
            }
        }
    };
}

/// The publication is admitted against its project's journal: an install the
/// branch still owes refuses it before anything is sent.
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn an_owed_install_refuses_the_publication() {
    let f = fixture_or_skip!("publish-owed");
    let first = f.commit("first.rs");
    let original = cairn_core_base::jj::bookmark_commit(&f.jj, &f.store, "main").unwrap();
    // Reuse the publication fixture: a foreign default tip must not escape by
    // either demand preparation or an explicit replay before publication.
    let prepare = |explicit_replay| {
        let mut request = preparation::PreparationRequest::new(
            "proj-1",
            BRANCH,
            Some("job-1".to_string()),
            preparation::PreparationPurpose::OwnerCommit,
        );
        request.explicit_replay = explicit_replay;
        preparation::prepare_branch(&f.orch, request)
    };
    prepare(false).await.unwrap();
    f.jj.run(
        &f.store,
        &[
            "bookmark",
            "set",
            "main",
            "-r",
            &first,
            "--ignore-working-copy",
        ],
        "introduce unpublished default tip",
    )
    .unwrap();
    for explicit in [false, true] {
        let prepared = prepare(explicit).await.unwrap();
        assert!(
            !prepared.advanced,
            "an existing ancestor needs no base carry"
        );
        assert_eq!(f.tip(), first);
    }
    let foreign = f.commit("foreign.rs");
    f.jj.run(
        &f.store,
        &[
            "bookmark",
            "set",
            "main",
            "-r",
            &foreign,
            "--ignore-working-copy",
        ],
        "advance default beyond the branch without publication",
    )
    .unwrap();
    f.jj.run(
        &f.store,
        &[
            "bookmark",
            "set",
            BRANCH,
            "-r",
            &first,
            "--allow-backwards",
            "--ignore-working-copy",
        ],
        "leave foreign default work absent from the branch",
    )
    .unwrap();
    for explicit in [false, true] {
        let refusal = prepare(explicit).await.unwrap_err();
        assert!(matches!(
            refusal,
            preparation::PreparationRefusal::Repository(_)
        ));
        assert!(refusal.to_string().contains("base carry"));
        assert_eq!(f.tip(), first, "refusal must not move the branch");
        assert_eq!(git_stdout(&f.origin, &["rev-parse", "main"]), original);
    }
    f.jj.run(
        &f.store,
        &[
            "bookmark",
            "set",
            "main",
            "-r",
            &original,
            "--allow-backwards",
            "--ignore-working-copy",
        ],
        "restore published default tip",
    )
    .unwrap();
    prepare(false).await.unwrap();
    let store_key = preparation::journal_store_key(&f.store).unwrap();
    f.db.execute(
        "INSERT INTO branch_advance_acceptances
           (id, project_id, store_path, branch, head_before, head_after, base_branch,
            base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
            status, created_at)
         VALUES ('owed', 'proj-1', ?1, ?2, ?3, ?3, 'main', ?3, 'op', '[]', '[]', 'unknown', 1)",
        params![store_key.as_str(), BRANCH, first.as_str()],
    )
    .await
    .unwrap();

    f.publish().await.unwrap_err();
    assert_eq!(f.origin_tip(), "", "nothing was sent");
}
