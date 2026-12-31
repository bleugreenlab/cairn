use super::*;
use crate::actions::github_fake as forge;
use crate::actions::merge::MergeAttemptJournal;
use crate::actions::test_support::migrated_db;
use cairn_core::internal::orchestrator::base_advance::preparation::PreparationPurpose;
use cairn_core::internal::orchestrator::base_advance::preparation::PreparedBranch;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::merge_requests::context::{LandingSubject, MergeMrContext, MrContext};
use cairn_core_base::services::testing::{MockGitClient, TestServicesBuilder};
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_db::turso::params;
use cairn_vcs::jj::testing::{VcsLayout, VcsTemplate};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

use cairn_core_base::jj::tests::jj_bin;

fn git(repo: &Path, args: &[&str]) {
    assert!(
        cairn_core::internal::env::git()
            .args(args)
            .current_dir(repo)
            .status()
            .unwrap()
            .success(),
        "git {args:?} failed"
    );
}

fn git_stdout(repo: &Path, args: &[&str]) -> String {
    let out = cairn_core::internal::env::git()
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?} failed");
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_git_project(repo: &Path, files: &[(&str, &str)]) {
    git(repo, &["init", "-q", "-b", "main"]);
    git(repo, &["config", "user.email", "p@e.com"]);
    git(repo, &["config", "user.name", "P"]);
    std::fs::write(repo.join("seed.rs"), "base\n").unwrap();
    for (name, content) in files {
        let path = repo.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", "base"]);
}

async fn seed_branch_jobs(
    db: &LocalDb,
    repo_path: &str,
    int_branch: &str,
    int_ws: &str,
    source_branch: &str,
    source_ws: &str,
) {
    let (repo_path, int_branch, source_branch) = (
        repo_path.to_string(),
        int_branch.to_string(),
        source_branch.to_string(),
    );
    let _ = (int_ws, source_ws);
    db.write(move |conn| {
            let (repo_path, int_branch, source_branch) = (
                repo_path.clone(),
                int_branch.clone(),
                source_branch.clone(),
            );
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-1', 'default', 'Project', 'proj', ?1, 'main', 1, 1)",
                    params![repo_path.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs (id, project_id, status, branch, base_branch, created_at, updated_at)
                     VALUES ('job-int', 'proj-1', 'running', ?1, 'main', 1, 1)",
                    params![int_branch.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs (id, project_id, status, branch, base_branch, created_at, updated_at)
                     VALUES ('job-src', 'proj-1', 'running', ?1, ?2, 1, 1)",
                    params![source_branch.as_str(), int_branch.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO merge_requests (id, job_id, project_id, title, source_branch,
                                                 target_branch, opened_at, updated_at)
                     VALUES ('mr', 'job-src', 'proj-1', 'PR', ?1, ?2, 1, 1)",
                    params![source_branch.as_str(), int_branch.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

struct MergeFixture {
    _home: TempDir,
    _proj: TempDir,
    _wts: TempDir,
    _origin: TempDir,
    orch: Orchestrator,
    jj: cairn_core_base::jj::JjEnv,
    store: PathBuf,
    origin_path: PathBuf,
    forge: forge::Forge,
    int: &'static str,
    ctx: MergeMrContext,
}

async fn setup_clean_merge(bin: &str) -> MergeFixture {
    setup_clean_merge_with_git(bin, MockGitClient::new()).await
}

async fn setup_clean_merge_with_git(
    bin: &str,
    git_client: impl cairn_core_base::services::GitClient + 'static,
) -> MergeFixture {
    setup_clean_merge_seeded(bin, git_client, &[]).await
}

fn clean_merge_template(bin: &str, files: &[(&str, &str)], int: &str, source: &str) -> VcsTemplate {
    VcsTemplate::get(
        bin,
        &format!("cairn_pr::store_merge::clean_merge {int} {source} {files:?}"),
        true,
        2,
        |jj, layout| {
            let origin = layout.origin.as_deref().unwrap();
            git(origin, &["init", "-q", "--bare", "-b", "main"]);
            init_git_project(&layout.repo, files);
            git(
                &layout.repo,
                &["remote", "add", "origin", &origin.to_string_lossy()],
            );
            git(&layout.repo, &["push", "-q", "origin", "main"]);

            let store = &layout.store;
            let (coord, child) = (&layout.workspaces[0], &layout.workspaces[1]);
            cairn_core_base::jj::ensure_project_store_with_default(
                jj,
                store,
                &layout.repo,
                Some("main"),
            )
            .unwrap();
            cairn_core_base::jj::add_workspace(jj, store, coord, int, "main", None).unwrap();
            cairn_core_base::jj::tests::push_bookmark_to_origin(jj, store, int);
            cairn_core_base::jj::add_workspace(jj, store, child, source, "main", None).unwrap();
            std::fs::write(child.join("shared.rs"), "child-edit\n").unwrap();
            cairn_core_base::jj::seal(jj, child, "child edits shared", None).unwrap();
        },
    )
}

async fn setup_clean_merge_seeded(
    bin: &str,
    git_client: impl cairn_core_base::services::GitClient + 'static,
    files: &[(&str, &str)],
) -> MergeFixture {
    let home_root = tempfile::tempdir().unwrap();
    let proj = tempfile::tempdir().unwrap();
    let wts = tempfile::tempdir().unwrap();
    let origin = tempfile::tempdir().unwrap();

    // WHY: a landing derives the store path from the orchestrator's config_dir.
    let config_dir = home_root.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let db = migrated_db().await;
    cairn_core::github::credentials::testing::connect(
        &db,
        123,
        crate::actions::seal_tests::TEST_KEY,
        999,
    )
    .await;
    db.execute("UPDATE github_app SET app_slug = 'cairn-test'", ())
        .await
        .unwrap();
    let forge = forge::Forge::new(origin.path(), i64::from(PR));
    let orch = {
        use cairn_core_base::db::DbState;
        let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search));
        let services = Arc::new(
            TestServicesBuilder::new()
                .with_git(git_client)
                .with_http(forge.clone())
                .build(),
        );
        Orchestrator::builder(
            db_state,
            services,
            config_dir.clone(),
            cairn_core::surface_testing::surface_ports(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(bin.to_string())
        .build()
    };
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let repo_path = proj.path().to_string_lossy().into_owned();
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
    let int = "agent/PROJ-1-coordinator-0";
    let source = "agent/PROJ-2-builder-0";
    let ws_coord = wts.path().join("coord");
    let ws_child = wts.path().join("child");
    clean_merge_template(bin, files, int, source).materialize(&VcsLayout {
        repo: proj.path().to_path_buf(),
        store: store.clone(),
        origin: Some(origin.path().to_path_buf()),
        workspaces: vec![ws_coord.clone(), ws_child.clone()],
    });

    seed_branch_jobs(
        &orch.db.local,
        &repo_path,
        int,
        &ws_coord.to_string_lossy(),
        source,
        &ws_child.to_string_lossy(),
    )
    .await;

    let ctx = MergeMrContext {
        mr: MrContext {
            mr_id: "mr".to_string(),
            pr_url: String::new(),
            github_pr_number: None,
            repo_path: repo_path.clone(),
            job_id: "job-src".to_string(),
            is_local: false,
            project_id: "proj-1".to_string(),
            issue_id: None,
        },
        issue_id: Some("issue".to_string()),
        default_branch: "main".to_string(),
        project_id: "proj-1".to_string(),
        target_branch: int.to_string(),
        source_branch: source.to_string(),
        title: "child PR".to_string(),
        is_workspace: false,
    };

    let origin_path = origin.path().to_path_buf();
    MergeFixture {
        _home: home_root,
        _proj: proj,
        _wts: wts,
        _origin: origin,
        orch,
        jj,
        store,
        origin_path,
        forge,
        int,
        ctx,
    }
}

async fn reserve_landing_shared(
    fx: &MergeFixture,
) -> std::sync::Arc<cairn_core::internal::orchestrator::BranchReservation> {
    std::sync::Arc::new(reserve_landing(fx).await)
}

async fn reserve_landing(
    fx: &MergeFixture,
) -> cairn_core::internal::orchestrator::BranchReservation {
    fx.orch
        .reserve_branches(
            &fx.store,
            &[&fx.ctx.source_branch, &fx.ctx.target_branch],
            "test landing",
            std::time::Duration::from_secs(5),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn a_landing_without_an_override_prepares_under_the_production_budget() {
    let home = tempfile::tempdir().unwrap();
    let config_dir = home.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let orch = {
        use cairn_core_base::db::DbState;
        let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(migrated_db().await), search));
        let services = Arc::new(TestServicesBuilder::new().build());
        Orchestrator::builder(
            db_state,
            services,
            config_dir,
            cairn_core::surface_testing::surface_ports(),
        )
        .build()
    };
    let ctx = MergeMrContext {
        mr: MrContext {
            mr_id: "mr".to_string(),
            pr_url: String::new(),
            github_pr_number: None,
            repo_path: String::new(),
            job_id: "job-src".to_string(),
            is_local: false,
            project_id: "proj-1".to_string(),
            issue_id: None,
        },
        issue_id: None,
        default_branch: "main".to_string(),
        project_id: "proj-1".to_string(),
        target_branch: "agent/PROJ-1-coordinator-0".to_string(),
        source_branch: "agent/PROJ-2-builder-0".to_string(),
        title: "child PR".to_string(),
        is_workspace: false,
    };

    let request = landing_preparation_request("job-src", &LandingSubject::from(&ctx));
    assert_eq!(request.compute_budget(), None);
    assert_eq!(
        orch.automatic_compute_budget(),
        cairn_core_base::jj::BACKGROUND_RECONCILE_BUDGET
    );
    assert_eq!(request.purpose(), PreparationPurpose::OwnerMerge);
    assert_eq!(request.target_override(), Some(ctx.target_branch.as_str()));
    assert_ne!(
        cairn_core::internal::orchestrator::FIXTURE_COMPUTE_BUDGET,
        cairn_core_base::jj::BACKGROUND_RECONCILE_BUDGET,
        "the fixture's budget is an override, not the production bound"
    );
}

fn seal_in(fx: &MergeFixture, name: &str, bookmark: &str, file: &str, content: &str) -> String {
    let workspace = fx._wts.path().join(name);
    let _ = cairn_core_base::jj::update_stale(&fx.jj, &workspace);
    std::fs::write(workspace.join(file), content).unwrap();
    cairn_core_base::jj::seal(&fx.jj, &workspace, &format!("edit {file}"), None).unwrap();
    cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, bookmark).unwrap()
}

fn advance_main(fx: &MergeFixture, file: &str, content: &str) -> String {
    let line = "agent/main-line";
    let workspace = fx._wts.path().join("main-line");
    if !workspace.exists() {
        cairn_core_base::jj::add_workspace(&fx.jj, &fx.store, &workspace, line, "main", None)
            .unwrap();
    }
    let tip = seal_in(fx, "main-line", line, file, content);
    fx.jj
        .run(
            &fx.store,
            &[
                "bookmark",
                "set",
                "main",
                "-r",
                &tip,
                "--allow-backwards",
                "--ignore-working-copy",
            ],
            "advance main",
        )
        .unwrap();
    tip
}

fn parents_of(fx: &MergeFixture, commit: &str) -> Vec<String> {
    fx.jj
        .run(
            &fx.store,
            &[
                "log",
                "-r",
                commit,
                "--no-graph",
                "-T",
                "parents.map(|c| c.commit_id()).join(\" \")",
                "--ignore-working-copy",
            ],
            "parents",
        )
        .unwrap()
        .split_whitespace()
        .map(str::to_string)
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_prepared_landing_stops_holding_when_its_source_or_target_moves() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let holds = |prepared: &PreparedBranch| {
        let (orch, ctx, store) = (&fx.orch, &fx.ctx, fx.store.clone());
        let prepared = prepared.clone();
        async move {
            let guard = orch
                .acquire_jj_store_lock(
                    &store,
                    cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                    "landing recheck test",
                )
                .await;
            prepared_landing_holds(orch, &LandingSubject::from(ctx), &prepared, &guard)
                .await
                .unwrap()
        }
    };

    let prepared = prepare_landing_source(
        &fx.orch,
        "job-src",
        &LandingSubject::from(&fx.ctx),
        &reserve_landing_shared(&fx).await,
    )
    .await
    .unwrap();
    assert!(holds(&prepared).await, "nothing moved");

    seal_in(&fx, "child", &fx.ctx.source_branch, "later.rs", "owner\n");
    assert!(
        !holds(&prepared).await,
        "an owner commit after preparation is a moved source"
    );

    let prepared = prepare_landing_source(
        &fx.orch,
        "job-src",
        &LandingSubject::from(&fx.ctx),
        &reserve_landing_shared(&fx).await,
    )
    .await
    .unwrap();
    assert!(holds(&prepared).await);
    seal_in(&fx, "coord", fx.int, "hub.rs", "hub\n");
    assert!(
        !holds(&prepared).await,
        "a target move after preparation is a moved target"
    );

    let again = prepare_landing_source(
        &fx.orch,
        "job-src",
        &LandingSubject::from(&fx.ctx),
        &reserve_landing_shared(&fx).await,
    )
    .await
    .unwrap();
    assert_eq!(
        again.base_commit,
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, fx.int).unwrap(),
        "preparing again takes the moved target"
    );
    assert!(holds(&again).await);
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_local_default_landing_lands_exactly_onto_the_prepared_target() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let origin_before = git_stdout(&fx.origin_path, &["rev-parse", "main"]);
    let original_head =
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &fx.ctx.source_branch).unwrap();
    cairn_core_base::jj::tests::push_bookmark_to_origin(&fx.jj, &fx.store, &fx.ctx.source_branch);
    fx.orch
        .db
        .local
        .execute(
            "UPDATE merge_requests SET head_sha = ?1 WHERE id = 'mr'",
            (original_head.clone(),),
        )
        .await
        .unwrap();
    git(fx._proj.path(), &["remote", "remove", "origin"]);
    let target = advance_main(&fx, "incoming.rs", "incoming\n");
    fx.orch
        .db
        .local
        .execute(
            "INSERT INTO merge_requests
               (id, job_id, project_id, title, source_branch, target_branch,
                status, merged_commit, opened_at, updated_at, is_local)
             VALUES ('prior-local', 'job-int', 'proj-1', 'Prior landing',
                     'agent/main-line', 'main', 'merged', ?1, 1, 1, 1)",
            (target.clone(),),
        )
        .await
        .unwrap();
    retarget(&fx, "main").await;
    let mut ctx = fx.ctx.clone();
    ctx.target_branch = "main".to_string();
    ctx.mr.is_local = true;
    let journal = MergeAttemptJournal {
        attempt_id: "attempt",
        project_id: "proj-1",
        merge_request_id: Some("mr"),
        job_id: "job-src",
        target_ref: "refs/heads/main",
        source_ref: "refs/heads/source",
        policy_json: "{}",
    };

    let landed = crate::actions::default_landing::land_on_default(
        &fx.orch,
        "job-src",
        &LandingSubject::from(&ctx),
        "squash",
        None,
        &journal,
    )
    .await
    .expect("a clean stale source lands");

    let try_source = || {
        let (orch, store, source) = (fx.orch.clone(), fx.store.clone(), ctx.source_branch.clone());
        async move {
            cairn_common::task::spawn(async move {
                orch.reserve_branches(
                    &store,
                    &[&source],
                    "child landing",
                    std::time::Duration::from_millis(300),
                )
                .await
                .map(|_| ())
            })
            .await
            .unwrap()
        }
    };
    let mut landed = landed;
    assert!(landed.reservation.is_some());
    assert!(
        try_source().await.is_err(),
        "the landed source is still reserved until the merge is recorded"
    );
    landed.reservation = None;
    assert!(
        try_source().await.is_ok(),
        "released once the caller lets go"
    );
    let commit = landed
        .landed_commit
        .clone()
        .expect("the fold names its commit");
    let intent = landed
        .published
        .as_ref()
        .expect("a local installation is journaled");
    assert_eq!(intent.publication.landing_commit, commit);
    assert_eq!(intent.publication.target_before, target);
    let replayed_head = &intent.publication.source_before;
    assert_ne!(
        replayed_head, &original_head,
        "the published source was replayed"
    );
    assert_eq!(
        fx.orch
            .db
            .local
            .query_opt_text("SELECT head_sha FROM merge_requests WHERE id = 'mr'", (),)
            .await
            .unwrap()
            .as_deref(),
        Some(replayed_head.as_str()),
        "the landing leaves its own pull request on the consumed head, not the squash"
    );
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &ctx.source_branch).as_deref(),
        Some(commit.as_str()),
        "the squash re-points the source bookmark onto the landing commit"
    );
    assert_eq!(
        landed.judged_source.as_deref(),
        Some(original_head.as_str()),
        "the landing names the head its merger decided on, before the carry"
    );
    crate::actions::resolve_pr_node_landed_judged(
        &fx.orch,
        "job-src",
        Some(crate::actions::PrResolutionAttribution::operator_ui()),
        crate::actions::merge::landing_resolution(&landed),
        landed.judged_source.clone(),
    )
    .await
    .unwrap();
    let attribution = crate::actions::latest_resolution_attribution(&fx.orch.db.local, "mr")
        .await
        .expect("resolution provenance");
    assert_eq!(
        attribution.lane_snapshot.head.as_deref(),
        Some(original_head.as_str()),
        "provenance judges the lanes on the head before the landing's carry"
    );
    assert_eq!(
        attribution.lane_snapshot.landed_head.as_deref(),
        Some(replayed_head.as_str()),
        "and names the replayed head the landing consumed"
    );
    let provenance = crate::actions::resolution::render_resolution_provenance(
        &attribution,
        &crate::actions::resolution::ProvenanceLinks::default(),
    );
    assert!(
        provenance.contains(&format!(
            "Landed commit: `{}` on `main`\nHead: `{}` (its branch was carried to `{}` for the landing)\n",
            &commit[..12],
            &original_head[..12],
            &replayed_head[..12]
        )),
        "{provenance}"
    );
    let recorded = |column: &'static str| {
        let db = fx.orch.db.local.clone();
        async move {
            db.query_opt_text(
                format!("SELECT {column} FROM merge_requests WHERE id = 'mr'"),
                (),
            )
            .await
            .unwrap()
        }
    };
    assert_eq!(
        recorded("head_sha").await.as_deref(),
        Some(replayed_head.as_str()),
        "the merged PR keeps the consumed head"
    );
    assert_eq!(
        recorded("merged_source_commit").await.as_deref(),
        Some(commit.as_str()),
        "branch cleanup expects the source to hold the landing commit"
    );
    assert_eq!(
        git_stdout(&fx.origin_path, &["rev-parse", "main"]),
        origin_before,
        "a local landing never publishes to origin"
    );
    assert_eq!(
        journal_events(&fx).await,
        "attempt-publication-1:1:executing"
    );
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(commit.as_str())
    );
    assert_eq!(
        parents_of(&fx, &commit),
        vec![target.clone()],
        "one commit whose parent is exactly the prepared target"
    );
    for (file, content) in [("incoming.rs", "incoming\n"), ("shared.rs", "child-edit\n")] {
        assert_eq!(
            cairn_core_base::jj::text_at_revision(&fx.jj, &fx.store, &commit, file)
                .unwrap()
                .as_deref(),
            Some(content),
            "{file} is the combined tree's"
        );
    }
}

use cairn_core::internal::orchestrator::landing::transaction::publication_barrier;

const PR: i32 = 43;

async fn remote_default_context(fx: &MergeFixture) -> MergeMrContext {
    retarget(fx, "main").await;
    let mut ctx = fx.ctx.clone();
    ctx.target_branch = "main".to_string();
    ctx.mr.is_local = false;
    open_pull_request(fx, &mut ctx);
    ctx
}

fn open_pull_request(fx: &MergeFixture, ctx: &mut MergeMrContext) {
    cairn_core_base::jj::tests::push_bookmark_to_origin(&fx.jj, &fx.store, &ctx.source_branch);
    ctx.mr.github_pr_number = Some(PR);
    ctx.mr.pr_url = format!("https://github.com/octo/widget/pull/{PR}");
    fx.forge.open(&ctx.source_branch);
    forge::protect_main(&fx.origin_path);
}

async fn retarget(fx: &MergeFixture, target: &str) {
    fx.orch
        .db
        .local
        .execute(
            "UPDATE merge_requests SET target_branch = ?1 WHERE id = 'mr'",
            (target.to_string(),),
        )
        .await
        .unwrap();
}

const JOURNAL: MergeAttemptJournal<'static> = MergeAttemptJournal {
    attempt_id: "attempt",
    project_id: "proj-1",
    merge_request_id: Some("mr"),
    job_id: "job-src",
    target_ref: "refs/heads/main",
    source_ref: "refs/heads/source",
    policy_json: "{}",
};

async fn journal_events(fx: &MergeFixture) -> String {
    fx.orch
        .db
        .local
        .query_opt_text(
            "SELECT group_concat(event, ',') FROM (
               SELECT attempt_id || ':' || sequence || ':' || state AS event
                 FROM merge_attempt_events ORDER BY attempt_id, sequence)",
            (),
        )
        .await
        .unwrap()
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_remote_landing_moves_the_store_only_after_origin_accepts_and_blocks_only_its_branches() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let ctx = remote_default_context(&fx).await;
    let target = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), target);

    let (reached_tx, reached_rx) = std::sync::mpsc::channel::<()>();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    publication_barrier::set(&fx.store, move || {
        let _ = reached_tx.send(());
        let _ = go_rx.recv();
    });
    let during = {
        let (orch, store, jj) = (fx.orch.clone(), fx.store.clone(), fx.jj.clone());
        let (source, target) = (ctx.source_branch.clone(), target.clone());
        cairn_common::task::spawn(async move {
            tokio::task::spawn_blocking(move || reached_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let main = cairn_core_base::jj::bookmark_commit(&jj, &store, "main");
            let lock_free = orch
                .acquire_jj_store_lock_with_timeout(
                    &store,
                    cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                    "another writer during the push",
                    Some(std::time::Duration::from_secs(5)),
                )
                .await
                .is_ok();
            let wait = std::time::Duration::from_millis(300);
            let source_refused = orch
                .reserve_branches(&store, &[&source], "owner write", wait)
                .await
                .err();
            let unrelated = orch
                .reserve_branches(&store, &["agent/unrelated"], "other write", wait)
                .await
                .is_ok();
            go_tx.send(()).unwrap();
            assert_eq!(
                main.as_deref(),
                Some(target.as_str()),
                "the store names the prepared target until origin accepts"
            );
            assert!(lock_free, "no network I/O runs under the store lock");
            assert!(
                source_refused.is_some_and(|error| error.contains("landing")),
                "the landing's source cannot move while its push is pending"
            );
            assert!(unrelated, "an unrelated branch is not held up");
        })
    };

    let landed = crate::actions::default_landing::land_on_default(
        &fx.orch,
        "job-src",
        &LandingSubject::from(&ctx),
        "squash",
        None,
        &JOURNAL,
    )
    .await;
    publication_barrier::clear(&fx.store);
    during.await.unwrap();
    let landed = landed.expect("a clean remote landing lands");

    let commit = landed.landed_commit.expect("the landing names its commit");
    let published = landed.published.expect("a remote landing is published");
    assert_eq!(
        published.publication.shape,
        PublicationShape::Squash,
        "a squash landing journals the one commit it minted"
    );
    assert_eq!(published.publication.expected_old, target);
    assert_eq!(published.publication.landing_commit, commit);
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), commit);
    assert_eq!(parents_of(&fx, &commit), vec![target.clone()]);
    assert_eq!(
        cairn_core_base::jj::default_base_commit(&fx.jj, &fx.store, "main")
            .unwrap()
            .as_deref(),
        Some(commit.as_str())
    );
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(target.as_str()),
        "a remote default landing leaves the project's local default bookmark untouched"
    );
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &ctx.source_branch).as_deref(),
        Some(commit.as_str()),
        "the source moves with the target, so the landing contains it"
    );
    assert_eq!(
        journal_events(&fx).await,
        "attempt-publication-1:1:executing,attempt-publication-1:2:executing",
        "the intent precedes the merge and GitHub's commit follows it"
    );
}

async fn measured_landing(
    fx: &MergeFixture,
    ctx: &MergeMrContext,
) -> (
    Arc<crate::actions::merge_metrics::MergeAttempt>,
    Result<crate::actions::default_landing::DefaultLanding, String>,
) {
    use crate::actions::merge_metrics::{self, MergeAttempt};
    let attempt = MergeAttempt::begin("job-src");
    let landed = merge_metrics::measured(Arc::clone(&attempt), async {
        merge_metrics::identify("mr", None, &ctx.source_branch, &ctx.target_branch);
        crate::actions::default_landing::land_on_default(
            &fx.orch,
            "job-src",
            &LandingSubject::from(ctx),
            "squash",
            None,
            &JOURNAL,
        )
        .await
        .map_err(String::from)
    })
    .await;
    (attempt, landed)
}

fn record_origin_main(fx: &MergeFixture) -> String {
    let main = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    cairn_vcs::record_origin_bookmarks(
        &fx.store,
        &[cairn_vcs::OriginRecord {
            branch: "main".to_string(),
            expected: Some(main.clone()),
            target: Some(main.clone()),
            advance_local_from: None,
        }],
        "test: record origin's main",
    )
    .unwrap();
    assert_eq!(
        cairn_vcs::recorded_origin_bookmark(&fx.store, "main").unwrap(),
        (Some(main.clone()), false)
    );
    main
}

fn push_main_outside_cairn(fx: &MergeFixture, file: &str) -> String {
    let clone = tempfile::tempdir().unwrap();
    let checkout = clone.path().join("outside");
    git(
        clone.path(),
        &["clone", "-q", &fx.origin_path.to_string_lossy(), "outside"],
    );
    git(&checkout, &["config", "user.email", "o@e.com"]);
    git(&checkout, &["config", "user.name", "O"]);
    std::fs::write(checkout.join(file), "pushed outside Cairn\n").unwrap();
    git(&checkout, &["add", "-A"]);
    git(&checkout, &["commit", "-q", "-m", "pushed outside Cairn"]);
    let protected = forge::unprotect_main(&fx.origin_path);
    git(&checkout, &["push", "-q", "origin", "main"]);
    if protected {
        forge::protect_main(&fx.origin_path);
    }
    git_stdout(&checkout, &["rev-parse", "HEAD"])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_publishing_landing_attributes_its_time_to_named_phases() {
    use crate::actions::merge_metrics::Phase;
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let ctx = remote_default_context(&fx).await;
    record_origin_main(&fx);
    let (attempt, landed) = measured_landing(&fx, &ctx).await;
    let landed = landed.expect("a clean remote landing lands");
    assert!(landed.published.is_some(), "the landing published");

    for phase in [Phase::Fetch, Phase::Take] {
        assert_eq!(
            attempt.phase_total(phase),
            None,
            "origin at the recorded copy is never fetched or taken to prepare ({phase:?})"
        );
    }
    let record = attempt.record(Ok(()));
    record["unattributed_ms"].as_u64().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_landing_whose_origin_target_moved_outside_cairn_fetches_once_and_lands_on_it() {
    use crate::actions::merge_metrics::Phase;
    use cairn_core::internal::orchestrator::base_branch_sync::Source;
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let ctx = remote_default_context(&fx).await;
    let recorded = record_origin_main(&fx);
    let moved = push_main_outside_cairn(&fx, "outside.rs");
    assert_ne!(moved, recorded);
    let fetches = fx._home.path().join("fetches");
    git(
        fx._proj.path(),
        &[
            "config",
            "remote.origin.uploadpack",
            &format!("echo fetch >> '{}'; git-upload-pack", fetches.display()),
        ],
    );

    let (attempt, landed) = measured_landing(&fx, &ctx).await;
    let landed = landed.expect("the second attempt lands on origin's copy");

    let commit = landed.landed_commit.expect("the landing names its commit");
    assert_eq!(
        parents_of(&fx, &commit),
        vec![moved.clone()],
        "the landing was prepared again onto origin's moved copy"
    );
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), commit);
    let published = landed.published.expect("a remote landing is published");
    assert_eq!(published.publication.expected_old, moved);
    let record = attempt.record(Ok(()));
    assert_eq!(record["landing_attempts"], 2, "exactly one retry: {record}");
    assert!(
        attempt.phase_total(Phase::Fetch).is_some(),
        "the retry fetched origin"
    );
    assert_eq!(
        std::fs::read_to_string(&fetches).unwrap(),
        "fetch\nfetch\n",
        "origin was read once to prepare the retry and once for the commit GitHub wrote"
    );
    let events = journal_events(&fx).await;
    assert!(
        events.starts_with("attempt-publication-2:1:executing"),
        "the moved target was seen before any merge was sent, then the retry merged: {events}"
    );
    let sync = fx
        .orch
        .base_branch_sync()
        .snapshot("proj-1", "main")
        .expect("the fetch is recorded");
    assert_eq!(sync.remote_tip.as_deref(), Some(commit.as_str()));
    assert_eq!(fx.forge.merges().len(), 1);
    assert_eq!(sync.remote_tip_source, Some(Source::Fetch));
    assert!(sync.checked_at.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_landing_without_a_recorded_origin_target_fetches_first() {
    use crate::actions::default_landing::{recorded_origin_target, store_of};
    use crate::actions::merge_metrics::Phase;
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let ctx = remote_default_context(&fx).await;
    let main = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    assert_eq!(
        cairn_vcs::recorded_origin_bookmark(&fx.store, "main").unwrap(),
        (Some(main), false),
        "a fresh store's copy of origin's main is an untracked import"
    );
    let store = store_of(&fx.orch, &LandingSubject::from(&ctx));
    assert_eq!(
        recorded_origin_target(&store, "main").await,
        None,
        "an untracked copy is no record to lease on"
    );

    let (attempt, landed) = measured_landing(&fx, &ctx).await;
    let landed = landed.expect("the landing lands after its fetch");

    let commit = landed.landed_commit.expect("the landing names its commit");
    assert!(landed.published.is_some());
    assert!(
        attempt.phase_total(Phase::Fetch).is_some(),
        "the first attempt fetched origin"
    );
    assert_eq!(attempt.record(Ok(()))["landing_attempts"], 1);
    assert_eq!(
        recorded_origin_target(&store, "main").await,
        Some(commit),
        "the publication's record is what the next landing leases on"
    );
    assert!(fx
        .orch
        .base_branch_sync()
        .snapshot("proj-1", "main")
        .is_some());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_landing_refused_for_any_other_reason_retries_nothing() {
    use crate::actions::merge_metrics::Phase;
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let ctx = remote_default_context(&fx).await;
    let target = record_origin_main(&fx);
    fx.forge.answer(forge::Answer::Refuse(
        405,
        "Required status check \"ci\" is expected.",
    ));

    let (attempt, landed) = measured_landing(&fx, &ctx).await;
    let Err(refused) = landed else {
        panic!("a refused merge refuses the landing");
    };
    assert!(refused.contains("Required status check"), "{refused}");
    assert_eq!(fx.forge.merges().len(), 1);

    assert_eq!(attempt.record(Err(&refused))["landing_attempts"], 1);
    assert_eq!(
        attempt.phase_total(Phase::Fetch),
        None,
        "a refusal other than a moved target never fetches"
    );
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), target);
    let events = journal_events(&fx).await;
    assert!(
        !events.contains("attempt-publication-2"),
        "one publication was attempted: {events}"
    );
}

use crate::actions::landing_record::PublicationShape;

async fn owe(
    fx: &MergeFixture,
    branch: &str,
    status: &str,
    head_before: &str,
    head_after: &str,
) -> String {
    let id = format!("acceptance-{}", uuid::Uuid::new_v4());
    let key =
        cairn_core::internal::orchestrator::base_advance::preparation::journal_store_key(&fx.store)
            .unwrap();
    fx.orch
        .db
        .local
        .execute(
            "INSERT INTO branch_advance_acceptances
               (id, project_id, store_path, branch, head_before, head_after, base_branch,
                base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
                status, created_at)
             VALUES (?1, 'proj-1', ?2, ?3, ?4, ?5, 'main', ?4, 'op', '[]', '[]', ?6, 1)",
            params![
                id.as_str(),
                key.as_str(),
                branch,
                head_before,
                head_after,
                status
            ],
        )
        .await
        .unwrap();
    id
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_landing_onto_a_target_owing_an_unknown_acceptance_is_refused_before_anything_moves() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let ctx = remote_default_context(&fx).await;
    let target = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let source =
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &ctx.source_branch).unwrap();
    let owed = owe(&fx, "main", "unknown", &"1".repeat(40), &"2".repeat(40)).await;

    let refused = crate::actions::default_landing::land_on_default(
        &fx.orch,
        "job-src",
        &LandingSubject::from(&ctx),
        "squash",
        None,
        &JOURNAL,
    )
    .await
    .map_err(String::from)
    .expect_err("a target owing an unsettled acceptance takes no landing");

    assert!(
        refused.contains(&owed),
        "the refusal names the debt {owed}: {refused}"
    );
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(target.as_str()),
        "the store's target did not move"
    );
    assert_eq!(
        git_stdout(&fx.origin_path, &["rev-parse", "main"]),
        target,
        "nothing was pushed"
    );
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &ctx.source_branch).as_deref(),
        Some(source.as_str()),
        "the source was not prepared or folded either"
    );
    assert_eq!(
        journal_events(&fx).await,
        "",
        "no publication was attempted"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn detached_landing_keeps_live_coordinates_until_journaled_install() {
    use crate::actions::default_landing::{advance_landing_bookmarks, store_of};
    use crate::actions::landing_record::{
        begin_landing_publication, Publication, PublicationShape,
    };
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let reservation = reserve_landing_shared(&fx).await;
    let prepared = prepare_landing_source(
        &fx.orch,
        "job-src",
        &LandingSubject::from(&fx.ctx),
        &reservation,
    )
    .await
    .unwrap();
    let guard = fx
        .orch
        .acquire_jj_store_lock(
            &fx.store,
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "detached landing test",
        )
        .await;
    let store = store_of(&fx.orch, &LandingSubject::from(&fx.ctx));
    let before = cairn_vcs::read_local_bookmark_view(&fx.store).unwrap();
    let git_dir = cairn_core_base::jj::store_git_dir(&fx.store).unwrap();
    let live_refs = || {
        git_stdout(&git_dir, &["show-ref"])
            .lines()
            .filter(|line| {
                !line
                    .split_whitespace()
                    .nth(1)
                    .is_some_and(|name| name.starts_with("refs/jj/keep/"))
            })
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    let refs_before = live_refs();
    for method in ["merge", "squash"] {
        let edits = [
            cairn_core_base::jj::LandingTreeEdit::Rename {
                from: "shared.rs".into(),
                to: "bound.rs".into(),
            },
            cairn_core_base::jj::LandingTreeEdit::Rewrite {
                path: "bound.rs".into(),
                content: "fn bound() {}\n".into(),
            },
        ];
        let prospect = prospective_default_landing(
            &fx.orch,
            &LandingSubject::from(&fx.ctx),
            method,
            &prepared.base_commit,
            &prepared.head_after,
            &guard,
            &reservation,
            &edits,
            "bound landing",
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            cairn_vcs::read_local_bookmark_view(&fx.store)
                .unwrap()
                .state(&fx.ctx.source_branch),
            before.state(&fx.ctx.source_branch),
        );
        assert_eq!(
            cairn_vcs::read_local_bookmark_view(&fx.store)
                .unwrap()
                .state(&fx.ctx.target_branch),
            before.state(&fx.ctx.target_branch),
        );
        assert_eq!(live_refs(), refs_before);
        assert_eq!(
            cairn_vcs::read_local_bookmark_view(&fx.store).unwrap(),
            before
        );
        let read = fx.jj.at_operation(&prospect.operation);
        assert_eq!(
            cairn_core_base::jj::text_at_revision(
                &read,
                &fx.store,
                &prospect.commit_id,
                "bound.rs"
            )
            .unwrap(),
            Some("fn bound() {}\n".into()),
        );
        assert!(cairn_core_base::jj::text_at_revision(
            &read,
            &fx.store,
            &prospect.commit_id,
            "shared.rs",
        )
        .unwrap()
        .is_none());
        if method == "squash" {
            let publication = Publication {
                target_branch: fx.ctx.target_branch.clone(),
                expected_old: prepared.base_commit.clone(),
                target_before: prepared.base_commit.clone(),
                landing_commit: prospect.commit_id.clone(),
                landing_tree: prospect.tree_hash.clone(),
                source_branch: fx.ctx.source_branch.clone(),
                source_before: prepared.head_after.clone(),
                source_after: prospect.commit_id.clone(),
                shape: PublicationShape::Squash,
                merge_parent: None,
            };
            let published =
                begin_landing_publication(&fx.orch.db.local, &JOURNAL, publication, true, None)
                    .await
                    .unwrap();
            assert!(journal_events(&fx).await.contains(":executing"));
            assert_eq!(
                cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &fx.ctx.target_branch),
                Some(prepared.base_commit.clone()),
            );
            advance_landing_bookmarks(
                &store,
                &[
                    (
                        &fx.ctx.target_branch,
                        &prepared.base_commit,
                        &prospect.commit_id,
                    ),
                    (
                        &fx.ctx.source_branch,
                        &prepared.head_after,
                        &prospect.commit_id,
                    ),
                ],
            )
            .unwrap();
            assert_eq!(
                cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &fx.ctx.target_branch),
                Some(prospect.commit_id.clone()),
            );
            assert_eq!(
                cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &fx.ctx.source_branch),
                Some(prospect.commit_id),
            );
            drop(published);
            break;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_flagged_history_lands_only_as_a_squash() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let ctx = remote_default_context(&fx).await;
    let source_branch = &ctx.source_branch;
    let target = advance_main(&fx, "shared.rs", "main-edit\n");
    cairn_core_base::jj::testing::rebase_recording_conflict(
        &fx.jj,
        &fx.store,
        source_branch,
        "main",
    );
    let source = seal_in(&fx, "child", source_branch, "shared.rs", "resolved\n");
    assert!(
        !cairn_core_base::jj::branch_has_conflict(&fx.jj, &fx.store, source_branch).unwrap(),
        "only the history under the tip is conflicted"
    );

    let subject = LandingSubject::from(&ctx);
    let reservation = fx
        .orch
        .reserve_branches(
            &fx.store,
            &[source_branch, "main"],
            "test landing",
            std::time::Duration::from_secs(5),
        )
        .await
        .unwrap();
    let guard = fx
        .orch
        .acquire_jj_store_lock(
            &fx.store,
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "conflicted history test",
        )
        .await;
    let before = cairn_vcs::read_local_bookmark_view(&fx.store).unwrap();
    let land = |method: &'static str| {
        prospective_default_landing(
            &fx.orch,
            &subject,
            method,
            &target,
            &source,
            &guard,
            &reservation,
            &[],
            "landing",
            None,
        )
    };

    let refused = land("merge")
        .await
        .expect_err("a merge would keep the conflicted commit");
    assert!(
        refused.contains("Refusing to preserve conflict-flagged history on `main`"),
        "{refused}"
    );
    land("squash")
        .await
        .expect("a squash keeps only the resolved tree");
    assert_eq!(
        cairn_vcs::read_local_bookmark_view(&fx.store).unwrap(),
        before,
        "neither moved a branch"
    );
}

#[derive(Debug, Clone, Copy)]
enum PreviewState {
    Absent,
    Stale,
}

const PREVIEW_STATES: [PreviewState; 2] = [PreviewState::Absent, PreviewState::Stale];

async fn ui_change_with_preview(bin: &str, state: PreviewState) -> MergeFixture {
    use cairn_core::previews::screenshots;
    let fx = setup_clean_merge_seeded(
        bin,
        MockGitClient::new(),
        &[
            (".cairn/config.yaml", "previews: {}\n"),
            ("src/App.tsx", "export default 0;\n"),
        ],
    )
    .await;
    seal_in(
        &fx,
        "child",
        &fx.ctx.source_branch,
        "src/App.tsx",
        "export default 1;\n",
    );
    let db = &fx.orch.db.local;
    match state {
        PreviewState::Absent => {}
        PreviewState::Stale => {
            screenshots::publish(
                db,
                &screenshots::Gallery {
                    project_id: "proj-1".into(),
                    branch: fx.ctx.source_branch.clone(),
                    issue_id: None,
                },
                screenshots::PublishMode::Replace,
                vec![screenshots::NewScreenshot {
                    label: "issue".into(),
                    scene: None,
                    state: None,
                    theme: None,
                    viewport: None,
                    image_uri: "cairn://p/proj/1/images/1".into(),
                }],
                Some("a commit the head has moved past".into()),
                3,
            )
            .await
            .unwrap();
        }
    }
    fx
}

async fn journaled_as_relevant(fx: &MergeFixture) -> bool {
    fx.orch
        .db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM merge_attempt_events
              WHERE state = 'executing' AND json_extract(detail, '$.previewRelevant') = 1",
            (),
        )
        .await
        .unwrap()
        == Some(1)
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_ui_change_lands_on_the_default_branch_whatever_its_preview_says() {
    let Some(bin) = jj_bin() else { return };
    for state in PREVIEW_STATES {
        let fx = ui_change_with_preview(&bin, state).await;
        git(fx._proj.path(), &["remote", "remove", "origin"]);
        retarget(&fx, "main").await;
        let mut ctx = fx.ctx.clone();
        ctx.target_branch = "main".to_string();
        ctx.mr.is_local = true;
        let landed = crate::actions::default_landing::land_on_default(
            &fx.orch,
            "job-src",
            &LandingSubject::from(&ctx),
            "squash",
            None,
            &JOURNAL,
        )
        .await
        .unwrap_or_else(|error| panic!("{state:?}: {error:?}"));
        let commit = landed
            .landed_commit
            .clone()
            .expect("the fold names its commit");
        assert_eq!(
            cairn_core_base::jj::text_at_revision(&fx.jj, &fx.store, &commit, "src/App.tsx")
                .unwrap()
                .as_deref(),
            Some("export default 1;\n"),
            "{state:?}"
        );
        assert!(journaled_as_relevant(&fx).await, "{state:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_ui_change_lands_on_its_integration_branch_whatever_its_preview_says() {
    let Some(bin) = jj_bin() else { return };
    for state in PREVIEW_STATES {
        let fx = ui_change_with_preview(&bin, state).await;
        let mut ctx = fx.ctx.clone();
        ctx.mr.is_local = true;
        let db = fx.orch.db.local.clone();
        let before = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, fx.int);
        let refused = crate::actions::child_landing::land_on_integration(
            &fx.orch,
            "job-src",
            &db,
            &ctx,
            &JOURNAL,
            Some("0000000000000000000000000000000000000000"),
        )
        .await
        .err()
        .unwrap_or_else(|| panic!("{state:?}: a head other than the submitted one landed"));
        assert!(
            refused.contains("is not the submitted head"),
            "{state:?}: {refused}"
        );
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, fx.int),
            before,
            "{state:?}: the refused landing moved nothing"
        );
        let landed = crate::actions::child_landing::land_on_integration(
            &fx.orch, "job-src", &db, &ctx, &JOURNAL, None,
        )
        .await
        .unwrap_or_else(|error| panic!("{state:?}: {error}"));
        let commit = landed
            .landed_commit
            .clone()
            .expect("the landing names its commit");
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, fx.int).as_deref(),
            Some(commit.as_str()),
            "{state:?}"
        );
        assert!(journaled_as_relevant(&fx).await, "{state:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_remote_landing_into_a_checked_out_non_default_branch_succeeds() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;

    git(fx._proj.path(), &["checkout", "-q", "-b", "release"]);
    git(fx._proj.path(), &["push", "-q", "-u", "origin", "release"]);
    cairn_core_base::jj::import_git(&fx.jj, &fx.store).unwrap();
    let _ = cairn_core_base::jj::track_bookmark(&fx.jj, &fx.store, "release");

    let outside = tempfile::tempdir().unwrap();
    git(
        outside.path(),
        &["clone", "-q", &fx.origin_path.to_string_lossy(), "."],
    );
    git(outside.path(), &["config", "user.email", "out@example.com"]);
    git(outside.path(), &["config", "user.name", "Outside"]);
    git(outside.path(), &["checkout", "-q", "release"]);
    std::fs::write(outside.path().join("release.txt"), "outside-release\n").unwrap();
    git(outside.path(), &["add", "release.txt"]);
    git(outside.path(), &["commit", "-q", "-m", "outside release"]);
    git(outside.path(), &["push", "-q", "origin", "release"]);
    let moved_release = git_stdout(outside.path(), &["rev-parse", "release"]);

    assert_eq!(
        cairn_core_base::jj::store_base_revision(&fx.store, "release").as_ref(),
        "release"
    );
    assert_eq!(
        cairn_core_base::jj::store_base_revision(&fx.store, "main").as_ref(),
        "main@origin"
    );

    let db = fx.orch.db.local.clone();
    db.execute_script(
        "UPDATE jobs SET base_branch = 'release' WHERE id = 'job-src';
         UPDATE merge_requests SET target_branch = 'release' WHERE id = 'mr';",
    )
    .await
    .unwrap();
    let mut ctx = fx.ctx.clone();
    ctx.target_branch = "release".to_string();
    ctx.mr.is_local = false;

    let landed = crate::actions::child_landing::land_on_integration(
        &fx.orch, "job-src", &db, &ctx, &JOURNAL, None,
    )
    .await
    .expect("remote landing into checked-out non-default branch release must succeed");
    let commit = landed
        .landed_commit
        .expect("the landing names its landed commit");
    assert_eq!(
        git_stdout(&fx.origin_path, &["rev-parse", "release"]),
        commit
    );
    assert_eq!(
        parents_of(&fx, &commit),
        vec![moved_release],
        "the landing replayed onto origin's moved release tip"
    );
    assert_eq!(
        cairn_core_base::jj::declared_origin_authority(&fx.store),
        std::collections::BTreeSet::from(["main".to_string()])
    );
}

mod github_landing;
mod identifier_repair;
mod lost_merge;
mod operator_save_tests;
mod pin_bump_base;
mod request_landing;
mod upstream_sync;
