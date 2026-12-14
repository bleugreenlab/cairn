use crate::common;
use crate::pr_actions_fixtures::*;
use cairn_core::internal::db::DbState;
use cairn_core::internal::effects::types::WorkflowEffect;
use cairn_core::internal::jj;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::services::testing::{MockGitClient, MockHttpClient, TestServicesBuilder};
use cairn_core::internal::services::HttpResponse;
use cairn_core::internal::storage::{LocalDb, RowExt, SearchIndex};
use cairn_core::pr_data::actions;
use cairn_db::turso::params;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::sync::mpsc::UnboundedReceiver;
/// A temp git repo whose `origin` remote points at github.com/octo/widget, so
/// `get_owner_repo` (which shells out to git) resolves to (octo, widget).
fn temp_git_repo() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        let status = Command::new("git")
            .args(args)
            .current_dir(dir.path())
            .status()
            .unwrap();
        assert!(status.success(), "git {:?} failed", args);
    };
    run(&["init", "-b", "main", "-q"]);
    run(&[
        "remote",
        "add",
        "origin",
        "https://github.com/octo/widget.git",
    ]);
    dir
}
/// Commit `contents` at `path` on a [`temp_jj_project`]'s `main`, before a store
/// is provisioned from it.
fn commit_to_project(repo: &Path, path: &str, contents: &str) {
    let file = repo.join(path);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, contents).unwrap();
    for args in [&["add", "-A"][..], &["commit", "-q", "-m", path][..]] {
        let status = Command::new("git")
            .args(args)
            .current_dir(repo)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }
}
/// Provision a jj store whose `feature` bookmark carries a RECORDED conflict on
/// `shared.txt`: feature edits the file, `main` then advances with a conflicting
/// edit to the same path, and feature is rebased onto the advanced main — the
/// out-of-band conflicted-history state the pre-flight diagnostic must report.
fn provision_jj_conflict(bin: &str, config_dir: &Path, repo: &Path) {
    let ws = config_dir.join("feature-ws");
    common::provision_jj_workspace(config_dir, repo, &ws, "feature");
    let jj = jj::environment(bin, config_dir);
    std::fs::write(ws.join("shared.txt"), "feature-side\n").unwrap();
    jj::seal(&jj, &ws, "feature edits shared", None).unwrap();

    let store = jj::project_store_dir(config_dir, repo);
    let cfg = config_dir.join("jj").join("config.toml");
    let jj_cmd = |args: &[&str]| {
        let out = Command::new(bin)
            .args(args)
            .current_dir(&store)
            .env("JJ_CONFIG", &cfg)
            .env("EDITOR", "true")
            .env("JJ_EDITOR", "true")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "jj {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    // `main` advances with a conflicting change to the same file.
    jj_cmd(&["new", "main"]);
    std::fs::write(store.join("shared.txt"), "main-advanced\n").unwrap();
    jj_cmd(&["describe", "-m", "main advances shared"]);
    jj_cmd(&["bookmark", "set", "main", "-r", "@"]);
    // Rebasing feature onto the advanced main records a conflict on `feature`.
    // Driven through raw jj rather than `rebase_branch_onto`, which now rolls a
    // conflicting rebase back instead of leaving the conflict on the branch — and
    // what this fixture needs is precisely a branch carrying one.
    jj_cmd(&[
        "rebase",
        "-b",
        "feature",
        "-o",
        "main",
        "--ignore-working-copy",
    ]);
    assert!(
        jj::branch_has_conflict(&jj, &store, "feature").unwrap(),
        "feature must carry a recorded conflict after rebase onto advanced main"
    );
}
/// Point a project repo's `origin` at github so `get_owner_repo` resolves the
/// live-PR rendering path to (octo, widget).
fn add_github_origin(repo: &Path) {
    let status = Command::new("git")
        .args([
            "remote",
            "add",
            "origin",
            "https://github.com/octo/widget.git",
        ])
        .current_dir(repo)
        .status()
        .unwrap();
    assert!(status.success(), "git remote add origin failed");
}
async fn orchestrator_with_http(db: LocalDb, http: MockHttpClient) -> (TempDir, Orchestrator) {
    orchestrator_with_http_and_git(db, http, MockGitClient::new()).await
}
/// Like [`orchestrator_with_http`], but rooted at a caller-owned temp dir.
///
/// Needed whenever the jj store must be provisioned BEFORE the HTTP mock is
/// built — a test whose GitHub response has to carry the branch's real head
/// commit cannot learn that commit until the store exists.
async fn orchestrator_with_http_in(
    db: LocalDb,
    http: impl Into<Arc<MockHttpClient>>,
    cfg: &TempDir,
) -> Orchestrator {
    let mut git = MockGitClient::new();
    git.expect_status()
        .times(0..)
        .returning(|_| Ok(String::new()));
    let db = Arc::new(db);
    let search = Arc::new(SearchIndex::open_or_create(cfg.path().join("search")).unwrap());
    let db_state = Arc::new(DbState::new(db, search));
    let mut services = TestServicesBuilder::new().with_git(git);
    let http: Arc<MockHttpClient> = http.into();
    services.http = Some(http);
    Orchestrator::builder(
        db_state,
        Arc::new(services.build()),
        cfg.path().join("config"),
        crate::resource_port(),
    )
    .build()
}
/// Build an orchestrator with a channel-backed `effect_tx` so tests can
/// observe `WorkflowEffect`s pushed by code under test.
async fn orchestrator_with_effect_channel(
    db: LocalDb,
    http: MockHttpClient,
) -> (TempDir, Orchestrator, UnboundedReceiver<WorkflowEffect>) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let cfg = tempfile::tempdir().unwrap();
    let db = Arc::new(db);
    let search = Arc::new(SearchIndex::open_or_create(cfg.path().join("search")).unwrap());
    let db_state = Arc::new(DbState::new(db, search));
    let mut git = MockGitClient::new();
    git.expect_status()
        .times(0..)
        .returning(|_| Ok(String::new()));
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_http(http)
            .with_git(git)
            .build(),
    );
    let orch = Orchestrator::builder(
        db_state,
        services,
        cfg.path().join("config"),
        crate::resource_port(),
    )
    .effect_tx(Some(tx))
    .build();
    (cfg, orch, rx)
}
async fn create_action_run(
    db: &LocalDb,
    project_id: &str,
    execution_id: &str,
    parent_job_id: &str,
) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let project_id = project_id.to_string();
    let execution_id = execution_id.to_string();
    let parent_job_id = parent_job_id.to_string();
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO action_runs (
            id, execution_id, recipe_node_id, action_config_id, project_id,
            status, created_at, parent_job_id, uri_segment
         ) VALUES (?1, ?2, 'pr-1', 'builtin:pr', ?3, 'complete', ?4, ?5, 'pr')",
        params![
            id.as_str(),
            execution_id.as_str(),
            project_id.as_str(),
            now,
            parent_job_id.as_str()
        ],
    )
    .await
    .unwrap();
    id
}
async fn file_change_count_for_job(db: &LocalDb, job_id: &str) -> i64 {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM file_changes WHERE job_id = ?1",
                    params![job_id.as_str()],
                )
                .await?;
            let row = rows.next().await?.unwrap();
            row.i64(0)
        })
    })
    .await
    .unwrap()
}
async fn outbox_entries_for(db: &LocalDb, kind: &str, dedupe_key: &str) -> Vec<(String, String)> {
    let kind = kind.to_string();
    let dedupe_key = dedupe_key.to_string();
    db.read(|conn| {
        let kind = kind.clone();
        let dedupe_key = dedupe_key.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, state FROM effect_outbox
                     WHERE kind = ?1 AND dedupe_key = ?2
                     ORDER BY created_at ASC",
                    params![kind.as_str(), dedupe_key.as_str()],
                )
                .await?;
            let mut entries = Vec::new();
            while let Some(row) = rows.next().await? {
                entries.push((row.text(0)?, row.text(1)?));
            }
            Ok(entries)
        })
    })
    .await
    .unwrap()
}
fn drain_effects(rx: &mut UnboundedReceiver<WorkflowEffect>) -> Vec<WorkflowEffect> {
    let mut effects = Vec::new();
    while let Ok(effect) = rx.try_recv() {
        effects.push(effect);
    }
    effects
}
/// A local (no-remote) merge request: the jj store fold owns the merge, so there
/// is no `github_pr_number` and `is_local` is set.
async fn create_local_merge_request(
    db: &LocalDb,
    job_id: &str,
    project_id: &str,
    issue_id: &str,
) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO merge_requests (
            id, job_id, project_id, issue_id, title, source_branch, target_branch,
            status, merge_method, opened_at, updated_at, is_local
         ) VALUES (?1, ?2, ?3, ?4, 'PR', 'feature', 'main', 'open', 'squash', ?5, ?5, 1)",
        params![id.as_str(), job_id, project_id, issue_id, now],
    )
    .await
    .unwrap();
    id
}
#[tokio::test]
async fn try_resolve_and_render_are_none_for_non_pr_job() {
    let (_temp, db) = common::migrated_db().await;
    let project = create_project(&db, "np", "/tmp/none").await;
    let issue = create_issue(&db, &project, 1).await;
    let job = create_job(&db, &project, &issue).await;
    // No merge_requests row for this job.
    let (_cfg, orch) = orchestrator_with_http(db, MockHttpClient::new()).await;

    let section = actions::render_live_pr_section(&orch, &job, "cairn://x", false, None).await;
    assert!(
        section.is_none(),
        "non-PR artifact should get no live PR section"
    );
}
#[tokio::test]
async fn refresh_pr_for_job_updates_cache() {
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_git_repo();
    insert_github_app(&db).await;
    let project = create_project(&db, "rf", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    let job = create_job(&db, &project, &issue).await;
    let mr = create_merge_request(&db, &job, &project, &issue, 5).await;

    let http = MockHttpClient::new()
        .respond_to("access_tokens", token_response())
        .respond_to("/pulls/5/reviews", empty_array_response())
        .respond_to("/check-runs", check_runs_response())
        .respond_to("/pulls/5", pr_response("open", false));
    let (_cfg, orch) = orchestrator_with_http(db, http).await;

    let cache = actions::refresh_pr_for_job(&orch, &job).await.unwrap();
    assert_eq!(cache.pr_number, Some(5));
    assert_eq!(cache.additions, Some(12));
    assert_eq!(cache.deletions, Some(3));

    // Cache row updated with live github_state.
    let state = orch
        .db
        .local
        .read(|conn| {
            let mr = mr.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT github_state FROM merge_requests WHERE id = ?1",
                        params![mr.as_str()],
                    )
                    .await?;
                rows.next().await?.unwrap().opt_text(0)
            })
        })
        .await
        .unwrap();
    assert_eq!(state.as_deref(), Some("OPEN"));
}
#[tokio::test]
async fn refresh_pr_for_job_populates_github_state_fields() {
    let Some(bin) = common::jj_bin() else {
        return;
    };
    // A provider verdict describes the exact source and base under review.
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    add_github_origin(repo.path());
    insert_github_app(&db).await;
    let project = create_project(&db, "rfs", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    let job = create_job(&db, &project, &issue).await;
    let mr = create_merge_request(&db, &job, &project, &issue, 5).await;
    let cfg = tempfile::tempdir().unwrap();
    let config_dir = cfg.path().join("config");
    provision_jj_merge(&config_dir, repo.path());
    let head = jj_bookmark_commit(&bin, &config_dir, repo.path(), "feature");
    let base = jj_bookmark_commit(&bin, &config_dir, repo.path(), "main");

    let http = MockHttpClient::new()
        .respond_to("access_tokens", token_response())
        .respond_to("/pulls/5/reviews", empty_array_response())
        .respond_to("/check-runs", check_runs_response())
        .respond_to(
            "/pulls/5",
            pr_response_with_heads("open", false, &head, Some(&base)),
        );
    let orch = orchestrator_with_http_in(db, http, &cfg).await;

    actions::refresh_pr_for_job(&orch, &job).await.unwrap();

    let (mergeable, review, checks) = orch
        .db
        .local
        .read(|conn| {
            let mr = mr.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT github_mergeable, github_review, checks_status
                         FROM merge_requests WHERE id = ?1",
                        params![mr.as_str()],
                    )
                    .await?;
                let row = rows.next().await?.unwrap();
                Ok::<_, cairn_core::internal::storage::DbError>((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                ))
            })
        })
        .await
        .unwrap();

    // pr_response: mergeable true + clean state -> MERGEABLE; no reviews ->
    // review NULL; one successful check -> SUCCESS.
    assert_eq!(mergeable.as_deref(), Some("MERGEABLE"));
    assert_eq!(review, None);
    assert_eq!(checks.as_deref(), Some("SUCCESS"));
}
#[tokio::test]
async fn render_live_pr_section_includes_actions_and_honors_diff_full() {
    wide_artifact_case("open", 73, false).await;
    wide_artifact_case("open", 70, false).await;
    wide_artifact_case("merged", 73, true).await;
    wide_artifact_case("open", 73, true).await;
}

async fn wide_artifact_case(state: &str, github_count: i64, no_live_range: bool) {
    let Some(bin) = common::jj_bin() else {
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let main = common::head_sha(repo.path());
    // The child starts from the parent issue's work, not from main.
    commit_to_project(repo.path(), "parent-only.txt", "parent work\n");
    add_github_origin(repo.path());
    insert_github_app(&db).await;
    let project = create_project(&db, "rv", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    insert_execution(&db, "exec-wide", &project, &issue).await;
    let job = create_job_with_execution(&db, &project, &issue, Some("exec-wide")).await;
    let mr = create_merge_request(&db, &job, &project, &issue, 5).await;
    let cfg = tempfile::tempdir().unwrap();
    let config_dir = cfg.path().join("config");
    let workspace = cfg.path().join("feature");
    common::provision_jj_workspace(&config_dir, repo.path(), &workspace, "feature");
    cairn_core::diff::write_wide_diff_fixture(&workspace);
    jj::seal(
        &jj::environment(&bin, &config_dir),
        &workspace,
        "wide feature",
        None,
    )
    .unwrap();
    let head = jj_bookmark_commit(&bin, &config_dir, repo.path(), "feature");
    let base = jj_bookmark_commit(&bin, &config_dir, repo.path(), "main");
    assert_ne!(base, main);
    let store = jj::project_store_dir(&config_dir, repo.path());
    for args in [
        [
            "bookmark",
            "set",
            "parent",
            "-r",
            base.as_str(),
            "--allow-backwards",
        ],
        [
            "bookmark",
            "set",
            "main",
            "-r",
            main.as_str(),
            "--allow-backwards",
        ],
    ] {
        let result = Command::new(&bin)
            .args(args)
            .current_dir(&store)
            .env("JJ_CONFIG", config_dir.join("jj/config.toml"))
            .output()
            .unwrap();
        assert!(result.status.success(), "{:?}", result);
    }
    db.execute(
        "UPDATE jobs SET base_branch = 'parent', uri_segment = 'builder' WHERE id = ?1",
        params![job.as_str()],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE merge_requests SET target_branch = 'parent', status = ?1 WHERE id = ?2",
        params![state, mr.as_str()],
    )
    .await
    .unwrap();
    if state == "merged" {
        // Landing can move both bookmarks before teardown records the archive.
        // The accepted publication still describes the target delta.
        let result = Command::new(&bin)
            .args(["bookmark", "set", "parent", "-r", &head])
            .current_dir(&store)
            .env("JJ_CONFIG", config_dir.join("jj/config.toml"))
            .output()
            .unwrap();
        assert!(result.status.success(), "{:?}", result);
        db.execute(
            "INSERT INTO execution_history(execution_id, base_sha, tip_sha, pack, pack_idx)
             VALUES ('exec-wide', ?1, ?1, x'1234', x'abcd')",
            params![head.as_str()],
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE merge_requests SET merged_commit = ?1 WHERE id = ?2",
            params![head.as_str(), mr.as_str()],
        )
        .await
        .unwrap();
        let journal = serde_json::json!({ "publication": {
            "targetBranch": "parent",
            "expectedOld": base,
            "targetBefore": base,
            "landingCommit": head,
            "landingTree": "fixture-tree",
            "sourceBranch": "feature",
            "sourceBefore": head,
            "sourceAfter": head,
            "shape": "fastForward"
        }});
        db.execute(
            "INSERT INTO merge_attempt_events(event_id, attempt_id, sequence, project_id,
                merge_request_id, job_id, state, target_ref, source_ref, policy_json, detail, created_at)
             VALUES ('wide-event', 'wide-attempt', 1, ?1, ?2, ?3, 'executing', 'parent', 'feature', '{}', ?4, 1)",
            params![project.as_str(), mr.as_str(), job.as_str(), journal.to_string()],
        ).await.unwrap();
    } else if no_live_range {
        db.execute(
            "UPDATE jobs SET branch = NULL WHERE id = ?1",
            params![job.as_str()],
        )
        .await
        .unwrap();
    }
    let response = serde_json::json!({
        "title": "My PR",
        "body": "A description",
        "state": if state == "merged" { "closed" } else { "open" },
        "draft": false,
        "merged": state == "merged",
        "merge_commit_sha": (state == "merged").then_some(head.as_str()),
        "head": { "sha": head },
        "base": { "sha": base },
        "mergeable": true,
        "mergeable_state": "clean",
        "changed_files": github_count,
        "additions": 7101,
        "deletions": 0
    });
    let http = MockHttpClient::new()
        .respond_to("access_tokens", token_response())
        .respond_to("/pulls/5/reviews", empty_array_response())
        .respond_to("/check-runs", check_runs_response())
        .respond_to(
            "/pulls/5",
            HttpResponse::new(200, serde_json::to_vec(&response).unwrap()),
        );
    let http = Arc::new(http);
    let orch = orchestrator_with_http_in(db, http.clone(), &cfg).await;
    let uri = "cairn://p/rv/1/1/builder/pr";
    let default = actions::render_live_pr_section(&orch, &job, uri, false, None)
        .await
        .expect("PR artifact should yield a section");
    assert!(!http
        .requests()
        .iter()
        .any(|request| request.url.contains("/pulls/5/files")));
    assert_eq!(default.contains("## actions"), state == "open", "{default}");
    if state == "open" && no_live_range {
        assert!(
            default.contains("Files: unavailable — no live or archived range"),
            "{default}"
        );
        return;
    }
    assert!(
        default.contains("### Files (73 changed, +7101 -0"),
        "{default}"
    );
    assert!(
        default.contains("with parent; the same rows as `cairn://p/rv/1/1/builder/diff`"),
        "{default}"
    );
    assert!(!default.contains("parent-only.txt"), "{default}");
    assert!(!default.contains("```diff"));
    let cached_range = |patches| {
        cairn_core::diff::node_cached_diff(
            &orch.db.local,
            &job,
            &orch.jj_binary_path,
            &orch.config_dir,
            patches,
        )
    };
    let summary = cached_range(false).await.unwrap().unwrap();
    let full_range = cached_range(true).await.unwrap().unwrap();
    assert!(Arc::ptr_eq(&summary, &full_range));
    assert_eq!(
        default
            .lines()
            .filter(|line| line.starts_with("- change-"))
            .count(),
        73
    );
    assert_eq!(
        default.contains("GitHub reports 70 files, +7101 -0"),
        github_count == 70
    );
    assert!(default.contains("### Live PR description\n\nA description"));
    let full = actions::render_live_pr_section(&orch, &job, uri, true, Some(" \nA description\n "))
        .await
        .unwrap();
    assert!(!full.contains("### Live PR description"));
    assert_eq!(
        full.lines()
            .filter(|line| line.starts_with("#### change-"))
            .count(),
        73
    );
    assert!(full.contains("#### change-72.txt\n\n```diff"));
    assert!(full.contains("+wide-diff-last-needle"));
    assert!(full.contains("Binary files /dev/null and b/change-36.txt differ"));
    if state == "merged" {
        let preserved = orch
            .db
            .local
            .query_one(
                "SELECT base_sha, tip_sha, hex(pack), hex(pack_idx) FROM execution_history
             WHERE execution_id='exec-wide'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            preserved,
            (
                head.clone(),
                head.clone(),
                "1234".to_string(),
                "ABCD".to_string()
            )
        );

        // Historical archives can have a usable range even when their merge
        // record never stored the landing commit.
        let db = &orch.db.local;
        db.execute(
            "UPDATE execution_history SET base_sha = ?1, pack = NULL, pack_idx = NULL
             WHERE execution_id = 'exec-wide'",
            params![base.as_str()],
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE merge_requests SET merged_commit = NULL WHERE id = ?1",
            params![mr.as_str()],
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET branch = NULL WHERE id = ?1",
            params![job.as_str()],
        )
        .await
        .unwrap();
        let archived =
            cairn_core::diff::node_base_tip_diff(db, &job, &orch.jj_binary_path, &orch.config_dir)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(archived.base_sha, base);
        assert_eq!(archived.tip_sha, head);
        assert_eq!(archived.files.len(), 73);
    }
}
/// A merged pull request as GitHub reports it, carrying the merge commit.
fn merged_pr_response(merge_commit: &str) -> HttpResponse {
    HttpResponse::new(
        200,
        serde_json::to_vec(&serde_json::json!({
            "title": "My PR",
            "body": "A description",
            "state": "closed",
            "draft": false,
            "mergeable": null,
            "mergeable_state": "unknown",
            "additions": 12,
            "deletions": 3,
            "merged": true,
            "merge_commit_sha": merge_commit,
            "head": { "sha": "abc123" }
        }))
        .unwrap(),
    )
}
/// A merge made in GitHub's web UI resolves the merge request the first time a
/// refresh sees it, exactly as a Cairn merge would: the row with GitHub's merge
/// commit, the issue, and the `pr` node's blocked action run. The first reader
/// here is the `pr` node itself, addressed by its action run, which owns no
/// row and used to fail with "No merge request found". A second refresh changes
/// nothing.
#[tokio::test]
async fn a_merge_made_on_github_resolves_on_refresh_exactly_once() {
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_git_repo();
    insert_github_app(&db).await;
    let project = create_project(&db, "gh", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    insert_execution(&db, "exec-gh", &project, &issue).await;
    let job = create_job_with_execution(&db, &project, &issue, Some("exec-gh")).await;
    let action_run = create_action_run(&db, &project, "exec-gh", &job).await;
    db.execute(
        "UPDATE action_runs SET status = 'blocked' WHERE id = ?1",
        params![action_run.as_str()],
    )
    .await
    .unwrap();
    let mr = create_merge_request(&db, &job, &project, &issue, 43).await;
    let (task, queued) = attach_merge_live_work(&db, &project, &issue, &job).await;

    let http = MockHttpClient::new()
        .respond_to("access_tokens", token_response())
        .respond_to("/pulls/43/reviews", empty_array_response())
        .respond_to("/check-runs", check_runs_response())
        .respond_to("/pulls/43", merged_pr_response("b77e76577b"));
    let (_cfg, orch) = orchestrator_with_http(db, http).await;
    let db = &orch.db.local;

    let section =
        actions::render_live_pr_section(&orch, &action_run, "cairn://p/gh/1/1/pr", false, None)
            .await
            .expect("the pr node renders its pull request");
    assert!(!section.contains("failed to refresh"), "{section}");
    assert!(section.contains("State: MERGED"), "{section}");
    assert!(
        section.contains("Merged by someone outside Cairn (observed on GitHub)"),
        "{section}"
    );
    // The provenance is a short summary that links to the execution, never the
    // execution's snapshot pasted in as JSON.
    let provenance = section
        .split("<details><summary>Resolution provenance</summary>")
        .nth(1)
        .and_then(|rest| rest.split("</details>").next())
        .expect("the resolution renders its provenance");
    assert!(provenance.len() < 2_048, "{provenance}");
    assert!(
        provenance.contains("Surface: `github-refresh-observation`"),
        "{provenance}"
    );
    assert!(
        provenance.contains("execution: cairn://p/gh/1/executions/1"),
        "{provenance}"
    );
    assert!(!provenance.contains("Lane snapshot"), "{provenance}");
    assert!(!provenance.contains('{'), "{provenance}");
    let stored = text_column(
        db,
        "SELECT lane_snapshot FROM pr_resolution_attributions WHERE merge_request_id = ?1",
        &mr,
    )
    .await
    .expect("the observation journals a lane snapshot");
    assert!(
        !stored.contains("executionSnapshot") && !stored.contains("PR test"),
        "the execution's snapshot is not copied: {stored}"
    );

    assert_eq!(mr_status(db, &mr).await, "merged");
    assert_eq!(
        text_column(
            db,
            "SELECT merged_commit FROM merge_requests WHERE id = ?1",
            &mr
        )
        .await
        .as_deref(),
        Some("b77e76577b")
    );
    let merged_at = text_column(
        db,
        "SELECT CAST(merged_at AS TEXT) FROM merge_requests WHERE id = ?1",
        &mr,
    )
    .await;
    assert!(merged_at.is_some());
    assert_eq!(issue_status(db, &issue).await, "merged");
    assert_merge_live_work_settled(db, &job, &task, &queued).await;
    assert_eq!(
        text_column(
            db,
            "SELECT status FROM action_runs WHERE id = ?1",
            &action_run
        )
        .await
        .as_deref(),
        Some("complete")
    );
    let observations = "SELECT CAST(COUNT(*) AS TEXT) FROM pr_resolution_attributions
                         WHERE merge_request_id = ?1 AND actor_kind = 'unjournaled'
                           AND surface = 'github-refresh-observation'";
    assert_eq!(
        text_column(db, observations, &mr).await.as_deref(),
        Some("1")
    );

    let cache = actions::refresh_pr_for_job(&orch, &job).await.unwrap();
    assert_eq!(cache.state.to_string(), "MERGED");
    assert_eq!(
        text_column(db, observations, &mr).await.as_deref(),
        Some("1"),
        "a second refresh journals nothing"
    );
    assert_eq!(
        text_column(
            db,
            "SELECT CAST(merged_at AS TEXT) FROM merge_requests WHERE id = ?1",
            &mr
        )
        .await,
        merged_at,
        "a second refresh moves nothing"
    );
}
#[tokio::test]
async fn reconcile_after_merge_for_action_run_owner_stores_files_under_parent_job() {
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let base = common::head_sha(repo.path());
    commit_to_project(
        repo.path(),
        "landed.txt",
        "landed
",
    );
    let tip = common::head_sha(repo.path());
    add_github_origin(repo.path());
    insert_github_app(&db).await;
    let project = create_project(&db, "arf", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    insert_execution(&db, "exec-arf", &project, &issue).await;
    let parent_job = create_job_with_execution(&db, &project, &issue, Some("exec-arf")).await;
    let action_run = create_action_run(&db, &project, "exec-arf", &parent_job).await;
    let _mr = create_merge_request(&db, &action_run, &project, &issue, 5).await;

    let http = MockHttpClient::new()
        .respond_to("access_tokens", token_response())
        .respond_to("/pulls/5/reviews", empty_array_response())
        .respond_to("/check-runs", check_runs_response())
        .respond_to("/pulls/5", pr_response("closed", true));
    let mut git = MockGitClient::new();
    git.expect_run()
        .withf(|_, args| *args == ["symbolic-ref", "--quiet", "HEAD"])
        .returning(|_, _| {
            Ok(cairn_core::internal::services::GitOutput {
                success: true,
                stdout: "refs/heads/feature".to_string(),
                stderr: String::new(),
            })
        });
    git.expect_branch_exists()
        .withf(|_, branch| branch == "feature")
        .returning(|_, _| Ok(true));
    git.expect_delete_branch()
        .withf(|_, branch, force| branch == "feature" && *force)
        .returning(|_, _, _| Ok(()));
    git.expect_worktree_list()
        .returning(|_| Ok("worktree /tmp/repo\nHEAD abc\nbranch refs/heads/main\n".to_string()));
    let (_cfg, orch) = orchestrator_with_http_and_git(db, http, git).await;
    let ctx = actions::resolve_merge_mr_context_for_job(&orch.db.local, &action_run)
        .await
        .unwrap();

    actions::reconcile_after_merge(
        orch.clone(),
        orch.db.local.clone(),
        ctx,
        Some(actions::LandedRange::new(base, tip)),
        actions::CheckoutReconciliation::RepairLocalFold,
        None,
    )
    .await;

    assert_eq!(
        file_change_count_for_job(&orch.db.local, &parent_job).await,
        1
    );
    assert_eq!(
        file_change_count_for_job(&orch.db.local, &action_run).await,
        0
    );
}
const PIN_BUMP_CONFIG: &str = "checks:
  pin-tests:
    command: cargo nextest run pin
    verdictPlatforms: [linux, macos]
pinBumps:
  tool:
    pin: tools/tool-pin.json
    frozen: [integration]
    checks: [pin-tests]
    platforms: [linux, macos]
";
fn tool_pin(version: &str) -> String {
    format!("{{\"integration\": 1, \"version\": \"{version}\", \"skip\": []}}\n")
}
/// A project whose `main` declares a pinBumps gate over `tools/tool-pin.json`
/// at 1.0.0, with `feature` sealed one commit ahead bumping only that pin to
/// 1.1.0. Returns the feature head commit.
fn provision_pin_bump(bin: &str, config_dir: &Path) -> (TempDir, String) {
    let repo = temp_jj_project();
    std::fs::create_dir_all(repo.path().join(".cairn")).unwrap();
    std::fs::create_dir_all(repo.path().join("tools")).unwrap();
    std::fs::write(repo.path().join(".cairn/config.yaml"), PIN_BUMP_CONFIG).unwrap();
    std::fs::write(repo.path().join("tools/tool-pin.json"), tool_pin("1.0.0")).unwrap();
    for args in [
        &["add", "-A"][..],
        &["commit", "-q", "-m", "declare the pin gate"],
    ] {
        let status = Command::new("git")
            .args(args)
            .current_dir(repo.path())
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?}");
    }
    let ws = config_dir.join("feature-ws");
    common::provision_jj_workspace(config_dir, repo.path(), &ws, "feature");
    let jj = jj::environment(bin, config_dir);
    std::fs::write(ws.join("tools/tool-pin.json"), tool_pin("1.1.0")).unwrap();
    jj::seal(&jj, &ws, "bump tool to 1.1.0", None).unwrap();
    let head = jj_bookmark_commit(bin, config_dir, repo.path(), "feature");
    (repo, head)
}
/// `(sequence, state, detail)` for every journal event of one merge request.
async fn merge_journal(db: &LocalDb, mr_id: &str) -> Vec<(i64, String, Option<String>)> {
    let mr_id = mr_id.to_string();
    db.read(|conn| {
        let mr_id = mr_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT sequence, state, detail FROM merge_attempt_events
                      WHERE merge_request_id = ?1 ORDER BY created_at, sequence",
                    params![mr_id.as_str()],
                )
                .await?;
            let mut events = Vec::new();
            while let Some(row) = rows.next().await? {
                events.push((row.i64(0)?, row.text(1)?, row.opt_text(2)?));
            }
            Ok(events)
        })
    })
    .await
    .unwrap()
}
/// Without verdicts at the head, a pin bump is refused naming the missing
/// verdict, journaled as a `violation`, and nothing lands.
#[tokio::test]
async fn pin_bump_merge_refuses_without_head_verdicts_and_journals_the_violation() {
    let bin =
        common::jj_bin().expect("jj must be provisioned in the build slot or available on PATH");
    let (_temp, db) = common::migrated_db().await;
    let cfg = tempfile::tempdir().unwrap();
    let (repo, head) = provision_pin_bump(&bin, &cfg.path().join("config"));
    let project = create_project(&db, "pbr", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    insert_execution(&db, "exec-pbr", &project, &issue).await;
    let job = create_job_with_execution(&db, &project, &issue, Some("exec-pbr")).await;
    let mr = create_local_merge_request(&db, &job, &project, &issue).await;
    let orch = orchestrator_with_http_in(db, MockHttpClient::new(), &cfg).await;

    actions::merge_pr_for_job(
        &orch,
        &job,
        None,
        None,
        Some(actions::MergePrecondition::PinBump),
    )
    .await
    .expect_err("a bump without verdicts must be refused");

    let journal = merge_journal(&orch.db.local, &mr).await;
    assert_eq!(journal.len(), 2, "{journal:?}");
    assert_eq!(
        (journal[0].0, journal[0].1.as_str()),
        (0, "policy_disabled")
    );
    assert_eq!((journal[1].0, journal[1].1.as_str()), (1, "violation"));
    assert_eq!(mr_status(&orch.db.local, &mr).await, "open");
    assert_ne!(
        jj_bookmark_commit(&bin, &cfg.path().join("config"), repo.path(), "main"),
        head,
        "nothing landed"
    );
}
/// A real remote PR landing on the default branch lands by the store fold,
/// published to origin by a leased fast-forward of `main`; GitHub's merge API is
/// not a landing route, so it is not mocked here and a call to it would fail
/// the merge. Origin and the store's `main` both name the landing, and Cairn
/// marks the merge request merged and resolves the issue.
///
/// It runs within the shared stack budget (`stack_headroom`): from the public
/// merge through the landing, the resolution and the issue's settlement
/// cascade, the PR-action merge path is held to half of a tokio worker's
/// stack, so growth along it fails here by name instead of aborting whichever
/// test runs it deepest.
#[test]
fn merge_pr_for_job_remote_default_branch_lands_by_a_leased_push_to_origin() {
    cairn_core::internal::stack_headroom::within_budget(
        "a GitHub-backed public merge",
        remote_default_branch_merge,
    );
}

async fn remote_default_branch_merge() {
    let Some(bin) = common::jj_bin() else {
        eprintln!(
            "skipping merge_pr_for_job_remote_default_branch_lands_by_a_leased_push_to_origin: \
             jj not resolvable"
        );
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let (_origin_dir, origin) = add_fetchable_github_origin(repo.path());
    insert_github_app(&db).await;
    let project = create_project(&db, "gh", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    // A recipe-backed producing job: standalone (execution-less) jobs were
    // retired, so resolving the PR recomputes through the job's execution sweep.
    insert_execution(&db, "exec-gh", &project, &issue).await;
    let job = create_job_with_execution(&db, &project, &issue, Some("exec-gh")).await;
    let mr = create_merge_request(&db, &job, &project, &issue, 5).await;
    let (task, queued) = attach_merge_live_work(&db, &project, &issue, &job).await;

    let http = MockHttpClient::new()
        .respond_to("access_tokens", token_response())
        // Best-effort source-branch delete + background reconcile endpoints.
        .respond_to("/git/refs/heads/feature", merge_response(200))
        .respond_to("/pulls/5/reviews", empty_array_response())
        .respond_to("/check-runs", check_runs_response())
        .respond_to("/pulls/5", pr_response("closed", true));
    let (cfg, orch) = orchestrator_with_http(db, http).await;
    let config_dir = cfg.path().join("config");
    provision_jj_merge(&config_dir, repo.path());
    let base_before = jj_bookmark_commit(&bin, &config_dir, repo.path(), "main");

    actions::merge_pr_for_job(&orch, &job, None, None, None)
        .await
        .expect("live work must not refuse a GitHub-backed public landing");
    assert_merge_live_work_settled(&orch.db.local, &job, &task, &queued).await;
    assert_eq!(mr_status(&orch.db.local, &mr).await, "merged");
    assert_eq!(issue_status(&orch.db.local, &issue).await, "merged");
    let landed = jj_bookmark_commit(&bin, &config_dir, repo.path(), "main");
    assert_ne!(
        landed, base_before,
        "the landing advanced the store's `main`"
    );
    assert_eq!(
        git_rev_parse(&origin, "main"),
        landed,
        "origin's `main` took the store's landing"
    );
    let cache = actions::refresh_pr_for_job(&orch, &job).await.unwrap();
    assert_eq!(cache.state.to_string(), "MERGED");
    assert_eq!(
        jj_bookmark_commit(&bin, &config_dir, repo.path(), "main"),
        landed,
        "refresh retries cleanup without landing a second time",
    );
}
/// FAIL-CLOSED: when origin refuses the landing's push (its receiver protects
/// `main`), Cairn surfaces the refusal and marks NOTHING — the merge request
/// stays open, the issue stays active, and neither origin's nor the store's
/// `main` moves.
#[cfg(unix)]
#[tokio::test]
async fn merge_pr_for_job_remote_refused_publication_leaves_unmarked() {
    use std::os::unix::fs::PermissionsExt;
    let Some(bin) = common::jj_bin() else {
        eprintln!(
            "skipping merge_pr_for_job_remote_refused_publication_leaves_unmarked: jj not \
             resolvable"
        );
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let (_origin_dir, origin) = add_fetchable_github_origin(repo.path());
    insert_github_app(&db).await;
    let project = create_project(&db, "ghf", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    let job = create_job(&db, &project, &issue).await;
    let mr = create_merge_request(&db, &job, &project, &issue, 5).await;

    let http = MockHttpClient::new().respond_to("access_tokens", token_response());
    let (cfg, orch) = orchestrator_with_http(db, http).await;
    let config_dir = cfg.path().join("config");
    provision_jj_merge(&config_dir, repo.path());
    let base_before = jj_bookmark_commit(&bin, &config_dir, repo.path(), "main");
    let origin_before = git_rev_parse(&origin, "main");
    let hook = origin.join("hooks").join("pre-receive");
    std::fs::create_dir_all(hook.parent().unwrap()).unwrap();
    std::fs::write(&hook, "#!/bin/sh\necho 'main is protected' >&2\nexit 1\n").unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();

    actions::merge_pr_for_job(&orch, &job, None, None, None)
        .await
        .expect_err("a landing origin refuses must fail closed");
    assert_eq!(mr_status(&orch.db.local, &mr).await, "open");
    assert_eq!(issue_status(&orch.db.local, &issue).await, "active");
    assert_eq!(
        jj_bookmark_commit(&bin, &config_dir, repo.path(), "main"),
        base_before,
        "the store's `main` never names a landing origin refused"
    );
    assert_eq!(git_rev_parse(&origin, "main"), origin_before);
}
/// The landing rules a project declares for the binder tests: one numbered
/// directory, one version heading, and the version-paragraphs merge that
/// keeps two branches' protocol paragraphs.
const LANDING_CONFIG: &str = "landing:
  identifiers:
    migration:
      kind: numbered-file
      directory: migrations
      width: 4
    executor-protocol:
      kind: version-heading
      file: protocol.rs
      anchor: EXECUTOR_PROTOCOL_VERSION
  merge:
  - paths: [protocol.rs]
    kind: version-paragraphs
    anchor: EXECUTOR_PROTOCOL_VERSION
";
const PROTOCOL_AT_7: &str =
    "/// Version 7 adds the base.\npub const EXECUTOR_PROTOCOL_VERSION: u32 = 7;\n";
/// A project whose `main` declares [`LANDING_CONFIG`] and holds migration
/// 0001 and protocol version 7.
fn binding_project() -> TempDir {
    let repo = temp_jj_project();
    commit_to_project(repo.path(), ".cairn/config.yaml", LANDING_CONFIG);
    commit_to_project(
        repo.path(),
        "migrations/0001_base.sql",
        "-- lineage: shared\nSELECT 1;\n",
    );
    commit_to_project(repo.path(), "protocol.rs", PROTOCOL_AT_7);
    repo
}
/// A producing job on `branch` with its own issue and execution, and a local
/// merge request from `branch` into `main`.
async fn branch_merge_request(
    db: &LocalDb,
    project_id: &str,
    number: i64,
    branch: &str,
) -> (String, String, String) {
    let issue = create_issue(db, project_id, number).await;
    let execution = format!("exec-{branch}");
    insert_execution(db, &execution, project_id, &issue).await;
    let job = uuid::Uuid::new_v4().to_string();
    let mr = uuid::Uuid::new_v4().to_string();
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO jobs (id, project_id, issue_id, execution_id, status, branch, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, 'complete', ?5, ?6, ?6)",
        params![job.as_str(), project_id, issue.as_str(), execution.as_str(), branch, now],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO merge_requests (
            id, job_id, project_id, issue_id, title, source_branch, target_branch,
            status, merge_method, opened_at, updated_at, is_local
         ) VALUES (?1, ?2, ?3, ?4, 'PR', ?5, 'main', 'open', 'squash', ?6, ?6, 1)",
        params![
            mr.as_str(),
            job.as_str(),
            project_id,
            issue.as_str(),
            branch,
            now
        ],
    )
    .await
    .unwrap();
    (issue, job, mr)
}
/// Cut `branch` from `main` and seal `files` on it.
fn seal_branch(config_dir: &Path, repo: &Path, branch: &str, files: &[(&str, &str)]) {
    let ws = config_dir.join(format!("{}-ws", branch.replace('/', "-")));
    common::provision_jj_workspace(config_dir, repo, &ws, branch);
    for (path, content) in files {
        let target = ws.join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, content).unwrap();
    }
    jj::seal(&jj::environment("jj", config_dir), &ws, branch, None).unwrap();
}
/// One change takes one version: a branch that heads two protocol versions is
/// refused when it would land, and nothing moves.
#[tokio::test]
async fn a_branch_heading_two_protocol_versions_is_refused_before_it_lands() {
    let Some(bin) = common::jj_bin() else {
        eprintln!("skipping a_branch_heading_two_protocol_versions_is_refused_before_it_lands: jj not resolvable");
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = binding_project();
    let project = create_project(&db, "bind2", repo.path().to_str().unwrap()).await;
    let (issue, job, mr) = branch_merge_request(&db, &project, 1, "agent/twice").await;
    let (cfg, orch) = orchestrator_with_http(db, MockHttpClient::new()).await;
    let config_dir = cfg.path().join("config");
    seal_branch(
        &config_dir,
        repo.path(),
        "agent/twice",
        &[(
            "protocol.rs",
            "/// Version 7 adds the base.\n///\n/// Version NEXT a.\n///\n/// Version 8 b.\npub const EXECUTOR_PROTOCOL_VERSION: u32 = 9;\n",
        )],
    );
    let main_before = jj_bookmark_commit(&bin, &config_dir, repo.path(), "main");

    actions::merge_pr_for_job(&orch, &job, None, None, None)
        .await
        .expect_err("two versions for one change must not land");
    assert_eq!(mr_status(&orch.db.local, &mr).await, "open");
    assert_eq!(issue_status(&orch.db.local, &issue).await, "active");
    assert_eq!(
        jj_bookmark_commit(&bin, &config_dir, repo.path(), "main"),
        main_before
    );
}
/// cairn/5926: a branch whose test selects its provisional migration by
/// version, `"NEXT_gamma"`, is refused when it would land, naming the site,
/// rather than rewritten to the stem `0002_gamma` while the bound version is
/// `0002`. Neither `main` nor the branch moves.
#[tokio::test]
async fn a_branch_quoting_a_provisional_version_is_refused_before_it_lands() {
    let Some(bin) = common::jj_bin() else {
        eprintln!("skipping a_branch_quoting_a_provisional_version_is_refused_before_it_lands: jj not resolvable");
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = binding_project();
    let project = create_project(&db, "bind3", repo.path().to_str().unwrap()).await;
    let (issue, job, mr) = branch_merge_request(&db, &project, 1, "agent/gamma").await;
    let (cfg, orch) = orchestrator_with_http(db, MockHttpClient::new()).await;
    let config_dir = cfg.path().join("config");
    seal_branch(
        &config_dir,
        repo.path(),
        "agent/gamma",
        &[
            (
                "migrations/NEXT_gamma.sql",
                "-- lineage: shared\nCREATE TABLE gamma (id INTEGER);\n",
            ),
            (
                "gamma_test.rs",
                "fn head() {\n    MIGRATIONS.iter().take_while(|m| m.version != \"NEXT_gamma\");\n}\n",
            ),
        ],
    );
    let main_before = jj_bookmark_commit(&bin, &config_dir, repo.path(), "main");
    let branch_before = jj_bookmark_commit(&bin, &config_dir, repo.path(), "agent/gamma");

    actions::merge_pr_for_job(&orch, &job, None, None, None)
        .await
        .expect_err("a provisional version literal must not land");
    assert_eq!(mr_status(&orch.db.local, &mr).await, "open");
    assert_eq!(issue_status(&orch.db.local, &issue).await, "active");
    assert_eq!(
        jj_bookmark_commit(&bin, &config_dir, repo.path(), "main"),
        main_before
    );
    assert_eq!(
        jj_bookmark_commit(&bin, &config_dir, repo.path(), "agent/gamma"),
        branch_before,
        "the prospective bind is undone"
    );
}
/// Review regression: a divergent head AND a conflicted current tip.
///
/// These two probes have different subjects — GitHub's mergeability is about the
/// head the pull request holds, the conflict report is about the commit the
/// branch holds now. When the head is stale, letting the conflict probe win
/// would cache CONFLICTING as a property of a pull request whose tree does not
/// contain that conflict at all. The verdict must stay UNKNOWN, and both facts
/// must still be stated in prose.
///
/// This combination is the COMMON shape of the stale head in practice: the same
/// rebase that conflicts a tip also moves the bookmark away from what was pushed.
#[tokio::test]
async fn render_live_pr_section_publishes_no_verdict_for_a_conflicted_tip_at_a_stale_head() {
    let Some(bin) = common::jj_bin() else {
        eprintln!("skipping render_live_pr_section_publishes_no_verdict_for_a_conflicted_tip_at_a_stale_head: jj not resolvable");
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    add_github_origin(repo.path());
    insert_github_app(&db).await;
    let project = create_project(&db, "rvcs", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    let job = create_job(&db, &project, &issue).await;
    let mr = create_merge_request(&db, &job, &project, &issue, 5).await;

    let http = MockHttpClient::new()
        .respond_to("access_tokens", token_response())
        .respond_to("/pulls/5/reviews", empty_array_response())
        .respond_to("/check-runs", check_runs_response())
        // head `abc123` is not the commit the branch holds: the PR is stale.
        .respond_to("/pulls/5", pr_response("open", false));
    let (cfg, orch) = orchestrator_with_http(db, http).await;
    let config_dir = cfg.path().join("config");
    provision_jj_conflict(&bin, &config_dir, repo.path());

    let section =
        actions::render_live_pr_section(&orch, &job, "cairn://p/rvcs/1/1/builder/pr", false, None)
            .await
            .expect("PR artifact should yield a section");

    assert!(
        section.contains("Conflicted history") && section.contains("shared.txt"),
        "still enumerates the conflicted history: {section}"
    );

    // The refresh-on-read persists UNKNOWN, so the desktop's cached path cannot
    // serve CONFLICTING about the pull request either.
    let cached = orch
        .db
        .local
        .read(|conn| {
            let mr = mr.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT github_mergeable FROM merge_requests WHERE id = ?1",
                        params![mr.as_str()],
                    )
                    .await?;
                rows.next().await?.unwrap().opt_text(0)
            })
        })
        .await
        .unwrap();
    assert_eq!(cached.as_deref(), Some("UNKNOWN"));
}
/// CAIRN-3197: a pull request whose head lags its branch read OPEN / MERGEABLE
/// while the entire merge-blocking fix sat in commits the pull request did not
/// contain. Every green signal described a tree nobody had validated.
///
/// GitHub reports `mergeable: true` for head `abc123`; the branch store holds a
/// different commit for `feature`. The artifact must name both commits and must
/// not publish an unqualified verdict — and the downgrade must reach the cached
/// row too, since the desktop reads that row without probing.
#[tokio::test]
async fn render_live_pr_section_flags_a_pull_request_behind_its_branch() {
    let Some(bin) = common::jj_bin() else {
        eprintln!(
            "skipping render_live_pr_section_flags_a_pull_request_behind_its_branch: jj not resolvable"
        );
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    add_github_origin(repo.path());
    insert_github_app(&db).await;
    let project = create_project(&db, "rvstale", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    let job = create_job(&db, &project, &issue).await;
    let mr = create_merge_request(&db, &job, &project, &issue, 5).await;

    let http = MockHttpClient::new()
        .respond_to("access_tokens", token_response())
        .respond_to("/pulls/5/reviews", empty_array_response())
        .respond_to("/check-runs", check_runs_response())
        // mergeable: true, mergeable_state: clean, head.sha: abc123.
        .respond_to("/pulls/5", pr_response("open", false));
    let (cfg, orch) = orchestrator_with_http(db, http).await;
    let config_dir = cfg.path().join("config");
    // `feature` is sealed one commit ahead of `main`, so the store holds a real
    // commit that is not the `abc123` GitHub reports as the pull request's head.
    provision_jj_merge(&config_dir, repo.path());
    let branch_head = jj_bookmark_commit(&bin, &config_dir, repo.path(), "feature");

    let section = actions::render_live_pr_section(
        &orch,
        &job,
        "cairn://p/rvstale/1/1/builder/pr",
        false,
        None,
    )
    .await
    .expect("PR artifact should yield a section");

    assert!(
        section.contains("Mergeable: UNKNOWN"),
        "GitHub's MERGEABLE describes the head it holds, not the branch: {section}"
    );
    assert!(
        section.contains("version of `feature`"),
        "says the pull request shows a different version of the branch: {section}"
    );
    assert!(
        section.contains("abc123"),
        "names the commit the pull request holds: {section}"
    );
    assert!(
        section.contains(&branch_head[..12]),
        "names the commit the branch holds ({branch_head}): {section}"
    );

    // The refresh-on-read persists the downgrade, so the desktop's cached path
    // cannot keep serving the green verdict.
    let cached = orch
        .db
        .local
        .read(|conn| {
            let mr = mr.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT github_mergeable FROM merge_requests WHERE id = ?1",
                        params![mr.as_str()],
                    )
                    .await?;
                rows.next().await?.unwrap().opt_text(0)
            })
        })
        .await
        .unwrap();
    assert_eq!(cached.as_deref(), Some("UNKNOWN"));
}
#[tokio::test]
async fn helper_advances_when_mr_has_producing_execution() {
    let (_temp, db) = common::migrated_db().await;
    let project = create_project(&db, "ad1", "/tmp/ad1").await;
    let issue = create_issue(&db, &project, 1).await;
    insert_execution(&db, "exec-ad1", &project, &issue).await;
    let job = create_job_with_execution(&db, &project, &issue, Some("exec-ad1")).await;
    let mr = create_merge_request(&db, &job, &project, &issue, 5).await;

    let (_cfg, orch, mut rx) = orchestrator_with_effect_channel(db, MockHttpClient::new()).await;

    actions::advance_producing_execution_after_pr_resolution(&orch, &mr)
        .await
        .unwrap();

    let effects = drain_effects(&mut rx);
    assert_eq!(effects.len(), 1, "expected exactly one AdvanceDag effect");
    match &effects[0] {
        WorkflowEffect::AdvanceDag {
            execution_id,
            outbox_entry_id,
            ..
        } => {
            assert_eq!(execution_id, "exec-ad1");
            assert!(
                outbox_entry_id.is_some(),
                "helper-sent AdvanceDag should carry the outbox entry id"
            );
        }
        other => panic!("unexpected effect: {:?}", other),
    }

    let entries = outbox_entries_for(&orch.db.local, "advance_dag", "exec-ad1").await;
    assert_eq!(
        entries.len(),
        1,
        "expected one pending advance_dag outbox row keyed by execution id"
    );
    assert_eq!(entries[0].1, "pending");
}
#[tokio::test]
async fn helper_is_noop_when_mr_id_unknown() {
    // No merge_requests row exists for this id at all — the JOIN returns
    // nothing, modeling a webhook arriving for a PR Cairn doesn't track. The
    // helper must swallow this silently rather than enqueue spurious work.
    let (_temp, db) = common::migrated_db().await;
    let (_cfg, orch, mut rx) = orchestrator_with_effect_channel(db, MockHttpClient::new()).await;

    actions::advance_producing_execution_after_pr_resolution(&orch, "mr-does-not-exist")
        .await
        .unwrap();

    let effects = drain_effects(&mut rx);
    assert!(
        effects.is_empty(),
        "unknown mr should not produce an AdvanceDag, got: {:?}",
        effects
    );
}
#[tokio::test]
async fn helper_is_noop_when_job_has_no_execution_id() {
    let (_temp, db) = common::migrated_db().await;
    let project = create_project(&db, "ad3", "/tmp/ad3").await;
    let issue = create_issue(&db, &project, 1).await;
    // Job exists but has no execution_id (non-recipe / one-off run).
    let job = create_job_with_execution(&db, &project, &issue, None).await;
    let mr = create_merge_request(&db, &job, &project, &issue, 11).await;

    let (_cfg, orch, mut rx) = orchestrator_with_effect_channel(db, MockHttpClient::new()).await;

    actions::advance_producing_execution_after_pr_resolution(&orch, &mr)
        .await
        .unwrap();

    let effects = drain_effects(&mut rx);
    assert!(
        effects.is_empty(),
        "job without execution_id should not advance any DAG"
    );
}
#[tokio::test]
async fn close_pr_for_job_advances_producing_execution() {
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_git_repo();
    insert_github_app(&db).await;
    let project = create_project(&db, "cla", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    insert_execution(&db, "exec-cla", &project, &issue).await;
    let job = create_job_with_execution(&db, &project, &issue, Some("exec-cla")).await;
    let mr = create_merge_request(&db, &job, &project, &issue, 5).await;

    let http = MockHttpClient::new()
        .respond_to("access_tokens", token_response())
        .respond_to("/pulls/5/reviews", empty_array_response())
        .respond_to("/check-runs", check_runs_response())
        .respond_to("/pulls/5", pr_response("closed", false));
    let (_cfg, orch, mut rx) = orchestrator_with_effect_channel(db, http).await;

    actions::close_pr_for_job(&orch, &job, None).await.unwrap();
    assert_eq!(mr_status(&orch.db.local, &mr).await, "closed");

    let effects = drain_effects(&mut rx);
    let has_advance = effects.iter().any(|e| {
        matches!(
            e,
            WorkflowEffect::AdvanceDag { execution_id, .. } if execution_id == "exec-cla"
        )
    });
    assert!(
        has_advance,
        "in-app close must enqueue AdvanceDag for the producing execution; got: {:?}",
        effects
    );

    let entries = outbox_entries_for(&orch.db.local, "advance_dag", "exec-cla").await;
    assert!(
        !entries.is_empty(),
        "in-app close must persist an advance_dag outbox row"
    );
}
#[tokio::test]
async fn merge_pr_for_job_advances_producing_execution() {
    let Some(_bin) = common::jj_bin() else {
        eprintln!("skipping merge_pr_for_job_advances_producing_execution: jj not resolvable");
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let project = create_project(&db, "mga", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    insert_execution(&db, "exec-mga", &project, &issue).await;
    let job = create_job_with_execution(&db, &project, &issue, Some("exec-mga")).await;
    let mr = create_local_merge_request(&db, &job, &project, &issue).await;

    let (cfg, orch, mut rx) = orchestrator_with_effect_channel(db, MockHttpClient::new()).await;
    provision_jj_merge(&cfg.path().join("config"), repo.path());

    actions::merge_pr_for_job(&orch, &job, None, None, None)
        .await
        .unwrap();
    assert_eq!(mr_status(&orch.db.local, &mr).await, "merged");

    let effects = drain_effects(&mut rx);
    let has_advance = effects.iter().any(|e| {
        matches!(
            e,
            WorkflowEffect::AdvanceDag { execution_id, .. } if execution_id == "exec-mga"
        )
    });
    assert!(
        has_advance,
        "in-app merge must enqueue AdvanceDag for the producing execution; got: {:?}",
        effects
    );

    let entries = outbox_entries_for(&orch.db.local, "advance_dag", "exec-mga").await;
    assert!(
        !entries.is_empty(),
        "in-app merge must persist an advance_dag outbox row"
    );
}
/// One review lane that no wave ever runs in these fixtures, so it has no
/// verdict on any head a merge lands.
const SLOW_LANE_CONFIG: &str = "checks:
  slow-lane:
    command: \"true\"
    when: review
";

/// One local merge of a fresh project, as an agent or as the operator in the
/// app: the reply, the operator's notices, the stored lane snapshot, and the
/// directories the merge ran in.
async fn merge_attributed(key: &str, agent: bool) -> (String, Vec<String>, String, [TempDir; 3]) {
    let (temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    commit_to_project(repo.path(), ".cairn/config.yaml", SLOW_LANE_CONFIG);
    let project = create_project(&db, key, repo.path().to_str().unwrap()).await;
    // An in-tree check contract is read only from a trusted project.
    cairn_core::projects::library_trust::trust_for_test(&db, &project).await;
    let issue = create_issue(&db, &project, 1).await;
    let execution = format!("exec-{key}");
    insert_execution(&db, &execution, &project, &issue).await;
    let job = create_job_with_execution(&db, &project, &issue, Some(&execution)).await;
    let mr = create_local_merge_request(&db, &job, &project, &issue).await;
    let (cfg, orch, _rx) = orchestrator_with_effect_channel(db, MockHttpClient::new()).await;
    provision_jj_merge(&cfg.path().join("config"), repo.path());
    let (reply, notices) = if agent {
        let attribution =
            actions::PrResolutionAttribution::agent(format!("cairn://p/{key}/1/1/builder"));
        // The entry a write to the PR node (`action:"merge"`) dispatches to,
        // with the attribution an authenticated run's write carries.
        let reply = actions::merge_pr_for_job_preserving_run(
            &orch,
            &job,
            None,
            Some(attribution),
            None,
            Some("run-merging"),
        )
        .await
        .unwrap();
        (reply, Vec::new())
    } else {
        let attribution = actions::PrResolutionAttribution::operator_ui();
        let merged = actions::merge_pr_for_operator(&orch, &job, None, Some(attribution))
            .await
            .unwrap();
        (merged.reply, merged.notices)
    };
    let stored = text_column(
        &orch.db.local,
        "SELECT lane_snapshot FROM pr_resolution_attributions WHERE merge_request_id = ?1",
        &mr,
    )
    .await
    .expect("the merge records its lanes");
    (reply, notices, stored, [temp, repo, cfg])
}

/// An agent's merge reply names the applicable review lane the merge left
/// without a verdict, and why; the operator's merge carries no lane text in
/// its reply or its notices (tenet 1500). Both record that lane as unverified.
#[tokio::test]
async fn only_an_agents_merge_reply_names_its_lanes() {
    let Some(_bin) = common::jj_bin() else {
        eprintln!("skipping only_an_agents_merge_reply_names_its_lanes: jj not resolvable");
        return;
    };
    let (agent_reply, _, agent_stored, _agent_dirs) = merge_attributed("lanes-agent", true).await;
    assert!(
        agent_reply.starts_with("PR merged successfully"),
        "{agent_reply}"
    );
    assert!(
        agent_reply.contains("\n- slow-lane: never ran on this head\n"),
        "{agent_reply}"
    );
    assert!(
        agent_reply.contains("Merged without verdicts from: slow-lane (tenet 1529"),
        "{agent_reply}"
    );

    let (operator_reply, notices, operator_stored, _operator_dirs) =
        merge_attributed("lanes-operator", false).await;
    assert!(
        operator_reply.starts_with("PR merged successfully"),
        "{operator_reply}"
    );
    assert!(!operator_reply.contains("Branch lanes"), "{operator_reply}");
    assert!(!operator_reply.contains("tenet 1529"), "{operator_reply}");
    assert!(notices.is_empty(), "{notices:?}");

    for stored in [agent_stored, operator_stored] {
        let snapshot: serde_json::Value = serde_json::from_str(&stored).unwrap();
        assert_eq!(
            snapshot.get("unverified"),
            Some(&serde_json::json!(["slow-lane"])),
            "{stored}"
        );
    }
}

/// Durable admitted work must not turn a public merge into a live-work refusal.
/// The missing executor deliberately supplies no exit proof: landing succeeds,
/// cancellation is requested, and the response must still report cleanup pending.
#[tokio::test]
async fn public_local_merge_lands_before_settling_an_admitted_mutating_batch() {
    let Some(bin) = common::jj_bin() else {
        eprintln!("skipping public_local_merge_lands_before_settling_an_admitted_mutating_batch: jj not resolvable");
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let project = create_project(&db, "live-merge", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    insert_execution(&db, "exec-live-merge", &project, &issue).await;
    let producer = create_job_with_execution(&db, &project, &issue, Some("exec-live-merge")).await;
    let task = create_job_with_execution(&db, &project, &issue, Some("exec-live-merge")).await;
    let queued = create_job_with_execution(&db, &project, &issue, Some("exec-live-merge")).await;
    let mr = create_local_merge_request(&db, &producer, &project, &issue).await;
    db.execute(
        "UPDATE jobs SET status='running', parent_job_id=?1, uri_segment='mutator'
         WHERE id=?2",
        params![producer.as_str(), task.as_str()],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET status='pending', parent_job_id=?1, uri_segment='queued'
         WHERE id=?2",
        params![task.as_str(), queued.as_str()],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET uri_segment='builder' WHERE id=?1",
        params![producer.as_str()],
    )
    .await
    .unwrap();
    // The runner may have restarted while its admitted executor still works.
    // This durable row, not a fabricated held-publication row, owns the branch.
    db.execute(
        "INSERT INTO run_batch_detached
         (request_id,job_id,run_id,commits,holds_branch,state,reason,created_ms)
         VALUES ('public-merge-mutating',?1,'old-run',1,1,'running','runner restarted',1)",
        params![task.as_str()],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO job_terminals
         (id,job_id,project_id,session_id,command,status,created_at,slug)
         VALUES ('public-merge-terminal',?1,?2,'unconfirmed-terminal','watch','running',1,'watch')",
        params![producer.as_str(), project.as_str()],
    )
    .await
    .unwrap();

    let (cfg, orch) = orchestrator_with_http(db, MockHttpClient::new()).await;
    let config_dir = cfg.path().join("config");
    provision_jj_merge(&config_dir, repo.path());
    let before = jj_bookmark_commit(&bin, &config_dir, repo.path(), "main");

    actions::merge_pr_for_job(&orch, &producer, None, None, None)
        .await
        .expect(
            "admitted mutating work must be settled after landing, not refuse the public merge",
        );
    let landed = jj_bookmark_commit(&bin, &config_dir, repo.path(), "main");
    assert_ne!(landed, before, "the public command actually advanced main");
    assert_eq!(mr_status(&orch.db.local, &mr).await, "merged");
    assert_eq!(issue_status(&orch.db.local, &issue).await, "merged");
    assert_eq!(
        text_column(
            &orch.db.local,
            "SELECT merged_commit FROM merge_requests WHERE id=?1",
            &mr
        )
        .await,
        Some(landed),
    );
    for job in [&task, &queued] {
        assert_eq!(
            text_column(&orch.db.local, "SELECT status FROM jobs WHERE id=?1", job).await,
            Some("cancelled".to_string()),
        );
    }
    assert_eq!(
        text_column(
            &orch.db.local,
            "SELECT status FROM jobs WHERE id=?1",
            &producer
        )
        .await,
        Some("complete".to_string()),
        "settling the producer's terminal does not rewrite its completed work",
    );
    assert_eq!(
        text_column(
            &orch.db.local,
            "SELECT state FROM run_batch_detached WHERE request_id=?1",
            "public-merge-mutating",
        )
        .await,
        Some("running".to_string()),
        "cancellation without an executor report is not proof the mutating work exited",
    );
    assert_eq!(
        text_column(
            &orch.db.local,
            "SELECT status || ':' || restart_policy || ':' || exit_reason
             FROM job_terminals WHERE id=?1",
            "public-merge-terminal",
        )
        .await,
        Some("running:never:issue resolved: merged".to_string()),
        "the resolution cause is retained without inventing terminal exit evidence",
    );
}
/// A failed record cannot undo a target installation or erase its recovery intent.
#[tokio::test]
async fn public_local_merge_recovers_after_its_mr_record_fails() {
    let Some(bin) = common::jj_bin() else {
        eprintln!(
            "skipping public_local_merge_recovers_after_its_mr_record_fails: jj not resolvable"
        );
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let project = create_project(&db, "record-merge", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    insert_execution(&db, "exec-record-merge", &project, &issue).await;
    let producer =
        create_job_with_execution(&db, &project, &issue, Some("exec-record-merge")).await;
    let child = create_job_with_execution(&db, &project, &issue, Some("exec-record-merge")).await;
    let queued = create_job_with_execution(&db, &project, &issue, Some("exec-record-merge")).await;
    let mr = create_local_merge_request(&db, &producer, &project, &issue).await;
    for (job, parent, segment) in [(&child, &producer, "child"), (&queued, &child, "queued")] {
        db.execute(
            "UPDATE jobs SET status='pending', parent_job_id=?1, uri_segment=?2 WHERE id=?3",
            params![parent.as_str(), segment, job.as_str()],
        )
        .await
        .unwrap();
    }
    db.execute_script(
        "CREATE TRIGGER fail_public_landing_record BEFORE UPDATE OF status ON merge_requests
         WHEN NEW.status = 'merged' BEGIN SELECT RAISE(FAIL, 'injected public MR write failure'); END;",
    )
    .await
    .unwrap();

    let mut git = MockGitClient::new();
    git.expect_current_branch()
        .returning(|_| Ok("main".to_string()));
    git.expect_run()
        .withf(|_, args| {
            args.len() == 3
                && args[0] == "update-ref"
                && args[1] == "-d"
                && args[2].starts_with("refs/cairn/landing/")
        })
        .times(1)
        .returning(|repo, args| {
            let output = Command::new("git")
                .args(args)
                .current_dir(repo)
                .output()
                .map_err(|error| error.to_string())?;
            Ok(cairn_core::internal::services::GitOutput {
                success: output.status.success(),
                stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
                stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            })
        });
    let (cfg, orch) = orchestrator_with_http_and_git(db, MockHttpClient::new(), git).await;
    let config_dir = cfg.path().join("config");
    provision_jj_merge(&config_dir, repo.path());
    let before = jj_bookmark_commit(&bin, &config_dir, repo.path(), "main");
    let reply = actions::merge_pr_for_job(&orch, &producer, None, None, None)
        .await
        .expect("failure to record an actual landing must not refuse the merge");
    let landed = jj_bookmark_commit(&bin, &config_dir, repo.path(), "main");
    assert_ne!(landed, before, "the public route installed the target");
    assert!(
        reply.contains("injected public MR write failure"),
        "{reply}"
    );
    assert_eq!(mr_status(&orch.db.local, &mr).await, "open");
    assert_eq!(issue_status(&orch.db.local, &issue).await, "active");
    assert_eq!(
        text_column(
            &orch.db.local,
            "SELECT merged_commit FROM merge_requests WHERE id=?1",
            &mr
        )
        .await,
        None,
    );
    let intent = orch
        .db
        .local
        .query_one(
            "SELECT attempt_id FROM merge_attempt_events
         WHERE merge_request_id=?1 AND state='executing' AND json_extract(detail, '$.local')=1",
            params![mr.as_str()],
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        text_column(
            &orch.db.local,
            "SELECT state FROM merge_attempt_events WHERE attempt_id=?1 ORDER BY sequence DESC LIMIT 1",
            &intent,
        ).await.as_deref(),
        Some("executing"),
        "the existing publication intent must remain unsettled",
    );

    // Retry against the same immutable target while the record is still broken.
    assert!(actions::reconcile_pending_landings(&orch).await.is_empty());
    assert_eq!(
        text_column(
            &orch.db.local,
            "SELECT state FROM merge_attempt_events WHERE attempt_id=?1 ORDER BY sequence DESC LIMIT 1",
            &intent,
        ).await.as_deref(),
        Some("executing"),
    );
    assert_eq!(mr_status(&orch.db.local, &mr).await, "open");
    for job in [&child, &queued] {
        assert_eq!(
            text_column(&orch.db.local, "SELECT status FROM jobs WHERE id=?1", job)
                .await
                .as_deref(),
            Some("pending"),
            "a failed MR claim leaves descendants for the recovery cascade",
        );
    }
    orch.db
        .local
        .execute_script("DROP TRIGGER fail_public_landing_record;")
        .await
        .unwrap();
    let outcomes = actions::reconcile_pending_landings(&orch).await;
    assert!(
        outcomes.contains(&actions::LandingRecovery::Recorded(landed.clone())),
        "{outcomes:?}",
    );
    assert_eq!(
        jj_bookmark_commit(&bin, &config_dir, repo.path(), "main"),
        landed
    );
    assert_eq!(mr_status(&orch.db.local, &mr).await, "merged");
    assert_eq!(issue_status(&orch.db.local, &issue).await, "merged");
    assert_eq!(
        text_column(
            &orch.db.local,
            "SELECT merged_commit FROM merge_requests WHERE id=?1",
            &mr
        )
        .await,
        Some(landed),
    );
    assert_eq!(
        text_column(
            &orch.db.local,
            "SELECT state FROM merge_attempt_events WHERE attempt_id=?1 ORDER BY sequence DESC LIMIT 1",
            &intent,
        ).await.as_deref(),
        Some("succeeded"),
    );
    for job in [&child, &queued] {
        assert_eq!(
            text_column(&orch.db.local, "SELECT status FROM jobs WHERE id=?1", job)
                .await
                .as_deref(),
            Some("cancelled"),
            "recovery must run the canonical descendant settlement",
        );
    }
}
