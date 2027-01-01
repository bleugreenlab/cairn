use crate::common;
use crate::pr_actions_fixtures::*;
use cairn_core::internal::effects::types::WorkflowEffect;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::jj;
use cairn_core_base::services::testing::{MockGitClient, MockHttpClient, TestServicesBuilder};
use cairn_core_base::services::HttpResponse;
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use cairn_db::turso::params;
use cairn_pr::actions;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::sync::mpsc::UnboundedReceiver;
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
    jj_cmd(&["new", "main"]);
    std::fs::write(store.join("shared.txt"), "main-advanced\n").unwrap();
    jj_cmd(&["describe", "-m", "main advances shared"]);
    jj_cmd(&["bookmark", "set", "main", "-r", "@"]);
    // WHY: raw jj records the conflict that detached replay would refuse to install.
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
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}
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
        cairn_core::surface_testing::surface_ports(),
    )
    .effect_tx(Some(tx))
    .build();
    (cfg, orch, rx)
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
#[tokio::test]
async fn try_resolve_and_render_are_none_for_non_pr_job() {
    let (_temp, db) = common::migrated_db().await;
    let project = create_project(&db, "np", "/tmp/none").await;
    let issue = create_issue(&db, &project, 1).await;
    let job = create_job(&db, &project, &issue).await;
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
                Ok::<_, cairn_core_base::storage::DbError>((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                ))
            })
        })
        .await
        .unwrap();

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
    cairn_core_base::diff::write_wide_diff_fixture(&workspace);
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
        cairn_core_base::diff::node_cached_diff(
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
        let archived = cairn_core_base::diff::node_base_tip_diff(
            db,
            &job,
            &orch.jj_binary_path,
            &orch.config_dir,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(archived.base_sha, base);
        assert_eq!(archived.tip_sha, head);
        assert_eq!(archived.files.len(), 73);
    }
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
            Ok(cairn_core_base::services::GitOutput {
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
        Some(cairn_core::internal::orchestrator::landing::file_history::LandedRange::new(base, tip)),
        cairn_core::internal::orchestrator::landing::checkout::CheckoutReconciliation::RepairLocalFold,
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
        .respond_to("/pulls/5", pr_response("open", false));
    let (cfg, orch) = orchestrator_with_http(db, http).await;
    let config_dir = cfg.path().join("config");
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
#[cfg(unix)]
#[tokio::test]
async fn repair_pr_action_keeps_the_original_forge_binding() {
    use cairn_core::merge_requests::port::PrPort;
    use cairn_core::models::{ActionRun, ActionRunStatus};
    use std::os::unix::fs::PermissionsExt;

    let Some(bin) = common::jj_bin() else {
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let (_host, origin) = add_fetchable_github_origin(repo.path());
    let project = create_project(&db, "adopt-pr", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    insert_execution(&db, "initial", &project, &issue).await;
    let first = create_job_with_execution(&db, &project, &issue, Some("initial")).await;
    db.execute(
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle, snapshot)
           SELECT 'repair', recipe_id, issue_id, project_id, status, started_at, 2, 'parallel',
                  json_set(snapshot, '$.adoptedBranch', 'feature')
             FROM executions WHERE id = 'initial'",
        (),
    ).await.unwrap();
    let repair = create_job_with_execution(&db, &project, &issue, Some("repair")).await;
    let (cfg, orch) = orchestrator_with_http(db, MockHttpClient::new()).await;
    let db = &orch.db.local;
    let config = cfg.path().join("config");
    provision_jj_merge(&config, repo.path());
    let fake = cfg.path().join("gh");
    std::fs::write(&fake, r#"#!/bin/sh
case "$1:$2" in
    pr:view)
        if test -f .fake-pr-open; then
            printf '%s\n' '{"number":82,"url":"https://github.com/octo/widget/pull/82","state":"OPEN"}'
        else
            echo 'no pull requests found' >&2
            exit 1
        fi ;;
    pr:create)
        test ! -f .fake-pr-open || exit 2
        touch .fake-pr-open
        echo 'https://github.com/octo/widget/pull/82' ;;
    pr:edit)
        test "$3" = 82 || exit 3
        printf '%s\n' "$@" > .fake-pr-edit ;;
    *) exit 4 ;;
esac
"#).unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let _forge = cairn_core::github::cli::testing::serve_origin(repo.path(), fake);

    let action = |execution: &str, job: &str| ActionRun {
        id: format!("pr-{execution}"),
        execution_id: execution.into(),
        recipe_node_id: "pr-1".into(),
        action_config_id: "builtin:pr".into(),
        issue_id: Some(issue.clone()),
        project_id: project.clone(),
        status: ActionRunStatus::Running,
        inputs: None,
        output: None,
        error_message: None,
        started_at: None,
        completed_at: None,
        created_at: 1,
        parent_job_id: Some(job.into()),
        uri_segment: Some("pr-1".into()),
    };
    let inputs = |title: &str, body: &str| {
        [
            ("title".into(), serde_json::json!(title)),
            ("body".into(), serde_json::json!(body)),
        ]
        .into_iter()
        .collect()
    };
    let host = cairn_pr::PrHost;
    let opened = host
        .handle_pr_node(
            &orch,
            &action("initial", &first),
            inputs("Original", "Before"),
        )
        .await
        .unwrap();
    let mr = actions::resolve_mr_context_for_job(db, &first)
        .await
        .unwrap();
    let ws = config.join("feature-ws");
    std::fs::write(ws.join("change.txt"), "repair\n").unwrap();
    jj::seal(&jj::environment(&bin, &config), &ws, "repair", None).unwrap();
    use cairn_core::internal::execution::actions::{complete_action_run, execute_action_node};
    use cairn_core::models::{ExecutionGraphSpec, ExecutionSnapshot};
    let (_, recipe) = ExecutionGraphSpec::compiled_for_test(
        "Branch follow-up",
        serde_json::json!({
            "deliver": {"pr": true, "artifact": {
                "artifact": "repair-result", "confirm": false,
                "schema": {"type": "object", "required": ["outcome", "reason"], "properties": {
                    "outcome": {"type": "string", "enum": ["repaired", "declined"]},
                    "reason": {"type": "string"}
                }}
            }},
            "plan": false, "review": {"rounds": 1}, "team": false
        }),
    );
    let json = text_column(
        db,
        "SELECT snapshot FROM executions WHERE id = ?1",
        "repair",
    )
    .await
    .unwrap();
    let mut snapshot: ExecutionSnapshot = serde_json::from_str(&json).unwrap();
    snapshot.recipe.nodes = recipe.nodes;
    snapshot.recipe.edges = recipe.edges;
    let pr = snapshot
        .recipe
        .nodes
        .iter()
        .find(|node| node.node_type == cairn_core::models::RecipeNodeType::Pr)
        .unwrap();
    let producer = snapshot
        .recipe
        .edges
        .iter()
        .find(|edge| edge.source_handle == "publish" && edge.target_node_id == pr.id)
        .unwrap();
    let review = snapshot
        .recipe
        .edges
        .iter()
        .find(|edge| edge.source_node_id == pr.id && edge.source_handle == "open")
        .unwrap();
    db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = 'repair'",
        params![snapshot.to_json().unwrap()],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET recipe_node_id = ?1, submission_gate = 1 WHERE id = ?2",
        params![producer.source_node_id.as_str(), repair.as_str()],
    )
    .await
    .unwrap();
    let head = jj_bookmark_commit(&bin, &config, repo.path(), "feature");
    db.execute(
        "INSERT INTO artifacts (id, job_id, artifact_type, output_name, data, version,
                                confirmed, written_at_commit, created_at, updated_at)
         VALUES ('repair-result', ?1, 'repair-result', 'repair-result', ?2, 1, 1, ?4, 1, 1),
                ('repair-prose', ?1, 'create-pr', 'create-pr', ?3, 1, 1, ?4, 1, 1)",
        params![
            repair.as_str(),
            r#"{"outcome":"repaired","reason":"Checks fixed"}"#,
            r#"{"title":"Repaired","body":"After"}"#,
            head.as_str()
        ],
    )
    .await
    .unwrap();
    let reviewer = create_job_with_execution(db, &project, &issue, Some("repair")).await;
    db.execute(
        "UPDATE jobs SET status = 'pending', recipe_node_id = ?1 WHERE id = ?2",
        params![review.target_node_id.as_str(), reviewer.as_str()],
    )
    .await
    .unwrap();
    let run = create_action_run(db, &project, "repair", &repair).await;
    db.execute(
        "UPDATE action_runs SET issue_id = ?1, recipe_node_id = ?2, status = 'running' WHERE id = ?3",
        params![issue.as_str(), pr.id.as_str(), run.as_str()],
    )
    .await
    .unwrap();
    let repaired = execute_action_node(&orch, &run, pr).await.unwrap().unwrap();
    assert_eq!(repaired["pr_url"], opened.url);
    assert_ne!(opened.published_head.as_deref(), Some(head.as_str()));
    assert_eq!(repaired["published_head"], head.as_str());
    assert_eq!(git_rev_parse(&origin, "feature"), head);
    complete_action_run(&orch, &run, pr, Some(repaired))
        .await
        .unwrap();
    use cairn_core::internal::execution::advancement::advance_execution_with_actions;
    let launched = advance_execution_with_actions(&orch, "repair")
        .await
        .unwrap();
    assert_eq!(
        launched
            .iter()
            .filter(|job| job.recipe_node_id.as_deref() == Some(review.target_node_id.as_str()))
            .map(|job| job.id.as_str())
            .collect::<Vec<_>>(),
        vec![reviewer.as_str()]
    );
    assert!(!advance_execution_with_actions(&orch, "repair")
        .await
        .unwrap()
        .iter()
        .any(|job| job.recipe_node_id.as_deref() == Some(review.target_node_id.as_str())));
    let submission = cairn_db::storage::pr_submissions::current_for_issue(db, &issue)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(submission.head.execution_id, "repair");
    assert_eq!(submission.head.job_id, repair);
    assert_eq!(submission.head.merge_request_id, mr.mr_id);
    assert_eq!(submission.head.head_oid, head);
    assert_eq!(
        actions::resolve_mr_context_for_job(db, &repair)
            .await
            .unwrap()
            .mr_id,
        mr.mr_id
    );
    assert!(actions::resolve_mr_context_for_job(db, &first)
        .await
        .is_err());
    assert_eq!(
        db.query_opt("SELECT count(*) FROM merge_requests", (), |r| r.i64(0))
            .await
            .unwrap(),
        Some(1),
    );
    for (sql, value) in [
        ("SELECT title FROM merge_requests WHERE id = ?1", "Repaired"),
        ("SELECT body FROM merge_requests WHERE id = ?1", "After"),
        (
            "SELECT head_sha FROM merge_requests WHERE id = ?1",
            head.as_str(),
        ),
    ] {
        assert_eq!(
            text_column(db, sql, &mr.mr_id).await.as_deref(),
            Some(value)
        );
    }
    assert_eq!(
        db.query_opt(
            "SELECT count(*) FROM executions WHERE current_pr_id = ?1",
            params![mr.mr_id.as_str()],
            |r| r.i64(0)
        )
        .await
        .unwrap(),
        Some(2),
    );
    assert_eq!(
        db.query_opt("SELECT count(*) FROM pr_node_port_fires WHERE execution_id = 'repair' AND recipe_node_id = ?1 AND port = 'open'", params![pr.id.as_str()], |r| r.i64(0)).await.unwrap(),
        Some(1),
    );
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

    cairn_pr::close::close_pr_for_job(&orch, &job, None)
        .await
        .unwrap();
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
#[tokio::test]
async fn landing_refuses_a_moved_pin_or_changed_policy_and_preserves_active_review_for_agents() {
    let Some(bin) = common::jj_bin() else {
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let project = create_project(&db, "deferred-safety", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    let execution = "exec-deferred-safety";
    insert_execution(&db, execution, &project, &issue).await;
    let job = create_job_with_execution(&db, &project, &issue, Some(execution)).await;
    let mr = create_local_merge_request(&db, &job, &project, &issue).await;
    let (cfg, orch, _rx) = orchestrator_with_effect_channel(db, MockHttpClient::new()).await;
    let config = cfg.path().join("config");
    provision_jj_merge(&config, repo.path());

    let db = &orch.db.local;
    let base = jj_bookmark_commit(&bin, &config, repo.path(), "main");
    let source = jj_bookmark_commit(&bin, &config, repo.path(), "feature");
    assert_ne!(base, source);
    db.execute(
        "UPDATE merge_requests SET head_sha = ?1 WHERE id = ?2",
        params![base.as_str(), mr.as_str()],
    )
    .await
    .unwrap();
    let land = |id| {
        actions::merge_pr_for_job_preserving_run(
            &orch,
            &job,
            None,
            Some(actions::PrResolutionAttribution::operator_ui()),
            None,
            None,
            Some((id, base.as_str())),
        )
    };
    assert!(land("replaced").await.unwrap_err().contains("replaced"));

    actions::refuse_deferred_merge_policy(&orch, &job, None)
        .await
        .unwrap();
    db.execute(
        "UPDATE projects SET human_base_merge_policy = ?1 WHERE id = ?2",
        params![
            r#"{"version":1,"state":"enabled","approval_enrollment_id":"cae_test"}"#,
            project.as_str()
        ],
    )
    .await
    .unwrap();
    let policy = actions::refuse_deferred_merge_policy(&orch, &job, None)
        .await
        .unwrap_err();
    assert!(policy.contains("approval flow"), "{policy}");
    let error = land(mr.as_str()).await.unwrap_err();
    assert!(error.contains(&policy), "{error}");
    db.execute(
        "UPDATE projects SET human_base_merge_policy = ?1 WHERE id = ?2",
        params![r#"{"version":1,"state":"disabled"}"#, project.as_str()],
    )
    .await
    .unwrap();

    db.execute(
        "UPDATE merge_requests SET head_sha = ?1 WHERE id = ?2",
        params![source.as_str(), mr.as_str()],
    )
    .await
    .unwrap();
    let error = land(mr.as_str()).await.unwrap_err();
    assert!(error.contains("armed head"), "{error}");
    assert_eq!(mr_status(db, &mr).await, "open");
    assert_eq!(jj_bookmark_commit(&bin, &config, repo.path(), "main"), base);

    let review = seed_active_review(db, &project, &issue, execution, &source).await;

    let refused = actions::merge_pr_for_job_preserving_run(
        &orch,
        &job,
        None,
        Some(actions::PrResolutionAttribution::agent(
            "cairn://p/deferred-safety/1/1/builder".to_string(),
        )),
        None,
        None,
        None,
    )
    .await
    .unwrap_err();
    assert!(refused.contains("merge_when_ready"), "{refused}");
    assert_eq!(
        text_column(db, "SELECT status FROM jobs WHERE id = ?1", &review)
            .await
            .as_deref(),
        Some("running")
    );
    assert_eq!(mr_status(db, &mr).await, "open");

    actions::merge_pr_for_operator(
        &orch,
        &job,
        None,
        Some(actions::PrResolutionAttribution::operator_ui()),
    )
    .await
    .unwrap();
    assert_eq!(mr_status(db, &mr).await, "merged");
}

#[tokio::test]
async fn a_reserved_base_refuses_every_merger_but_the_operator() {
    let Some(bin) = common::jj_bin() else {
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let project = create_project(&db, "reserved", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    let execution = "exec-reserved";
    insert_execution(&db, execution, &project, &issue).await;
    let job = create_job_with_execution(&db, &project, &issue, Some(execution)).await;
    let mr = create_local_merge_request(&db, &job, &project, &issue).await;
    let (cfg, orch, _rx) = orchestrator_with_effect_channel(db, MockHttpClient::new()).await;
    let config = cfg.path().join("config");
    provision_jj_merge(&config, repo.path());
    let db = &orch.db.local;
    let source = jj_bookmark_commit(&bin, &config, repo.path(), "feature");
    let base = jj_bookmark_commit(&bin, &config, repo.path(), "main");
    seed_active_review(db, &project, &issue, execution, &source).await;
    reserve_base_merges(db, &project).await;
    db.execute(
        "UPDATE projects SET human_base_merge_policy = ?1 WHERE id = ?2",
        params![
            r#"{"version":1,"state":"enabled","approval_enrollment_id":"cae_test"}"#,
            project.as_str()
        ],
    )
    .await
    .unwrap();

    let agent = actions::PrResolutionAttribution::agent("cairn://p/reserved/1/1/builder".into());
    let recipe = actions::PrResolutionAttribution::internal("recipe-merge-action", "action");
    let device = cairn_core_base::merge_requests::testing::merged_from_an_enrolled_device;
    let tablet = device(cairn_common::identity::KeyBacking::PrivateFile);
    for merged_by in [Some(agent.clone()), Some(recipe), Some(tablet), None] {
        let refused = actions::merge_pr_for_job(&orch, &job, None, merged_by, None)
            .await
            .unwrap_err();
        assert!(refused.contains("tell the operator"), "{refused}");
        assert!(!refused.contains("merge_when_ready"), "{refused}");
    }
    let states = db
        .query_all("SELECT state FROM merge_attempt_events", (), |row| {
            row.text(0)
        })
        .await
        .unwrap();
    assert_eq!(states, ["violation"; 4], "no approval was asked for");
    assert!(
        actions::refuse_deferred_merge_policy(&orch, &job, Some(&agent))
            .await
            .unwrap_err()
            .contains("tell the operator")
    );
    let operator = actions::PrResolutionAttribution::operator_ui();
    assert!(
        actions::refuse_deferred_merge_policy(&orch, &job, Some(&operator))
            .await
            .unwrap_err()
            .contains("approval flow"),
        "the operator still answers to the phone"
    );
    assert_eq!(mr_status(db, &mr).await, "open");
    assert_eq!(jj_bookmark_commit(&bin, &config, repo.path(), "main"), base);

    let live = actions::render_live_pr_section(&orch, &job, "cairn://pr", false, None)
        .await
        .unwrap();
    assert!(live.contains("tell the operator"), "{live}");
    assert!(!live.contains("action:\"merge"), "{live}");

    db.execute(
        "UPDATE projects SET human_base_merge_policy = ?1 WHERE id = ?2",
        params![r#"{"version":1,"state":"disabled"}"#, project.as_str()],
    )
    .await
    .unwrap();
    let mac = device(cairn_common::identity::KeyBacking::OsBacked);
    actions::merge_pr_for_operator(&orch, &job, None, Some(mac))
        .await
        .unwrap();
    assert_eq!(mr_status(db, &mr).await, "merged");
}

#[tokio::test]
async fn reserving_the_base_stops_an_agents_merge_already_under_way() {
    let Some(bin) = common::jj_bin() else {
        return;
    };
    for (key, operator) in [("underway-agent", false), ("underway-operator", true)] {
        let (_temp, db) = common::migrated_db().await;
        let repo = temp_jj_project();
        let project = create_project(&db, key, repo.path().to_str().unwrap()).await;
        let issue = create_issue(&db, &project, 1).await;
        let execution = format!("exec-{key}");
        insert_execution(&db, &execution, &project, &issue).await;
        let job = create_job_with_execution(&db, &project, &issue, Some(&execution)).await;
        let mr = create_local_merge_request(&db, &job, &project, &issue).await;
        let (cfg, orch, _rx) = orchestrator_with_effect_channel(db, MockHttpClient::new()).await;
        let config = cfg.path().join("config");
        provision_jj_merge(&config, repo.path());
        let db = &orch.db.local;
        let base = jj_bookmark_commit(&bin, &config, repo.path(), "main");

        let store = jj::project_store_dir(&config, repo.path());
        let held = orch
            .reserve_branches(
                &store,
                &["main"],
                "another landing",
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        let attribution = if operator {
            actions::PrResolutionAttribution::operator_ui()
        } else {
            actions::PrResolutionAttribution::agent(format!("cairn://p/{key}/1/1/builder"))
        };
        let merging = cairn_common::task::spawn({
            let (orch, job) = (orch.clone(), job.clone());
            async move { actions::merge_pr_for_job(&orch, &job, None, Some(attribution), None).await }
        });
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while db
                .query_opt_i64("SELECT 1 FROM merge_attempt_events LIMIT 1", ())
                .await
                .unwrap()
                .is_none()
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the merge passes its first gate");
        reserve_base_merges(db, &project).await;
        drop(held);

        let merged = merging.await.unwrap();
        let landed = jj_bookmark_commit(&bin, &config, repo.path(), "main");
        if operator {
            merged.unwrap();
            assert_ne!(landed, base);
        } else {
            assert_eq!(landed, base, "{merged:?}");
            let refused = merged.unwrap_err();
            assert!(refused.contains("tell the operator"), "{refused}");
            assert_eq!(mr_status(db, &mr).await, "open");
        }
    }
}

pub(super) async fn seed_active_review(
    db: &LocalDb,
    project: &str,
    issue: &str,
    execution: &str,
    head: &str,
) -> String {
    use cairn_core::models::{
        ExecutionSnapshot, RecipeFile, RecipeSnapshot, TriggerContext, TriggerType,
    };
    let recipe = RecipeFile::from_yaml(include_str!(
        "../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"
    ))
    .unwrap()
    .into_recipe(Some("default".into()), None);
    let reviewer = recipe
        .nodes
        .iter()
        .find(|node| {
            node.agent_config
                .as_ref()
                .and_then(|config| config.agent_config_id.as_deref())
                == Some("pr-review")
        })
        .unwrap()
        .id
        .clone();
    let snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: recipe.id,
            name: recipe.name,
            description: recipe.description,
            trigger: recipe.trigger,
            nodes: recipe.nodes,
            edges: recipe.edges,
        },
        Default::default(),
        Default::default(),
        TriggerContext {
            issue_id: Some(issue.to_string()),
            project_id: project.to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
        params![snapshot.to_json().unwrap(), execution],
    )
    .await
    .unwrap();
    let job = create_job_with_execution(db, project, issue, Some(execution)).await;
    db.execute(
        "UPDATE jobs SET recipe_node_id = ?1, node_name = 'review', status = 'running',
             review_anchor_round = 1, review_anchor_head = ?2 WHERE id = ?3",
        params![reviewer.as_str(), head, job.as_str()],
    )
    .await
    .unwrap();
    job
}

const SLOW_LANE_CONFIG: &str = "checks:
  slow-lane:
    command: \"true\"
    when: review
";

async fn merge_attributed(key: &str, agent: bool) -> (String, Vec<String>, String, [TempDir; 3]) {
    let (temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    commit_to_project(repo.path(), ".cairn/config.yaml", SLOW_LANE_CONFIG);
    let project = create_project(&db, key, repo.path().to_str().unwrap()).await;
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
        let reply = actions::merge_pr_for_job_preserving_run(
            &orch,
            &job,
            None,
            Some(attribution),
            None,
            Some("run-merging"),
            None,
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
    let bin = common::jj_bin().unwrap();
    let landed = jj_bookmark_commit(&bin, &cfg.path().join("config"), repo.path(), "main");
    assert_reply_names_landing(&orch.db.local, &mr, &reply, "main", &landed).await;
    (reply, notices, stored, [temp, repo, cfg])
}

async fn assert_reply_names_landing(
    db: &LocalDb,
    mr: &str,
    reply: &str,
    target: &str,
    landed: &str,
) {
    assert!(
        reply.starts_with(&format!(
            "PR merged successfully: `{target}` received `{}`.\n",
            &landed[..12]
        )),
        "{target} is at {landed}: {reply}"
    );
    assert_eq!(
        text_column(
            db,
            "SELECT merged_commit FROM merge_requests WHERE id = ?1",
            mr
        )
        .await
        .as_deref(),
        Some(landed)
    );
}

#[tokio::test]
async fn a_fast_forward_merge_reply_names_the_commit_its_integration_branch_received() {
    let Some(bin) = common::jj_bin() else {
        eprintln!("skipping a_fast_forward_merge_reply_names_the_commit_its_integration_branch_received: jj not resolvable");
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let project = create_project(&db, "mff", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    insert_execution(&db, "exec-mff", &project, &issue).await;
    let job = create_job_with_execution(&db, &project, &issue, Some("exec-mff")).await;
    let mr = create_local_merge_request(&db, &job, &project, &issue).await;
    db.execute(
        "UPDATE merge_requests SET target_branch = 'agent/integration' WHERE id = ?1",
        (mr.clone(),),
    )
    .await
    .unwrap();
    let (cfg, orch, _rx) = orchestrator_with_effect_channel(db, MockHttpClient::new()).await;
    let config_dir = cfg.path().join("config");
    provision_jj_merge(&config_dir, repo.path());
    common::provision_jj_workspace(
        &config_dir,
        repo.path(),
        &config_dir.join("integration-ws"),
        "agent/integration",
    );
    let source = jj_bookmark_commit(&bin, &config_dir, repo.path(), "feature");
    reserve_base_merges(&orch.db.local, &project).await;

    let reply = actions::merge_pr_for_job(&orch, &job, None, None, None)
        .await
        .unwrap();

    let landed = jj_bookmark_commit(&bin, &config_dir, repo.path(), "agent/integration");
    assert_eq!(landed, source, "the landing fast-forwards, not squashes");
    assert_reply_names_landing(&orch.db.local, &mr, &reply, "agent/integration", &landed).await;
}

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
        agent_reply.contains("Merged without verdicts from: slow-lane (tenet 1586"),
        "{agent_reply}"
    );

    let (operator_reply, notices, operator_stored, _operator_dirs) =
        merge_attributed("lanes-operator", false).await;
    assert!(
        operator_reply.starts_with("PR merged successfully"),
        "{operator_reply}"
    );
    assert!(!operator_reply.contains("Branch lanes"), "{operator_reply}");
    assert!(!operator_reply.contains("tenet 1586"), "{operator_reply}");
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
            Ok(cairn_core_base::services::GitOutput {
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
