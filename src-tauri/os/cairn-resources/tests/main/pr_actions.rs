//! The pr_actions tests that need more than the PR host: those that reach the
//! resource surface, and those whose resolution cascade stops a live terminal
//! through the callback surface. The rest stay in cairn-pr's
//! `tests/main/pr_actions.rs`.

use crate::common;
use crate::pr_actions_fixtures::*;
use cairn_core::internal::jj;
use cairn_core::internal::services::testing::{MockGitClient, MockHttpClient};
use cairn_core::internal::storage::RowExt;
use cairn_db::turso::params;
use cairn_pr::actions;
use std::process::Command;

/// The composed public merge: the PR artifact's `action:merge` patch, through
/// the same write handler an agent or the operator calls. Origin accepts the
/// landing, and the store then refuses to record it, so the store's `main` is
/// left stale. That fault comes from an origin `post-receive` hook, which runs
/// only after receive-pack accepted the update: it writes an unreadable
/// unrecorded-recovery marker, and the post-push writer admission refuses on
/// it. The caller must still be told the merge LANDED, and the issue must
/// settle. That settlement covers the full live-work mix and an open check
/// request the producer filed. The request is cancelled and reported by its
/// canonical URI, and the caller and the issue's `Resolved` attention fact
/// receive the one same report. The control is an open request filed from
/// another issue's node: the settlement census never enumerates it, so it
/// stays queued and uncancelled, and neither copy of the report names it.
#[cfg(unix)]
#[tokio::test]
async fn public_merge_artifact_settles_an_open_check_request_when_origin_lands_but_local_recording_fails(
) {
    composed_public_merge(false).await;
}

/// The control for the composed merge: the same fixture, merge and fault with
/// the producer's request made uncancellable by a test-only trigger that
/// ignores every update to its row. Each detector the composed test relies on
/// must see the missing cancellation independently: the row stays queued with
/// no cancel recorded, and neither the caller's report nor the resolution
/// fact's carries the `cancelled` entry. Both name the request as cleanup
/// pending instead.
#[cfg(unix)]
#[tokio::test]
async fn public_merge_artifact_control_detects_a_disabled_check_request_cancellation() {
    composed_public_merge(true).await;
}

#[cfg(unix)]
async fn composed_public_merge(disable_cancel: bool) {
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core::internal::orchestrator::AttentionFact;
    use cairn_mcp::handlers::write::handle_write;
    use std::os::unix::fs::PermissionsExt;

    let Some(bin) = common::jj_bin() else {
        eprintln!("skipping the composed public merge (disable_cancel={disable_cancel}): jj not resolvable");
        return;
    };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let (_origin_dir, origin) = add_fetchable_github_origin(repo.path());
    insert_github_app(&db).await;
    let project = create_project(&db, "gh", repo.path().to_str().unwrap()).await;
    let issue = create_issue(&db, &project, 1).await;
    insert_execution(&db, "exec-gh", &project, &issue).await;
    let job = create_job_with_execution(&db, &project, &issue, Some("exec-gh")).await;
    let mr = create_merge_request(&db, &job, &project, &issue, 5).await;
    let (task, queued) = attach_merge_live_work(&db, &project, &issue, &job).await;
    // The completed producer is the requester: it is never stopped, so only
    // the resolution's own request settlement can cancel its request.
    let other_issue = create_issue(&db, &project, 2).await;
    let other_job = create_job(&db, &project, &other_issue).await;
    for (id, requester) in [
        ("merge-open-check", job.as_str()),
        ("other-issue-check", other_job.as_str()),
    ] {
        db.execute(
            "INSERT INTO check_requests(id,project_id,suite,subject_job_id,consumer,requester_ref,
                requester_job_id,priority,state,accepted_at_ms,state_since_ms,updated_ms)
             VALUES(?1,?2,'rust-tests',?3,'requested','operator',?3,'review_check','queued',1,1,1)",
            params![id, project.as_str(), requester],
        )
        .await
        .unwrap();
    }
    // A raw insert is not a writer: give each requester the count it carries.
    cairn_db::stored_status::jobs::seed_from_sources_for_test(&db)
        .await
        .unwrap();
    if disable_cancel {
        db.execute_script(
            "CREATE TRIGGER disable_merge_check_cancel BEFORE UPDATE ON check_requests
             WHEN OLD.id = 'merge-open-check' BEGIN SELECT RAISE(IGNORE); END;",
        )
        .await
        .unwrap();
    }
    // Each request is addressed by the number it took within the project, in
    // the order inserted above.
    let request_uri = "cairn://p/gh/check-requests/1";
    let control_uri = "cairn://p/gh/check-requests/2";

    let http = MockHttpClient::new()
        .respond_to("access_tokens", token_response())
        .respond_to("/git/refs/heads/feature", merge_response(200))
        .respond_to("/pulls/5/reviews", empty_array_response())
        .respond_to("/check-runs", check_runs_response())
        .respond_to("/pulls/5", pr_response("closed", true));
    // Recovery releases the landing pin once it records the landing.
    let mut git = MockGitClient::new();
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
    let (cfg, orch) = orchestrator_with_http_and_git(db, http, git).await;
    let config_dir = cfg.path().join("config");
    provision_jj_merge(&config_dir, repo.path());
    let base_before = jj_bookmark_commit(&bin, &config_dir, repo.path(), "main");
    assert_eq!(git_rev_parse(&origin, "main"), base_before);

    let marker = jj::project_store_dir(&config_dir, repo.path())
        .join(".jj")
        .join("cairn-unrecorded-recoveries.json");
    let hook = origin.join("hooks").join("post-receive");
    std::fs::create_dir_all(hook.parent().unwrap()).unwrap();
    std::fs::write(
        &hook,
        format!(
            "#!/bin/sh\nif grep -q ' refs/heads/main$'; then printf 'not a recovery record' > '{}'; fi\n",
            marker.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut attention = orch.attention_changed.subscribe();
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: std::env::temp_dir().to_string_lossy().to_string(),
        run_id: None,
        tool: "write".to_string(),
        payload: serde_json::json!({
            "changes": [{
                "target": "cairn://p/gh/1/1/builder/create-pr",
                "mode": "patch",
                "payload": {"action": "merge"}
            }]
        }),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    let raw = handle_write(&orch, &request).await;
    let written: serde_json::Value = serde_json::from_str(&raw).expect(&raw);
    assert!(
        written["failures"].as_array().is_none_or(Vec::is_empty),
        "a landing origin accepted is never refused: {raw}"
    );
    let reply = written["applied"][0]["summary"]
        .as_str()
        .unwrap_or_else(|| panic!("the merge answers its caller: {raw}"));

    // Origin took the landing; the store's own `main` was never moved to it.
    assert!(marker.exists(), "the fault fired after origin's acceptance");
    let landed = git_rev_parse(&origin, "main");
    assert_ne!(landed, base_before, "origin's `main` holds the landing");
    assert_eq!(
        jj_bookmark_commit(&bin, &config_dir, repo.path(), "main"),
        base_before,
        "the store's `main` is stale: recording the landing locally failed"
    );
    assert!(reply.contains("PR merged successfully"), "{reply}");
    assert!(
        reply.contains("Merge landed on origin; local recording pending"),
        "the caller is told the merge LANDED: {reply}"
    );
    assert!(
        reply.contains("Do not retry the merge"),
        "the caller is warned off a second landing: {reply}"
    );
    assert!(!reply.contains("Merge postcondition failed"), "{reply}");
    assert!(
        !reply.contains("source branch is intact; retry the merge"),
        "{reply}"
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
        Some(landed.clone()),
        "the merge is recorded at the commit origin accepted"
    );
    assert_merge_live_work_settled(&orch.db.local, &job, &task, &queued).await;

    // The producer's request settled; the other issue's did not.
    let settled = if disable_cancel {
        "queued:0"
    } else {
        "cancelled:1"
    };
    for (id, expected) in [
        ("merge-open-check", Some(settled)),
        ("other-issue-check", Some("queued:0")),
    ] {
        assert_eq!(
            text_column(
                &orch.db.local,
                "SELECT state || ':' || (cancel_requested_by IS NOT NULL)
                 FROM check_requests WHERE id=?1",
                id,
            )
            .await
            .as_deref(),
            expected,
            "{id}"
        );
    }
    let entry_line = |report: &str, outcome: &str| {
        let entry = format!("- {request_uri}: {outcome}");
        report
            .lines()
            .any(|line| line == entry || line.starts_with(&format!("{entry} (")))
    };
    let (reported, unreported) = if disable_cancel {
        ("cleanup pending", "cancelled")
    } else {
        ("cancelled", "cleanup pending")
    };
    assert_eq!(
        (entry_line(reply, reported), entry_line(reply, unreported)),
        (true, false),
        "the caller's report names the request by its canonical URI as {reported}: {reply}"
    );
    assert!(!reply.contains(control_uri), "{reply}");

    // The issue's resolution attention fact carries the very same report.
    let mut settlement = None;
    loop {
        match attention.try_recv() {
            Ok(event) if event.issue_id == issue => {
                if let AttentionFact::Resolved {
                    final_status,
                    settlement: report,
                } = event.fact
                {
                    assert_eq!(final_status.to_string(), "merged");
                    assert!(settlement.is_none(), "the resolution is announced once");
                    settlement = Some(report.expect("the resolution carries its settlement"));
                }
            }
            Ok(_) | Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_)) => {}
            Err(_) => break,
        }
    }
    let settlement = settlement.expect("the merge announces its resolution");
    assert_eq!(
        (
            entry_line(&settlement, reported),
            entry_line(&settlement, unreported)
        ),
        (true, false),
        "the resolution fact names the request as {reported}: {settlement}"
    );
    assert!(!settlement.contains(control_uri), "{settlement}");
    assert!(
        reply.contains(settlement.trim_end()),
        "the caller and the resolution fact receive one report:\ncaller: {reply}\nfact: {settlement}"
    );

    // Recording is left to publication-intent recovery: the intent origin
    // accepted stays executing until the store records the landing.
    let intent = orch
        .db
        .local
        .query_one(
            "SELECT attempt_id FROM merge_attempt_events
             WHERE merge_request_id=?1 AND state='executing'
               AND json_extract(detail, '$.local')=0
               AND json_extract(detail, '$.publication.landingCommit')=?2",
            params![mr.as_str(), landed.as_str()],
            |row| row.text(0),
        )
        .await
        .unwrap();
    let intent_state = || {
        text_column(
            &orch.db.local,
            "SELECT state FROM merge_attempt_events WHERE attempt_id=?1
             ORDER BY sequence DESC LIMIT 1",
            &intent,
        )
    };
    assert_eq!(
        intent_state().await.as_deref(),
        Some("executing"),
        "an accepted publication the store has not recorded is not journaled accepted"
    );
    std::fs::remove_file(&marker).unwrap();
    let outcomes = actions::reconcile_pending_landings(&orch).await;
    assert_eq!(
        jj_bookmark_commit(&bin, &config_dir, repo.path(), "main"),
        landed,
        "recovery records origin's landing in the store: {outcomes:?}"
    );
    assert_eq!(
        intent_state().await.as_deref(),
        Some("succeeded"),
        "{outcomes:?}"
    );
    assert_eq!(
        git_rev_parse(&origin, "main"),
        landed,
        "nothing landed twice"
    );
}

const ARCHIVE_EXECUTION: &str = "exec-landed-archive";
const ARCHIVE_EVENT: &str = r#"{"content":[{"type":"text","text":"Changed change.txt"}]}"#;
const ARCHIVE_DIFF: &str = "cairn://p/archive/1/1/builder/diff?view=patch";

async fn seed_landing_archive_job(
    db: &cairn_core::internal::storage::LocalDb,
    repo: &std::path::Path,
) -> (String, String, String) {
    let project = create_project(db, "archive", repo.to_str().unwrap()).await;
    let issue = create_issue(db, &project, 1).await;
    insert_execution(db, ARCHIVE_EXECUTION, &project, &issue).await;
    let job = create_job_with_execution(db, &project, &issue, Some(ARCHIVE_EXECUTION)).await;
    db.execute(
        "UPDATE jobs SET uri_segment='builder' WHERE id=?1",
        params![job.as_str()],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO runs(id, job_id, project_id, issue_id, status, created_at, updated_at)
         VALUES ('run-archive', ?1, ?2, ?3, 'exited', 1, 1)",
        params![job.as_str(), project.as_str(), issue.as_str()],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
         VALUES ('archive-event', 'run-archive', 1, 1, 'assistant', ?1, 1)",
        params![ARCHIVE_EVENT],
    )
    .await
    .unwrap();
    (project, issue, job)
}

fn archive_git(repo: &std::path::Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .current_dir(repo)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn git_patch(repo: &std::path::Path, base: &str, tip: &str) -> String {
    archive_git(
        repo,
        &[
            "diff",
            "--no-ext-diff",
            "--no-color",
            "--abbrev=7",
            base,
            tip,
        ],
    )
}

fn expected_landing_patch(repo: &std::path::Path, base: &str, tip: &str) -> String {
    let patch = git_patch(repo, base, tip);
    assert_eq!(
        patch
            .lines()
            .filter(|line| line.starts_with("diff --git "))
            .collect::<Vec<_>>(),
        ["diff --git a/change.txt b/change.txt"]
    );
    assert!(patch.contains("\n+feature change\n"), "{patch}");
    patch
}

async fn assert_landing_patch(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    expected: &str,
) {
    use cairn_mcp::handlers::read::batch::testing::read_batch_text;

    let read = read_batch_text(orch, serde_json::json!([ARCHIVE_DIFF])).await;
    let start = read
        .find("diff --git ")
        .unwrap_or_else(|| panic!("no patch in /diff:\n{read}"));
    let patch = read[start..].split("\n\n").next().unwrap();
    assert_eq!(
        patch.trim_end_matches('\n'),
        expected.trim_end_matches('\n'),
        "{read}"
    );
}

async fn assert_landing_history(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    expected_base: &str,
    expected_tip: &str,
) {
    let db = &orch.db.local;
    let (base, tip) = db
        .query_one(
            "SELECT base_sha, tip_sha FROM execution_history WHERE execution_id=?1",
            params![ARCHIVE_EXECUTION],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .expect("issue teardown must write execution_history");
    assert_eq!(
        (base.as_str(), tip.as_str()),
        (expected_base, expected_tip),
        "the stored history must name the landed delta without the diff fallback"
    );
    assert_eq!(
        text_column(
            db,
            "SELECT storage_mode FROM events WHERE id=?1",
            "archive-event"
        )
        .await
        .as_deref(),
        Some("zstd"),
    );
    let restored = cairn_db::storage::events::history::HistoryReader::new(db)
        .run_event_by_sequence("run-archive", 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.event.data, ARCHIVE_EVENT);
}

/// Block the background checkout repair, which runs before archive and branch
/// retirement. The merge itself only needs the clean-checkout gate to pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn landed_archive_survives_public_landing_teardown() {
    let Some(bin) = common::jj_bin() else { return };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let (project, issue, job) = seed_landing_archive_job(&db, repo.path()).await;
    let mr = create_merge_request(&db, &job, &project, &issue, 5).await;
    db.execute("UPDATE merge_requests SET is_local=1, github_pr_number=NULL, github_pr_url=NULL WHERE id=?1", params![mr.as_str()]).await.unwrap();

    let (repair_entered, repair_started) = tokio::sync::oneshot::channel();
    let (resume_repair, repair_blocked) = std::sync::mpsc::channel();
    let mut repair_entered = Some(repair_entered);
    let mut git = MockGitClient::new();
    git.expect_run()
        .withf(|_, args| args == &["symbolic-ref", "--quiet", "HEAD"])
        .times(1)
        .returning(move |_, _| {
            repair_entered.take().unwrap().send(()).unwrap();
            repair_blocked.recv().map_err(|error| error.to_string())?;
            Ok(cairn_core::internal::services::GitOutput {
                success: true,
                stdout: "refs/heads/main\n".to_string(),
                stderr: String::new(),
            })
        });
    let (cfg, orch) = orchestrator_with_http_and_git(db, MockHttpClient::new(), git).await;
    let config = cfg.path().join("config");
    provision_jj_merge(&config, repo.path());
    let bookmark = |name| jj_bookmark_commit(&bin, &config, repo.path(), name);
    let base = bookmark("main");
    let original_source = bookmark("feature");

    actions::merge_pr_for_job(&orch, &job, None, None, None)
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(15), repair_started)
        .await
        .expect("background reconciliation did not start")
        .unwrap();
    let landed = bookmark("main");
    assert_ne!(landed, original_source);
    assert_eq!(
        bookmark("feature"),
        landed,
        "landing advances both bookmarks"
    );
    assert_eq!(
        text_column(&orch.db.local, "SELECT json_extract(detail, '$.publication.targetBefore') FROM merge_attempt_events WHERE merge_request_id=?1 AND state='executing'", &mr).await.as_deref(),
        Some(base.as_str())
    );
    assert_eq!(
        text_column(
            &orch.db.local,
            "SELECT base_sha FROM execution_history WHERE execution_id=?1",
            ARCHIVE_EXECUTION
        )
        .await,
        None,
    );
    let expected = expected_landing_patch(repo.path(), &base, &landed);
    assert_landing_patch(&orch, &expected).await;
    resume_repair.send(()).unwrap();

    // The source bookmark's retirement, not elapsed time, proves that the
    // production reconciliation passed the archive step.
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while !bookmark("feature").is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the landing did not retire the feature bookmark");
    assert_landing_history(&orch, &base, &landed).await;
    assert_landing_patch(&orch, &expected).await;
}

#[tokio::test]
async fn landed_archive_survives_external_refresh_and_later_target_advance() {
    let Some(bin) = common::jj_bin() else { return };
    let (_temp, db) = common::migrated_db().await;
    let repo = temp_jj_project();
    let (_origin_dir, _origin) = add_fetchable_github_origin(repo.path());
    insert_github_app(&db).await;
    let (project, issue, job) = seed_landing_archive_job(&db, repo.path()).await;
    let mr = create_merge_request(&db, &job, &project, &issue, 5).await;

    let cfg = tempfile::tempdir().unwrap();
    let config = cfg.path().join("config");
    provision_jj_merge(&config, repo.path());
    let bookmark = |name| jj_bookmark_commit(&bin, &config, repo.path(), name);
    let base = bookmark("main");
    let original_source = bookmark("feature");
    let record_external_commit = |file: &str, content: &str, message: &str| {
        std::fs::write(repo.path().join(file), content).unwrap();
        archive_git(repo.path(), &["add", "--", file]);
        archive_git(repo.path(), &["commit", "-qm", message]);
        archive_git(repo.path(), &["push", "-q", "origin", "main"]);
        let tip = git_rev_parse(repo.path(), "HEAD");
        let store = jj::project_store_dir(&config, repo.path());
        jj::import_git(&jj::environment(&bin, &config), &store).unwrap();
        assert_eq!(bookmark("main"), tip, "store must see the external target");
        tip
    };

    let landed = record_external_commit("change.txt", "feature change\n", "GitHub squash");
    assert_ne!(
        landed, original_source,
        "GitHub installs a different commit with the same change"
    );
    assert_eq!(
        archive_git(repo.path(), &["rev-list", "--parents", "-n", "1", &landed]).trim(),
        format!("{landed} {base}"),
    );
    let http = MockHttpClient::new()
        .respond_to("access_tokens", token_response())
        .respond_to("/pulls/5/reviews", empty_array_response())
        .respond_to("/check-runs", check_runs_response())
        .respond_to(
            "/pulls/5",
            cairn_core::internal::services::HttpResponse::new(
                200,
                serde_json::to_vec(&serde_json::json!({
                    "title": "External squash",
                    "state": "closed",
                    "draft": false,
                    "mergeable": null,
                    "mergeable_state": "unknown",
                    "additions": 1,
                    "deletions": 0,
                    "merged": true,
                    "merge_commit_sha": landed,
                    "head": { "sha": original_source },
                    "base": { "sha": base },
                }))
                .unwrap(),
            ),
        );
    let mut git = MockGitClient::new();
    // The fixture installs and imports each remote update itself. Do not let
    // refresh's detached fetch race the deliberate second target advance.
    git.expect_fetch_origin_branch()
        .returning(|_, _| Err("external target already installed by the fixture".to_string()));
    git.expect_remote_get_url()
        .returning(|repo| Ok(archive_git(repo, &["remote", "get-url", "origin"])));
    git.expect_run()
        .withf(|_, args| args == &["symbolic-ref", "--quiet", "HEAD"])
        .returning(|_, _| {
            Ok(cairn_core::internal::services::GitOutput {
                success: true,
                stdout: "refs/heads/main\n".to_string(),
                stderr: String::new(),
            })
        });
    let orch = orchestrator_with_http_and_git_at(db, http, git, &cfg);

    let cache = actions::refresh_pr_for_job(&orch, &job).await.unwrap();
    assert_eq!(cache.state.to_string(), "MERGED");
    assert_eq!(
        text_column(
            &orch.db.local,
            "SELECT merged_commit FROM merge_requests WHERE id=?1",
            &mr
        )
        .await
        .as_deref(),
        Some(landed.as_str())
    );
    assert_eq!(
        text_column(
            &orch.db.local,
            "SELECT event_id FROM merge_attempt_events WHERE merge_request_id=?1 LIMIT 1",
            &mr
        )
        .await,
        None,
        "an observed external squash has no Cairn publication journal",
    );

    let later =
        record_external_commit("unrelated.txt", "unrelated target work\n", "advance target");
    assert_eq!(git_rev_parse(repo.path(), "main^"), landed);
    assert_ne!(later, landed);
    assert_eq!(bookmark("feature"), original_source);
    let expected = expected_landing_patch(repo.path(), &base, &landed);
    assert_landing_patch(&orch, &expected).await;
    // A missed teardown can be retried after the sweep has already archived
    // all full events without having a branch range.
    let db = &orch.db.local;
    db.execute(
        "UPDATE issues SET completed_at=1 WHERE id=?1",
        params![issue.as_str()],
    )
    .await
    .unwrap();
    let sweep = cairn_core::archival::sweep::run_archival_sweep(db)
        .await
        .unwrap();
    assert_eq!((sweep.executions, sweep.failed), (1, 0));
    assert_eq!(
        text_column(
            db,
            "SELECT storage_mode FROM events WHERE id=?1",
            "archive-event"
        )
        .await
        .as_deref(),
        Some("zstd"),
    );
    assert_eq!(
        text_column(
            db,
            "SELECT base_sha FROM execution_history WHERE execution_id=?1",
            ARCHIVE_EXECUTION
        )
        .await,
        None,
    );
    // Another issue still needs the old source as its PR target. Retirement
    // must leave that bookmark in place without letting it mask this archive.
    let dependent_issue = create_issue(db, &project, 2).await;
    let dependent_job = create_job(db, &project, &dependent_issue).await;
    let dependent_mr =
        create_merge_request(db, &dependent_job, &project, &dependent_issue, 6).await;
    db.execute(
        "UPDATE merge_requests SET source_branch='dependent', target_branch='feature' WHERE id=?1",
        params![dependent_mr.as_str()],
    )
    .await
    .unwrap();
    let ctx = actions::resolve_merge_mr_context_for_job(db, &job)
        .await
        .unwrap();
    // Refresh records the resolution. Reconciliation is the production entry
    // point that tears down a resolved PR's issue; the landing range is not
    // passed in here because no Cairn publication produced one.
    let generation = db
        .query_opt_i64(
            "SELECT resolution_generation FROM issues WHERE id = ?1",
            (issue.clone(),),
        )
        .await
        .unwrap();
    actions::reconcile_after_merge(
        orch.clone(),
        orch.db.local.clone(),
        ctx,
        None,
        cairn_core::internal::orchestrator::landing::checkout::CheckoutReconciliation::RepairLocalFold,
        generation,
    )
    .await;
    assert_eq!(bookmark("feature"), original_source);
    assert_eq!(bookmark("main"), later);
    assert_landing_history(&orch, &base, &landed).await;
    let resolved =
        cairn_core::diff::resolve_node_range(db, &job, &orch.jj_binary_path, &orch.config_dir)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        (resolved.base_sha, resolved.tip_sha),
        (base.clone(), landed)
    );
    assert_landing_patch(&orch, &expected).await;

    // With genuinely new work on that same bookmark, the node is live again.
    let workspace = config.join("feature-ws");
    std::fs::write(workspace.join("new-work.txt"), "new feature work\n").unwrap();
    jj::seal(
        &jj::environment(&bin, &config),
        &workspace,
        "new work on retained bookmark",
        None,
    )
    .unwrap();
    let new_tip = bookmark("feature");
    assert_ne!(new_tip, original_source);
    let live_patch = git_patch(repo.path(), &base, &new_tip);
    assert!(live_patch.contains("\n+new feature work\n"), "{live_patch}");
    assert_landing_patch(&orch, &live_patch).await;
}

/// A merged pull request as GitHub reports it, carrying the merge commit.
fn merged_pr_response(merge_commit: &str) -> cairn_core::internal::services::HttpResponse {
    cairn_core::internal::services::HttpResponse::new(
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
    let (_cfg, orch) = orchestrator_with_http_and_git(db, http, MockGitClient::new()).await;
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
    let (cfg, orch) = orchestrator_with_http_and_git(db, http, MockGitClient::new()).await;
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

    let (cfg, orch) =
        orchestrator_with_http_and_git(db, MockHttpClient::new(), MockGitClient::new()).await;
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
