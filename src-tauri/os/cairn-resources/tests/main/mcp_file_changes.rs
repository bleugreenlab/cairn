use crate::common;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use cairn_core::internal::backends::replayed_anthropic_context_for_test;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::callback::write_replay::{
    gate_resource_item, gate_settled_delivery, ItemPhase,
};
use cairn_core::internal::orchestrator::lifecycle;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{
    AgentSnapshot, ExecutionSnapshot, Fence, RecipeSnapshot, RecipeTrigger, TriggerContext,
    TriggerType,
};
use cairn_core_base::db::DbState;
use cairn_core_base::jj;
use cairn_core_base::services::testing::{MockHttpClient, TestServicesBuilder};
use cairn_core_base::services::{HttpResponse, RealGitClient};
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use cairn_db::turso::params;
use cairn_mcp::handlers::read::handle_read_file;
use cairn_mcp::handlers::write::handle_write;
use serde_json::json;

fn make_request(cwd: &str, payload: serde_json::Value) -> McpCallbackRequest {
    make_request_as_run(cwd, payload, None)
}

#[tokio::test]
async fn an_orphaned_ordinary_pending_report_settles_without_a_second_commit() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("ordinary-replay.txt", "tail\n");

    let payload = json!({
        "changes": [{
            "target": "file:ordinary-replay.txt",
            "mode": "patch",
            "payload": { "old_string": "tail", "new_string": "head\ntail" }
        }],
        "commit_msg": "land ordinary write"
    });
    let first = repo
        .change_report_as_tool_use("toolu_ordinary_crash", payload.clone())
        .await;
    assert_successful_change(&first, 1);
    let sealed_head = repo.branch_head();

    repo.orch
        .db
        .local
        .execute(
            "UPDATE write_replay_ledger
             SET finalized = 0, owner_token = 'crashed-owner', claimed_at = 0
             WHERE run_id = 'run-change' AND tool_use_id = 'toolu_ordinary_crash'",
            (),
        )
        .await
        .unwrap();

    let replay = repo
        .change_report_as_tool_use("toolu_ordinary_crash", payload)
        .await;
    assert_eq!(
        replay["commit"]["sha"], first["commit"]["sha"],
        "{replay:?}"
    );
    assert!(replay["replayed"].is_string(), "{replay:?}");
    assert_eq!(
        repo.branch_head(),
        sealed_head,
        "redelivery must not seal a second commit"
    );
    assert_eq!(repo.read("ordinary-replay.txt"), "head\ntail\n");

    let finalized = repo
        .orch
        .db
        .local
        .query_one(
            "SELECT finalized FROM write_replay_ledger
             WHERE run_id = 'run-change' AND tool_use_id = 'toolu_ordinary_crash'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(finalized, 1, "redelivery must settle the orphaned row");
}

fn resumed_model_context(repo: &ChangeTestRepo) -> String {
    replayed_anthropic_context_for_test(
        &repo.orch,
        "session-change",
        "resumed-run",
        &repo.project_id,
        "CHG",
    )
    .expect("resumed provider context must reconstruct")
    .to_string()
}

async fn record_write_call(db: &LocalDb, tool_use_id: &str, payload: &serde_json::Value) {
    let data = json!({
        "eventType": "assistant",
        "sessionId": "session-change",
        "toolUses": [{"id": tool_use_id, "name": "mcp__cairn__write", "input": payload}],
        "isError": false
    })
    .to_string();
    db.execute(
        "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at, turn_id)
         VALUES (?1, 'run-change', 'session-change', 1, 1, 'assistant', ?2, 1, 'turn-change')",
        params![format!("event-{tool_use_id}"), data],
    ).await.unwrap();
}

async fn replacement_effects(
    repo: &ChangeTestRepo,
) -> cairn_core::messages::replacement_effects::EffectsNotice {
    use cairn_db::storage::events::job_history::{load_job_history, HistoryMode};
    let db = &repo.orch.db.local;
    let source = load_job_history(db, "job-change", HistoryMode::Active)
        .await
        .unwrap();
    let suffix: Vec<_> = source.iter().map(|event| event.id.clone()).collect();
    cairn_core::messages::replacement_effects::collect_effects_notice(
        db,
        "job-change",
        &source,
        &suffix,
    )
    .await
    .unwrap()
}

async fn stopped_result(db: &LocalDb, tool_use_id: &str) -> String {
    db.query_one(
        "SELECT data FROM events WHERE run_id = 'run-change' AND event_type = 'tool_result'
         AND json_extract(data, '$.toolUseId') = ?1",
        params![tool_use_id],
        |row| row.text(0),
    )
    .await
    .expect("stop must reconcile the settled delivery")
}

#[tokio::test]
async fn change_create_refuses_existing_logical_target_atomically() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("logical.txt", "original logical bytes\n");
    let head_before = repo.branch_head();

    let report = repo
        .change_report(json!({
            "changes": [
                {
                    "target": "file:logical.txt",
                    "mode": "create",
                    "payload": { "content": "overwrite\n" }
                },
                {
                    "target": "file:must-not-exist.txt",
                    "mode": "create",
                    "payload": { "content": "sibling\n" }
                }
            ],
            "commit_msg": "must refuse whole file batch",
            "atomic": true
        }))
        .await;

    assert_eq!(failure_count(&report), 2, "{report:?}");
    assert!(report["applied"].as_array().is_some_and(Vec::is_empty));
    assert!(
        report["failures"][0]["error"]
            .as_str()
            .is_some_and(|error| error.contains("target already exists")),
        "{report:?}"
    );
    assert!(
        report["failures"][1]["error"]
            .as_str()
            .is_some_and(|error| error.starts_with("Not attempted: item 0 failed")),
        "{report:?}"
    );
    assert_eq!(repo.read("logical.txt"), "original logical bytes\n");
    assert!(!repo.logical_exists("must-not-exist.txt"));
    assert_eq!(repo.branch_head(), head_before);
}

fn make_request_as_run(
    cwd: &str,
    payload: serde_json::Value,
    run_id: Option<&str>,
) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: cwd.to_string(),
        run_id: run_id.map(str::to_string),
        tool: "write".to_string(),
        payload,
        tool_use_id: None,
        origin: None,
    }
}

#[tokio::test]
async fn logical_write_is_immediately_visible_to_ordinary_read_without_checkout_update() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("coherent.txt", "before\n");
    repo.write("retained.txt", "still in use\n");
    let checkout_head = || {
        let output = std::process::Command::new(&repo.jj_bin)
            .args([
                "--ignore-working-copy",
                "log",
                "-r",
                "@",
                "--no-graph",
                "-T",
                "commit_id",
            ])
            .current_dir(repo.dir.path())
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    let checkout_before = checkout_head();
    let report = repo
        .change_report(json!({
            "changes": [{
                "target": "file:coherent.txt",
                "mode": "patch",
                "payload": { "old_string": "before", "new_string": "after" }
            }, {
                "target": "file:retained.txt",
                "mode": "delete"
            }, {
                "target": "file:created.txt",
                "mode": "create",
                "payload": { "content": "new revision only\n" }
            }],
            "commit_msg": "advance logical head"
        }))
        .await;
    assert_successful_change(&report, 3);
    assert_eq!(checkout_head(), checkout_before);
    assert_eq!(
        std::fs::read_to_string(repo.path("retained.txt")).unwrap(),
        "still in use\n"
    );
    assert!(!repo.path("created.txt").exists());
    assert!(!repo.logical_exists("retained.txt"));
    assert_eq!(repo.read("created.txt"), "new revision only\n");

    assert_eq!(
        std::fs::read_to_string(repo.path("coherent.txt")).unwrap(),
        "before\n",
        "the retained checkout intentionally stays behind"
    );
    let read = handle_read_file(
        &repo.orch,
        &make_read_request(repo.cwd(), "file:coherent.txt"),
    )
    .await;
    assert!(read.contains("after"), "{read}");
    assert!(!read.contains("before"), "{read}");

    let tree = handle_read_file(
        &repo.orch,
        &make_read_request(
            repo.cwd(),
            "file:?grep=after&offset=5&limit=1&output_mode=content",
        ),
    )
    .await;
    assert!(
        tree.contains("beside grep on a directory or glob") && tree.contains("coherent.txt"),
        "{tree}"
    );
    let one = handle_read_file(
        &repo.orch,
        &make_read_request(repo.cwd(), "file:coherent.txt?grep=after&offset=0&limit=1"),
    )
    .await;
    assert!(
        one.contains("grep searched lines 1\u{2013}1") && one.contains("after"),
        "{one}"
    );
}

#[tokio::test]
async fn a_write_whose_branch_moves_before_its_seal_is_written_again_under_the_lock() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("notes.txt", "alpha\n");
    let orch = repo.orch.clone();
    let mut request = make_request(
        repo.cwd(),
        json!({
            "changes": [{
                "target": "file:notes.txt",
                "mode": "patch",
                "payload": { "old_string": "alpha", "new_string": "alpha-mine" }
            }],
            "commit_msg": "edit alpha"
        }),
    );
    request.run_id = Some("run-change".to_string());
    let id = "branch-moves-before-seal";
    record_write_call(&repo.orch.db.local, id, &request.payload).await;
    request.tool_use_id = Some(id.into());
    let (reached, resume) = cairn_mcp::handlers::write::test_pause::before_seal(id);
    let write = cairn_common::task::spawn(async move { handle_write(&orch, &request).await });
    tokio::time::timeout(std::time::Duration::from_secs(60), reached.notified())
        .await
        .expect("the write has prepared its patch without retaining the store lock");

    let report = repo
        .change_report(json!({
            "changes": [{"target":"file:notes.txt", "mode":"patch",
                "payload":{"old_string":"alpha", "new_string":"alpha\nbeta"}}],
            "commit_msg":"concurrent owner publication"
        }))
        .await;
    assert_successful_change(&report, 1);
    resume.notify_one();

    let report = parse_report(&write.await.unwrap());
    assert_successful_change(&report, 1);
    assert_eq!(repo.read("notes.txt"), "alpha-mine\nbeta\n");
}

#[tokio::test]
async fn a_file_seal_checks_acceptance_debt_that_appeared_after_patch_interpretation() {
    for atomic in [false, true] {
        for status in ["unknown", "pending"] {
            let Some(repo) = ChangeTestRepo::try_new().await else {
                eprintln!("skipping: jj not resolvable");
                return;
            };
            repo.write("debt.txt", "before\n");
            let before = repo.branch_head();
            let store = jj::project_store_dir(repo.config.path(), repo.project.path());
            let store_key = std::fs::canonicalize(&store)
                .unwrap()
                .to_string_lossy()
                .into_owned();
            let env = jj::environment(&repo.jj_bin, repo.config.path());
            let base = jj::bookmark_commit(&env, &store, "main").unwrap();
            let id = format!("file-acceptance-debt-{atomic}-{status}");
            let mut request = make_request(
                repo.cwd(),
                json!({
                    "changes": [{"target":"file:debt.txt", "mode":"patch",
                        "payload":{"old_string":"before", "new_string":"after"}}],
                    "atomic": atomic,
                    "commit_msg": "publish only with settled acceptance"
                }),
            );
            request.run_id = Some("run-change".into());
            request.tool_use_id = Some(id.clone());
            record_write_call(&repo.orch.db.local, &id, &request.payload).await;
            let (reached, resume) = cairn_mcp::handlers::write::test_pause::before_seal(&id);
            let orch = repo.orch.clone();
            let write =
                cairn_common::task::spawn(async move { handle_write(&orch, &request).await });
            tokio::time::timeout(std::time::Duration::from_secs(60), reached.notified())
                .await
                .expect("the patch has been interpreted without a writer guard");
            let guard = repo.orch.hold_jj_store_lock_for_test(&store).await;
            repo.orch
                .db
                .local
                .execute(
                    "INSERT INTO branch_advance_acceptances
                   (id, project_id, store_path, branch, head_before, head_after, base_branch,
                    base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
                    status, created_at)
                 VALUES ('debt-at-seal', ?1, ?2, 'agent/CHG-1-builder-0', ?3, ?4,
                         'main', ?3, 'captured-op', '[]', '[]', ?5, 1)",
                    params![
                        repo.project_id.as_str(),
                        store_key.as_str(),
                        base.as_str(),
                        before.as_str(),
                        status
                    ],
                )
                .await
                .unwrap();
            drop(guard);
            resume.notify_one();
            let report = parse_report(&write.await.unwrap());

            if status == "pending" {
                assert_successful_change(&report, 1);
                assert_eq!(repo.read("debt.txt"), "after\n");
                let settled = repo
                    .orch
                    .db
                    .local
                    .query_one(
                        "SELECT status FROM branch_advance_acceptances WHERE id = 'debt-at-seal'",
                        (),
                        |row| row.text(0),
                    )
                    .await
                    .unwrap();
                assert_eq!(settled, "accepted");
            } else {
                assert!(failure_count(&report) > 0, "{report}");
                assert_eq!(
                    repo.branch_head(),
                    before,
                    "the refused seal moves no bookmark"
                );
                assert_eq!(
                    repo.read("debt.txt"),
                    "before\n",
                    "the proposed patch never landed"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_locked_write_adopts_three_owner_publications_without_spending_race_retries() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        return;
    };
    repo.write("notes.txt", "alpha\n");
    let id = "locked-write-owner-extensions";
    let mut request = make_request(
        repo.cwd(),
        json!({
            "changes":[{"target":"file:notes.txt", "mode":"patch",
                "payload":{"old_string":"alpha", "new_string":"alpha-mine"}}],
            "commit_msg":"write on latest owner head"
        }),
    );
    request.run_id = Some("run-change".into());
    record_write_call(&repo.orch.db.local, id, &request.payload).await;
    request.tool_use_id = Some(id.into());
    let observations = cairn_mcp::handlers::write::test_pause::observe_interpretations(id);
    let (optimistic, resume_optimistic) = cairn_mcp::handlers::write::test_pause::before_seal(id);
    let (locked, resume_locked) = cairn_mcp::handlers::write::test_pause::before_locked_write(id);
    let orch = repo.orch.clone();
    let write = cairn_common::task::spawn(async move { handle_write(&orch, &request).await });
    tokio::time::timeout(std::time::Duration::from_secs(60), optimistic.notified())
        .await
        .unwrap();
    let publish = |text: &'static str, replacement: &'static str| {
        repo.change_report(json!({
            "changes":[{"target":"file:notes.txt", "mode":"patch",
                "payload":{"old_string":text, "new_string":replacement}}],
            "commit_msg":"extend owner history"
        }))
    };
    assert_successful_change(&publish("alpha", "alpha\nfirst").await, 1);
    resume_optimistic.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(60), locked.notified())
        .await
        .expect("the locked attempt prepared, but has not taken its writer guard");
    for (old, new) in [
        ("first", "first\nsecond"),
        ("second", "second\nthird"),
        ("third", "third\nfourth"),
    ] {
        assert_successful_change(&publish(old, new).await, 1);
    }
    let adopted = repo.branch_head();
    resume_locked.notify_one();
    let report = parse_report(&write.await.unwrap());
    assert_successful_change(&report, 1);
    assert_eq!(
        observations.locked_preparations(),
        1,
        "descendant owner commits do not consume the bounded replacement-history retries"
    );
    let interpreted = observations.coordinates();
    assert_eq!(interpreted.len(), 2);
    assert_eq!(interpreted[1].0, adopted);
    assert_eq!(
        repo.read("notes.txt"),
        "alpha-mine\nfirst\nsecond\nthird\nfourth\n"
    );
}

#[tokio::test]
async fn an_optimistic_write_restarts_when_only_its_base_coordinate_changes() {
    for move_declaration in [false, true] {
        let Some(repo) = ChangeTestRepo::try_new().await else {
            return;
        };
        repo.write("notes.txt", "alpha\n");
        let before = repo.branch_head();
        let store = jj::project_store_dir(repo.config.path(), repo.project.path());
        let orch = repo.orch.clone();
        let mut request = make_request(
            repo.cwd(),
            json!({
                "changes": [{"target":"file:notes.txt", "mode":"patch",
                    "payload":{"old_string":"alpha", "new_string":"alpha-mine"}}],
                "commit_msg":"edit against current base"
            }),
        );
        request.run_id = Some("run-change".into());
        let tool_use_id = if move_declaration {
            "base-declaration-race"
        } else {
            "base-tip-race"
        };
        record_write_call(&repo.orch.db.local, tool_use_id, &request.payload).await;
        request.tool_use_id = Some(tool_use_id.to_string());
        let interpretations =
            cairn_mcp::handlers::write::test_pause::observe_interpretations(tool_use_id);
        let (reached, resume) = cairn_mcp::handlers::write::test_pause::before_seal(tool_use_id);
        let write = cairn_common::task::spawn(async move { handle_write(&orch, &request).await });
        tokio::time::timeout(std::time::Duration::from_secs(60), reached.notified())
            .await
            .expect("the optimistic write has captured its base and prepared its patch");
        let held = repo.orch.hold_jj_store_lock_for_test(&store).await;
        let env = jj::environment(&repo.jj_bin, repo.config.path());
        if move_declaration {
            let base = jj::bookmark_commit(&env, &store, "main").unwrap();
            env.run(
                &store,
                &[
                    "bookmark",
                    "set",
                    "alternate-base",
                    "-r",
                    &base,
                    "--ignore-working-copy",
                ],
                "create equal-tip integration target",
            )
            .unwrap();
            repo.orch
                .db
                .local
                .execute(
                    "UPDATE jobs SET base_branch = 'alternate-base' WHERE id = 'job-change'",
                    (),
                )
                .await
                .unwrap();
        } else {
            env.run(
                &store,
                &[
                    "bookmark",
                    "set",
                    "main",
                    "-r",
                    &before,
                    "--ignore-working-copy",
                ],
                "move only integration base",
            )
            .unwrap();
        }
        assert_eq!(repo.branch_head(), before, "the authored head did not move");
        let first = interpretations.coordinates();
        assert_eq!(
            first.len(),
            1,
            "the first patch interpretation has completed"
        );
        let expected_base = if move_declaration {
            "alternate-base"
        } else {
            "main"
        };
        let expected_commit = jj::bookmark_commit(&env, &store, expected_base).unwrap();
        drop(held);
        resume.notify_one();
        let report = parse_report(&write.await.unwrap());
        assert_successful_change(&report, 1);
        assert_eq!(repo.read("notes.txt"), "alpha-mine\n");
        let interpreted = interpretations.coordinates();
        assert_eq!(
            interpreted.len(),
            2,
            "a base-only race must reinterpret, not merely seal successfully"
        );
        assert_eq!(interpreted[0], first[0]);
        assert_eq!(
            interpreted[1],
            (before, expected_base.to_string(), expected_commit)
        );
        assert_ne!(
            interpreted[0], interpreted[1],
            "the restarted interpretation uses the new base identity"
        );
    }
}

async fn a_duplicate_delivery_sealed_inside_the_optimistic_window_replays(atomic: bool) {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("notes.txt", "old\n");
    let tool_use_id = if atomic {
        "toolu_duplicate_atomic"
    } else {
        "toolu_duplicate"
    };
    let payload = json!({
        "changes": [{
            "target": "file:notes.txt",
            "mode": "patch",
            "payload": { "old_string": "old", "new_string": "new" }
        }],
        "commit_msg": "old to new",
        "atomic": atomic
    });
    record_write_call(&repo.orch.db.local, tool_use_id, &payload).await;

    let (reached, resume) =
        cairn_mcp::handlers::write::test_pause::after_replay_lookup(tool_use_id);
    let orch = repo.orch.clone();
    let mut request = make_request(repo.cwd(), payload.clone());
    request.run_id = Some("run-change".to_string());
    request.tool_use_id = Some(tool_use_id.to_string());
    let second = cairn_common::task::spawn(async move { handle_write(&orch, &request).await });
    tokio::time::timeout(std::time::Duration::from_secs(60), reached.notified())
        .await
        .expect("the second delivery parks after its replay lookup");

    let first = repo.change_report_as_tool_use(tool_use_id, payload).await;
    assert_successful_change(&first, 1);
    resume.notify_one();

    let second = parse_report(&second.await.unwrap());
    assert!(
        second["replayed"]
            .as_str()
            .is_some_and(|note| note.contains("delivered more than once")),
        "answered as a replay: {second:?}"
    );
    assert_successful_change(&second, 1);
    assert_eq!(
        second["commit"], first["commit"],
        "the recorded report, not a new one"
    );
    assert_eq!(repo.read("notes.txt"), "new\n");
}

#[tokio::test]
async fn a_duplicate_atomic_delivery_sealed_inside_the_optimistic_window_replays() {
    a_duplicate_delivery_sealed_inside_the_optimistic_window_replays(true).await;
}

#[tokio::test]
async fn a_duplicate_delivery_sealed_inside_the_optimistic_window_replays_non_atomic() {
    a_duplicate_delivery_sealed_inside_the_optimistic_window_replays(false).await;
}

fn assert_input_not_verified(answer: &str, why: &str) {
    assert!(
        cairn_common::delivery::change_result_text(answer).is_error,
        "{answer}"
    );
    let report = parse_report(answer);
    assert!(report.get("replayed").is_none(), "{report:?}");
    assert_eq!(report["applied"], json!([]), "{report:?}");
    let failures = report["failures"].as_array().unwrap();
    assert!(!failures.is_empty());
    assert!(
        failures.iter().all(|failure| failure["error"]
            .as_str()
            .is_some_and(|error| error.contains(why))),
        "{report:?}"
    );
}

fn notes_patch(file: &str, from: &str, to: &str) -> serde_json::Value {
    json!({
        "changes": [{
            "target": format!("file:{file}"),
            "mode": "patch",
            "payload": { "old_string": from, "new_string": to }
        }],
        "commit_msg": format!("{from} to {to}")
    })
}

async fn change_raw_as_tool_use(
    repo: &ChangeTestRepo,
    tool_use_id: &str,
    payload: serde_json::Value,
) -> String {
    let mut request = make_request(repo.cwd(), payload);
    request.run_id = Some("run-change".to_string());
    request.tool_use_id = Some(tool_use_id.to_string());
    handle_write(&repo.orch, &request).await
}

#[tokio::test]
async fn a_carried_id_replays_only_its_own_file_input() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("notes.txt", "old\n");
    repo.write("other.txt", "keep\n");
    let first_input = notes_patch("notes.txt", "old", "new");
    let first = repo
        .change_report_as_tool_use("toolu_reused", first_input.clone())
        .await;
    assert_successful_change(&first, 1);
    let sealed_head = repo.branch_head();

    let again = repo
        .change_report_as_tool_use("toolu_reused", first_input)
        .await;
    assert!(again["replayed"].is_string(), "{again:?}");
    assert_eq!(again["commit"], first["commit"]);

    let other = change_raw_as_tool_use(
        &repo,
        "toolu_reused",
        notes_patch("other.txt", "keep", "changed"),
    )
    .await;
    assert_input_not_verified(&other, "different input");
    assert_eq!(repo.read("other.txt"), "keep\n");
    assert_eq!(repo.branch_head(), sealed_head, "nothing was sealed");
}

#[tokio::test]
async fn a_different_input_sealed_inside_the_optimistic_window_is_refused() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("notes.txt", "old\n");
    repo.write("other.txt", "keep\n");
    let tool_use_id = "toolu_window_other_input";
    let (reached, resume) =
        cairn_mcp::handlers::write::test_pause::after_replay_lookup(tool_use_id);
    let orch = repo.orch.clone();
    let mut request = make_request(repo.cwd(), notes_patch("other.txt", "keep", "changed"));
    request.run_id = Some("run-change".to_string());
    request.tool_use_id = Some(tool_use_id.to_string());
    let second = cairn_common::task::spawn(async move { handle_write(&orch, &request).await });
    tokio::time::timeout(std::time::Duration::from_secs(60), reached.notified())
        .await
        .expect("the second delivery parks after its replay lookup");

    let first = repo
        .change_report_as_tool_use(tool_use_id, notes_patch("notes.txt", "old", "new"))
        .await;
    assert_successful_change(&first, 1);
    let sealed_head = repo.branch_head();
    resume.notify_one();

    let second = second.await.unwrap();
    assert_input_not_verified(&second, "different input");
    assert_eq!(repo.read("other.txt"), "keep\n");
    assert_eq!(repo.read("notes.txt"), "new\n");
    assert_eq!(repo.branch_head(), sealed_head);
}

#[tokio::test]
async fn a_carried_id_reused_for_another_resource_input_applies_nothing() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let message = |content: &str| {
        json!({"changes": [{
            "target": "cairn://p/chg/messages",
            "mode": "append",
            "payload": { "content": content }
        }]})
    };
    let first = repo
        .change_report_as_tool_use("toolu_resource_reused", message("first input"))
        .await;
    assert_successful_change(&first, 1);
    let again = repo
        .change_report_as_tool_use("toolu_resource_reused", message("first input"))
        .await;
    assert!(again["replayed"].is_string(), "{again:?}");
    let other =
        change_raw_as_tool_use(&repo, "toolu_resource_reused", message("second input")).await;
    assert_input_not_verified(&other, "different input");
    for (content, expected) in [("first input", 1), ("second input", 0)] {
        let count = repo
            .orch
            .db
            .local
            .query_one(
                "SELECT COUNT(*) FROM messages WHERE channel_type = 'project' AND content = ?1",
                params![content],
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(count, expected, "{content}");
    }
}

#[tokio::test]
async fn a_resource_redelivery_whose_ledger_row_cannot_be_read_applies_nothing() {
    use cairn_core::internal::callback::write_replay::fail_ledger_reads;
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let id = "toolu_resource_unreadable";
    let input = json!({"changes": [{
        "target": "cairn://p/chg/messages",
        "mode": "append",
        "payload": { "content": "posted once" }
    }]});
    let effects = || async {
        repo.orch
            .db
            .local
            .query_one(
                "SELECT COUNT(*) FROM messages WHERE channel_type = 'project' AND content = 'posted once'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap()
    };
    let first = repo.change_report_as_tool_use(id, input.clone()).await;
    assert_successful_change(&first, 1);
    assert_eq!(effects().await, 1);

    {
        let _failing = fail_ledger_reads("run-change", id);
        let refused = parse_report(&change_raw_as_tool_use(&repo, id, input.clone()).await);
        assert!(refused.get("replayed").is_none(), "{refused:?}");
        assert_eq!(refused["applied"], json!([]), "{refused:?}");
        let error = refused["failures"][0]["error"].as_str().unwrap();
        assert!(
            error.starts_with("Not applied: the write-replay ledger could not be read or written"),
            "{error}"
        );
        assert!(
            error.contains("Nothing was applied by this delivery"),
            "{error}"
        );
        assert_eq!(
            effects().await,
            1,
            "the refused redelivery dispatched nothing"
        );
    }

    let replayed = repo.change_report_as_tool_use(id, input).await;
    assert!(replayed["replayed"].is_string(), "{replayed:?}");
    assert_eq!(effects().await, 1);
}

#[tokio::test]
async fn a_resource_claim_inside_a_file_seal_window_leaves_each_its_own_answer() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("notes.txt", "old\n");
    let key = "toolu_cross_kind";
    let file_input = notes_patch("notes.txt", "old", "new");
    let resource_input = json!({"changes": [{
        "target": "cairn://p/chg/messages",
        "mode": "append",
        "payload": { "content": "cross-kind resource input" }
    }]});

    let (reached, resume) = cairn_mcp::handlers::write::test_pause::after_publication(key);
    let orch = repo.orch.clone();
    let mut request = make_request(repo.cwd(), file_input.clone());
    request.run_id = Some("run-change".to_string());
    request.tool_use_id = Some(key.to_string());
    let file = cairn_common::task::spawn(async move { handle_write(&orch, &request).await });
    tokio::time::timeout(std::time::Duration::from_secs(60), reached.notified())
        .await
        .expect("the file delivery parks after its commit, before its row");
    let committed_head = repo.branch_head();
    assert_eq!(repo.read("notes.txt"), "new\n", "the commit landed");

    let resource = repo
        .change_report_as_tool_use(key, resource_input.clone())
        .await;
    assert_successful_change(&resource, 1);
    assert!(resource.get("replayed").is_none(), "{resource:?}");

    resume.notify_one();
    let file = parse_report(&file.await.unwrap());
    assert_successful_change(&file, 1);
    assert!(file.get("replayed").is_none(), "{file:?}");
    assert_eq!(
        file["commit"]["sha"].as_str(),
        Some(committed_head.as_str()),
        "the file delivery reports its own landed commit: {file:?}"
    );

    let rows = repo
        .orch
        .db
        .local
        .query_all(
            "SELECT report FROM write_replay_ledger WHERE run_id = 'run-change' AND tool_use_id = ?1",
            params![key],
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1, "one row for the key: {rows:?}");
    let row = parse_report(&rows[0]);
    assert_eq!(
        row["applied"], resource["applied"],
        "the row is the resource delivery's"
    );
    assert!(row["commit"].is_null(), "{row:?}");
    assert_eq!(
        common::scalar_i64_by_id(
            &repo.orch.db.local,
            "SELECT COUNT(*) FROM messages WHERE channel_type = 'project' AND channel_id = (SELECT key FROM projects WHERE id = ?1) AND content = 'cross-kind resource input'",
            &repo.project_id,
        )
        .await,
        1
    );

    let resource_again = repo.change_report_as_tool_use(key, resource_input).await;
    assert!(resource_again["replayed"].is_string(), "{resource_again:?}");
    let file_again = change_raw_as_tool_use(&repo, key, file_input).await;
    assert_input_not_verified(&file_again, "different input");
    assert!(
        file_again.contains("Nothing was applied by this delivery"),
        "the refusal speaks only for this delivery: {file_again}"
    );
    assert_eq!(repo.branch_head(), committed_head, "no second commit");
    assert_eq!(repo.read("notes.txt"), "new\n");
}

#[tokio::test]
async fn a_dispatched_write_keeps_its_entry_identity_through_a_cut_report() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.orch.process_state.processes.lock().unwrap().register(
        "run-change".into(),
        cairn_core::internal::agent_process::process::RunHandle::test_handle(
            Some("session-change"),
            Some("job-change"),
        ),
    );
    repo.orch
        .process_state
        .set_current_turn_id("run-change", Some("turn-change"));
    let changes: Vec<_> = (0..80)
        .map(|i| {
            json!({
                "target": format!("file:cut/{}-{i:03}.txt", "long-name-".repeat(10)),
                "mode": "create",
                "payload": { "content": "x\n" }
            })
        })
        .collect();
    let payload = json!({ "changes": changes, "commit_msg": "many files" });
    let carried = "toolu_cut_carried";
    let gate = gate_settled_delivery("run-change", carried);
    let mut request = make_request(repo.cwd(), payload.clone());
    request.run_id = Some("run-change".to_string());
    request.tool_use_id = Some(carried.to_string());
    cairn_common::protocol::stamp_callback_origin(
        &mut request.payload,
        cairn_common::protocol::MODEL_FACING_ORIGIN,
    );
    let (delivered, ()) = tokio::join!(
        cairn_mcp::dispatch::dispatch_tool(&repo.orch, &request),
        async {
            gate.entered().await;
            record_write_call(&repo.orch.db.local, "toolu_cut_late", &payload).await;
            gate.release();
        }
    );
    let delivered = delivered.into_inner();
    assert!(
        delivered.content.contains("continue:"),
        "the report was cut: {}",
        delivered.content
    );
    let keys = repo
        .orch
        .db
        .local
        .query_all(
            "SELECT tool_use_id FROM write_replay_ledger WHERE run_id = 'run-change'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(keys, vec![carried.to_string()]);
}

#[tokio::test]
async fn a_carried_id_meeting_a_legacy_row_is_refused() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("notes.txt", "old\n");
    let legacy = json!({
        "applied": [],
        "commit": {"status": "committed", "sha": "abc123", "pr_number": null, "message": null}
    });
    repo.orch
        .db
        .local
        .execute(
            "INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at)
             VALUES ('run-change', 'toolu_legacy', ?1, 1)",
            params![legacy.to_string()],
        )
        .await
        .unwrap();
    let head = repo.branch_head();
    let answer = change_raw_as_tool_use(
        &repo,
        "toolu_legacy",
        notes_patch("notes.txt", "old", "new"),
    )
    .await;
    assert_input_not_verified(&answer, "cannot match to this input");
    assert_eq!(repo.read("notes.txt"), "old\n");
    assert_eq!(repo.branch_head(), head);
}

fn make_read_request(cwd: &str, path: &str) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: cwd.to_string(),
        run_id: Some("run-change".to_string()),
        tool: "read".to_string(),
        payload: json!({ "path": path }),
        tool_use_id: None,
        origin: None,
    }
}

async fn count_rows(db: &LocalDb, sql: &'static str) -> i64 {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(sql, ()).await?;
            let row = rows.next().await?.expect("missing count row");
            row.i64(0)
        })
    })
    .await
    .unwrap()
}

fn init_git_repo(path: &std::path::Path) {
    for args in [
        vec!["init", "-b", "main"],
        vec!["config", "user.email", "test@example.com"],
        vec!["config", "user.name", "Test User"],
        vec!["commit", "--allow-empty", "-m", "initial"],
    ] {
        let output = std::process::Command::new("git")
            .args(args)
            .current_dir(path)
            .output()
            .unwrap();
        assert!(output.status.success(), "git setup failed: {output:?}");
    }
}

async fn seed_change_run(
    db: &LocalDb,
    project_id: &str,
    _worktree: &Path,
    branch: &str,
    base_commit: &str,
) {
    let mut agents = HashMap::new();
    agents.insert(
        "agent-1".to_string(),
        AgentSnapshot {
            read_only: None,
            edited_keys: Default::default(),
            id: "agent-1".to_string(),
            name: "Builder".to_string(),
            description: String::new(),
            prompt: String::new(),
            models: Vec::new(),
            selection: None,
            provider_account: None,
            model: None,
            skills: None,
            fence: Some(Fence::default()),
            network: None,
            allowed_mcp_servers: None,
            sandbox: None,
            on_escape: None,
            resolved_backend: None,
            extras: None,
            seed_budget_tokens: None,
            seed_eras: None,
        },
    );
    let snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "recipe-1".to_string(),
            name: "Change test".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: Vec::new(),
            edges: Vec::new(),
        },
        agents,
        HashMap::new(),
        TriggerContext {
            issue_id: Some("issue-change".to_string()),
            project_id: project_id.to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
    .to_json()
    .unwrap();
    db.write(|conn| {
        let project_id = project_id.to_string();
        let branch = branch.to_string();
        let base_commit = base_commit.to_string();
        let snapshot = snapshot.clone();
        Box::pin(async move {
            conn.execute("INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at) VALUES ('issue-change', ?1, 1, 'Change', 'active', 1, 1)", params![project_id.as_str()]).await?;
            conn.execute("INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by) VALUES ('exec-change', 'recipe-1', 'issue-change', ?1, 'running', 1, 1, ?2, 'manual')", params![project_id.as_str(), snapshot.as_str()]).await?;
            conn.execute("INSERT INTO jobs(id, execution_id, agent_config_id, issue_id, project_id, node_name, status, uri_segment, branch, base_commit, created_at, updated_at) VALUES ('job-change', 'exec-change', 'agent-1', 'issue-change', ?1, 'builder', 'running', 'builder', ?2, ?3, 1, 1)", params![project_id.as_str(), branch.as_str(), base_commit.as_str()]).await?;
            conn.execute("INSERT INTO sessions(id, job_id, status, created_at, updated_at) VALUES ('session-change', 'job-change', 'active', 1, 1)", ()).await?;
            conn.execute("INSERT INTO runs(id, project_id, issue_id, job_id, status, session_id, created_at, updated_at, start_mode) VALUES ('run-change', ?1, 'issue-change', 'job-change', 'live', 'session-change', 1, 1, 'resume')", params![project_id.as_str()]).await?;
            conn.execute("INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at) VALUES ('turn-change', 'session-change', 'run-change', 'job-change', 1, 'running', 1, 1)", ()).await?;
            conn.execute("UPDATE jobs SET current_session_id = 'session-change', current_turn_id = 'turn-change' WHERE id = 'job-change'", ()).await?;
            Ok(())
        })
    }).await.unwrap();
}

fn parse_report(result: &str) -> serde_json::Value {
    let mut values = serde_json::Deserializer::from_str(result).into_iter::<serde_json::Value>();
    let report = values
        .next()
        .and_then(Result::ok)
        .unwrap_or_else(|| panic!("Expected JSON ChangeReport, got: {result}"));
    let trailing = result[values.byte_offset()..].trim();
    // WHY: planning can outlive the inline wait on a loaded host even when no checks arm, so
    // the whole pending envelope is matched rather than discarding unrelated trailing text.
    let pending = trailing
        .strip_prefix("Checks: ⋯ pending (")
        .and_then(|rest| {
            rest.strip_suffix(
                ") — the commit above landed; its when:write checks continue \
                 in the background. Their verdicts (and any formatter fix, which lands as its own commit) appear \
                 at cairn:~/checks, and a [Write checks] message follows when they finish.",
            )
        })
        .is_some_and(|why| {
            !why.contains(['\n', '\r'])
                && [
                    "not admitted after ",
                    "running on ",
                    "running since ",
                    "running, still running after ",
                    "admitted but not running after ",
                ]
                    .iter()
                    .any(|prefix| why.strip_prefix(prefix).is_some_and(|reason| !reason.is_empty()))
        });
    assert!(
        trailing.is_empty() || pending,
        "Unexpected text after JSON ChangeReport: {trailing}"
    );
    report
}

fn failure_count(report: &serde_json::Value) -> usize {
    report["failures"].as_array().map(Vec::len).unwrap_or(0)
}

fn assert_successful_change(report: &serde_json::Value, applied_count: usize) {
    assert_eq!(failure_count(report), 0, "{report:?}");
    assert_eq!(
        report["applied"].as_array().unwrap().len(),
        applied_count,
        "{report:?}"
    );
}

const CHANGE_BRANCH: &str = "agent/CHG-1-builder-0";

fn init_origin(project: &Path, origin: &Path) {
    let output = std::process::Command::new("git")
        .args(["init", "-b", "main", "--bare"])
        .current_dir(origin)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "bare origin setup failed: {output:?}"
    );
    let output = std::process::Command::new("git")
        .args(["remote", "add", "origin", origin.to_str().unwrap()])
        .current_dir(project)
        .output()
        .unwrap();
    assert!(output.status.success(), "origin setup failed: {output:?}");
}

struct ChangeTestRepo {
    dir: tempfile::TempDir,
    project: tempfile::TempDir,
    _origin: tempfile::TempDir,
    config: tempfile::TempDir,
    jj_bin: String,
    orch: Orchestrator,
    project_id: String,
}

impl ChangeTestRepo {
    async fn try_new() -> Option<Self> {
        Self::provision(|project, origin, config, workspace| {
            let template = cairn_vcs::jj::testing::VcsTemplate::get(
                &common::pinned_jj_bin().to_string_lossy(),
                "cairn-resources::mcp_file_changes::ChangeTestRepo::try_new",
                true,
                1,
                |jj, layout| {
                    let origin = layout.origin.as_deref().unwrap();
                    init_git_repo(&layout.repo);
                    init_origin(&layout.repo, origin);
                    common::provision_jj_workspace_in(
                        jj,
                        &layout.store,
                        &layout.repo,
                        &layout.workspaces[0],
                        CHANGE_BRANCH,
                    );
                },
            );
            template.materialize(&cairn_vcs::jj::testing::VcsLayout {
                repo: project.to_path_buf(),
                store: jj::project_store_dir(config, project),
                origin: Some(origin.to_path_buf()),
                workspaces: vec![workspace.to_path_buf()],
            });
            common::verify_provisioned_jj_workspace(config, project, workspace);
        })
        .await
    }

    async fn try_new_on_base(prepare_base: impl FnOnce(&Path)) -> Option<Self> {
        Self::provision(|project, origin, config, workspace| {
            init_git_repo(project);
            prepare_base(project);
            init_origin(project, origin);
            common::provision_jj_workspace(config, project, workspace, CHANGE_BRANCH);
        })
        .await
    }

    async fn provision(provision: impl FnOnce(&Path, &Path, &Path, &Path)) -> Option<Self> {
        let jj_bin = common::jj_bin()?;
        let dir = tempfile::tempdir().unwrap();
        let project = tempfile::Builder::new()
            .prefix("cairn-change-project-")
            .tempdir()
            .unwrap();
        let origin = tempfile::tempdir().unwrap();
        let config = tempfile::tempdir().unwrap();
        let orch = orchestrator_with_config(config.path()).await;
        let branch = CHANGE_BRANCH;
        provision(project.path(), origin.path(), config.path(), dir.path());
        let project_id =
            common::insert_project_with_repo(&orch.db.local, "chg", project.path()).await;
        cairn_core::projects::library_trust::trust_for_test(&orch.db.local, &project_id).await;
        let base_commit = common::head_sha(project.path());
        seed_change_run(
            &orch.db.local,
            &project_id,
            dir.path(),
            branch,
            &base_commit,
        )
        .await;
        Some(Self {
            dir,
            project,
            _origin: origin,
            config,
            jj_bin,
            orch,
            project_id,
        })
    }

    async fn open_remote_pr_on_branch(&self) {
        self.orch
            .db
            .local
            .execute(
                "INSERT INTO merge_requests
                 (id, job_id, project_id, title, source_branch, target_branch, status, is_local, opened_at, updated_at, github_pr_number)
                 VALUES ('mr-chg', 'job-chg', ?1, 'PR', 'agent/CHG-1-builder-0', 'main', 'open', 0, 1, 1, 4242)",
                cairn_db::turso::params![self.project_id.clone()],
            )
            .await
            .unwrap();
    }

    fn break_origin(&self) {
        let output = std::process::Command::new("git")
            .args(["remote", "set-url", "origin", "/nonexistent/origin.git"])
            .current_dir(self.project.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "breaking origin failed: {output:?}"
        );
    }

    fn seal_base(&self, msg: &str) {
        let jj = jj::environment_with_binary(&self.jj_bin, self.config.path());
        jj::seal(&jj, self.dir.path(), msg, None).unwrap();
        let output = std::process::Command::new(&self.jj_bin)
            .args(["bookmark", "set", "agent/CHG-1-builder-0", "-r", "@"])
            .current_dir(self.dir.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "bookmark advance failed: {output:?}"
        );
    }

    fn cwd(&self) -> &str {
        self.dir.path().to_str().unwrap()
    }

    fn path(&self, path: &str) -> std::path::PathBuf {
        self.dir.path().join(path)
    }

    fn write(&self, path: &str, content: &str) {
        let path = self.path(path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, content).unwrap();
        let output = std::process::Command::new(&self.jj_bin)
            .args(["bookmark", "set", "agent/CHG-1-builder-0", "-r", "@"])
            .current_dir(self.dir.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "fixture snapshot failed: {output:?}"
        );
    }

    fn read(&self, path: &str) -> String {
        self.read_at("agent/CHG-1-builder-0", path)
    }

    fn read_at(&self, rev: &str, path: &str) -> String {
        let output = std::process::Command::new(&self.jj_bin)
            .args(["file", "show", "-r", rev, path])
            .current_dir(self.dir.path())
            .output()
            .unwrap();
        assert!(output.status.success(), "jj file show failed: {output:?}");
        String::from_utf8(output.stdout).unwrap()
    }

    fn logical_exists(&self, path: &str) -> bool {
        std::process::Command::new(&self.jj_bin)
            .args(["file", "show", "-r", "agent/CHG-1-builder-0", path])
            .current_dir(self.dir.path())
            .output()
            .unwrap()
            .status
            .success()
    }

    fn branch_head(&self) -> String {
        let output = std::process::Command::new(&self.jj_bin)
            .args([
                "log",
                "-r",
                "agent/CHG-1-builder-0",
                "--no-graph",
                "-T",
                "commit_id",
            ])
            .current_dir(self.dir.path())
            .output()
            .unwrap();
        assert!(output.status.success(), "jj log failed: {output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    async fn change_report(&self, payload: serde_json::Value) -> serde_json::Value {
        let mut request = make_request(self.cwd(), payload);
        request.run_id = Some("run-change".to_string());
        parse_report(&handle_write(&self.orch, &request).await)
    }

    async fn change_report_as_tool_use(
        &self,
        tool_use_id: &str,
        payload: serde_json::Value,
    ) -> serde_json::Value {
        let mut request = make_request(self.cwd(), payload);
        request.run_id = Some("run-change".to_string());
        request.tool_use_id = Some(tool_use_id.to_string());
        parse_report(&handle_write(&self.orch, &request).await)
    }

    async fn change_raw(&self, payload: serde_json::Value) -> String {
        let mut request = make_request(self.cwd(), payload);
        request.run_id = Some("run-change".to_string());
        handle_write(&self.orch, &request).await
    }

    async fn become_a_thread(&self) -> String {
        self.orch
            .db
            .local
            .execute_script(
                "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at) SELECT id,project_id,'change-thread','active','none',created_at,updated_at FROM issues WHERE id='issue-change'; UPDATE jobs SET thread_id='issue-change',issue_id=NULL,node_name='Thread',uri_segment='thread' WHERE issue_id='issue-change'; UPDATE runs SET issue_id=NULL WHERE issue_id='issue-change'; UPDATE executions SET issue_id=NULL,seq=NULL,recipe_id='host-thread-session-job' WHERE id='exec-change'; DELETE FROM issues WHERE id='issue-change'",
            )
            .await
            .unwrap();
        "issue-change".to_string()
    }
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_search_batch_marks_branch_files_and_refuses_credentials_without_a_jj_process() {
    let git = |path: &Path, args: &[&str]| {
        let output = std::process::Command::new("git")
            .args(args)
            .current_dir(path)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
    };
    let mut repo = ChangeTestRepo::try_new_on_base(|project| {
        for name in ["edited.txt", "kept.txt", "linked.txt"] {
            std::fs::write(project.join(name), format!("zebraword {name}\n")).unwrap();
        }
        git(project, &["add", "-A"]);
        git(project, &["commit", "-q", "-m", "searchable files"]);
    })
    .await
    .expect("the integration lane provisions jj");
    git(repo.project.path(), &["push", "origin", "main"]);
    let store = jj::project_store_dir(repo.config.path(), repo.project.path());
    let env = jj::environment(&repo.jj_bin, repo.config.path());
    jj::import_git_with_remote_authority(&env, &store, "main").unwrap();
    let report = repo
        .change_report(json!({
            "changes": [{"target": "file:edited.txt", "mode": "replace",
                "payload": {"content": "zebraword on the branch\n"}}],
            "commit_msg": "edit one file"
        }))
        .await;
    assert_successful_change(&report, 1);

    let index = repo.orch.db.search_index();
    index.add_external_source(std::sync::Arc::new(
        cairn_search::sources::files::ProjectFiles::new(repo.config.path().to_path_buf()),
    ));
    cairn_search::sources::files::advance_to(
        &repo.orch.db.local,
        &repo.project_id,
        repo.project.path(),
        &common::head_sha(repo.project.path()),
    )
    .await
    .unwrap();
    index.apply_pending(&repo.orch.db.local).await.unwrap();
    let credential = repo.config.path().join("mcp_auth_secret");
    std::fs::write(&credential, "planted").unwrap();
    let linked = repo.project.path().join("linked.txt");
    std::fs::remove_file(&linked).unwrap();
    std::fs::hard_link(&credential, &linked).unwrap();

    repo.orch.jj_binary_path = "/nonexistent/jj".into();
    let batch = json!({"items": [
        {"query": "zebraword"},
        {"query": "zebraword", "kind": "file"},
        {"query": "zebraword", "kind": "issue"},
        {"query": "zebraword", "scope": "files"},
    ]});
    let mut request = make_request(repo.cwd(), batch);
    request.tool = "search".to_string();
    request.run_id = Some("run-change".to_string());
    let mut found = Vec::new();
    for _ in 0..2 {
        let answer = cairn_mcp::handlers::search_verb::handle_search(&repo.orch, &request).await;
        let envelope: cairn_common::read::ReadBatchEnvelope =
            serde_json::from_str(&answer).unwrap_or_else(|error| panic!("{error}: {answer}"));
        let count = |needle: &str| envelope.text.matches(needle).count();
        assert!(!envelope.text.contains("linked.txt"), "{}", envelope.text);
        assert_eq!(count("file:kept.txt?"), 3, "{}", envelope.text);
        found.push(count("changed on your branch; read file:edited.txt"));
        repo.orch
            .db
            .local
            .execute("UPDATE jobs SET branch = NULL WHERE id = 'job-change'", ())
            .await
            .unwrap();
    }
    assert_eq!(found, [3, 0], "on its branch, then reading the default");
}

#[tokio::test]
async fn a_builder_commits_and_repairs_main_while_the_project_config_does_not_parse() {
    const UNPARSEABLE: &str = "checks: [unterminated\n";
    const REPAIRED: &str = "checks:\n  repair-lane:\n    command: \"true\"\n    when: write\n";
    let hang_bound = std::time::Duration::from_secs(120);

    let Some(repo) = ChangeTestRepo::try_new_on_base(|project| {
        std::fs::create_dir_all(project.join(".cairn")).unwrap();
        std::fs::write(project.join(".cairn/config.yaml"), UNPARSEABLE).unwrap();
        for args in [
            vec!["add", "."],
            vec!["commit", "-m", "main breaks its config"],
        ] {
            let output = std::process::Command::new("git")
                .args(args)
                .current_dir(project)
                .output()
                .unwrap();
            assert!(output.status.success(), "git setup failed: {output:?}");
        }
    })
    .await
    else {
        eprintln!("skipping: jj not resolvable");
        return;
    };

    cairn_core::config::project_settings::load_execution_project_policy(
        &cairn_config::project_source::ProjectConfigSource::InTree {
            checkout: repo.project.path(),
        },
    )
    .expect_err("the primary checkout's config must refuse placement");
    assert_eq!(repo.read(".cairn/config.yaml"), UNPARSEABLE);

    let raw = tokio::time::timeout(
        hang_bound,
        repo.change_raw(json!({
            "changes": [{
                "target": "file:unrelated.txt",
                "mode": "create",
                "payload": { "content": "lands under a broken config\n" }
            }],
            "commit_msg": "commit while the config is broken"
        })),
    )
    .await
    .expect("a write under a broken config must not hang");
    let report: serde_json::Value =
        serde_json::from_str(&raw).expect("a broken config must not append a check summary");
    assert_successful_change(&report, 1);
    assert_eq!(repo.read("unrelated.txt"), "lands under a broken config\n");
    assert_eq!(repo.read(".cairn/config.yaml"), UNPARSEABLE);

    let raw = tokio::time::timeout(
        hang_bound,
        repo.change_raw(json!({
            "changes": [{
                "target": "file:.cairn/config.yaml",
                "mode": "replace",
                "payload": { "content": REPAIRED }
            }],
            "commit_msg": "repair the config"
        })),
    )
    .await
    .expect("the repair write must not hang on placement");
    let (report, _) = raw
        .split_once("\n\n")
        .unwrap_or_else(|| panic!("the repair commit's check must arm: {raw}"));
    assert_successful_change(&parse_report(report), 1);
    assert_eq!(repo.read(".cairn/config.yaml"), REPAIRED);
}

#[tokio::test]
async fn a_thread_cannot_commit_a_tracked_file_and_an_ordinary_issue_still_can() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("posture.txt", "before\n");

    let report = repo
        .change_report(json!({
            "changes": [{
                "target": "file:posture.txt",
                "mode": "patch",
                "payload": { "old_string": "before", "new_string": "after" }
            }],
            "commit_msg": "an ordinary issue lands its work"
        }))
        .await;
    assert_successful_change(&report, 1);
    assert_eq!(
        repo.read("posture.txt"),
        "after\n",
        "an ordinary issue's commit must reach the branch unchanged: {report:?}"
    );

    let thread_id = repo.become_a_thread().await;
    assert_eq!(
        common::scalar_text_by_id(
            &repo.orch.db.local,
            "SELECT thread_id FROM jobs WHERE id = ?1",
            "job-change"
        )
        .await
        .as_deref(),
        Some(thread_id.as_str()),
        "the job under test must actually belong to the thread"
    );

    let refusal = repo
        .change_raw(json!({
            "changes": [{
                "target": "file:posture.txt",
                "mode": "patch",
                "payload": { "old_string": "after", "new_string": "from a thread" }
            }],
            "commit_msg": "should never land"
        }))
        .await;

    assert_eq!(
        repo.read("posture.txt"),
        "after\n",
        "the refusal must be taken before the mutation applies: {refusal}"
    );
}

#[tokio::test]
async fn a_thread_write_without_commit_msg_is_refused_by_the_thread_posture() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("posture.txt", "before\n");
    repo.seal_base("seed posture");
    let payload = json!({
        "changes": [{
            "target": "file:previewed.rs", "mode": "create",
            "payload": { "content": "previewed();\n" }
        }],
        "preview": true
    });
    repo.orch
        .db
        .local
        .execute("DELETE FROM events WHERE run_id = 'run-change'", ())
        .await
        .unwrap();
    record_write_call(&repo.orch.db.local, "toolu-thread-preview", &payload).await;
    let mut request = make_request_as_run(repo.cwd(), payload, Some("run-change"));
    request.tool_use_id = Some("toolu-thread-preview".to_string());
    let result = handle_write(&repo.orch, &request).await;
    let preview = parse_report(&result);
    assert_successful_change(&preview, 1);
    repo.orch
        .db
        .local
        .execute(
            "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at)
         VALUES ('thread-preview-result','run-change','session-change',2,1,'tool_result',?1,1)",
            params![json!({"toolUseId":"toolu-thread-preview","toolResult":result}).to_string()],
        )
        .await
        .unwrap();
    repo.become_a_thread().await;
    let head = repo.branch_head();

    let written = repo
        .change_raw(json!({
            "changes": [{
                "target": "file:posture.txt",
                "mode": "patch",
                "payload": { "old_string": "before", "new_string": "from a thread" }
            }]
        }))
        .await;
    let old_uri = preview["apply_uri"].as_str().unwrap();
    let foreign = repo
        .change_raw(json!({"changes":[{"target":old_uri,"mode":"apply"}]}))
        .await;
    assert!(foreign.starts_with(&format!(
        "mode=apply target {old_uri} is not an event of this run ("
    )));
    let thread_uri = old_uri.replace("/1/1/builder/chat/", "/change-thread/chat/");
    assert_ne!(thread_uri, old_uri);
    let applied = repo
        .change_raw(json!({ "changes": [{"target": thread_uri, "mode": "apply"}] }))
        .await;

    for (door, reply) in [("write", &written), ("apply", &applied)] {
        assert!(
            reply.contains("Refusing to commit from a thread-owned job"),
            "{door}: the thread posture must refuse: {reply}"
        );
    }
    assert_eq!(repo.read("posture.txt"), "before\n", "{written}");
    assert!(!repo.dir.path().join("previewed.rs").exists(), "{applied}");
    assert_eq!(repo.branch_head(), head, "no commit was made");
}

#[tokio::test]
async fn a_file_batch_with_a_rebase_item_is_refused_before_taking_the_store_lock() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("rebase-batch.txt", "before\n");
    repo.seal_base("seed rebase batch specimen");
    let store = jj::project_store_dir(repo.config.path(), repo.project.path());
    let held = repo.orch.hold_jj_store_lock_for_test(&store).await;

    for (target, action) in [
        ("cairn:~/rebase", "replay"),
        (
            "cairn://p/chg/1/1/builder/rebase",
            "fast-forward-from-origin",
        ),
    ] {
        let report = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            repo.change_report(json!({
                "changes": [
                    {
                        "target": "file:rebase-batch.txt",
                        "mode": "patch",
                        "payload": { "old_string": "before", "new_string": "after" }
                    },
                    { "target": target, "mode": "patch", "payload": { "action": action } }
                ],
                "commit_msg": "edit and rebase in one batch"
            })),
        )
        .await
        .unwrap_or_else(|_| panic!("{action}: the batch waited on the store lock"));

        assert_eq!(
            report["applied"].as_array().map(Vec::len),
            Some(0),
            "{action}: {report:?}"
        );
        assert_eq!(failure_count(&report), 2, "{action}: {report:?}");
        assert_eq!(report["failures"][0]["index"], 0, "{action}: {report:?}");
        assert!(
            report["failures"][0]["error"]
                .as_str()
                .is_some_and(|error| error.starts_with("Not applied: item 1 was refused")),
            "{action}: {report:?}"
        );
        assert_eq!(report["failures"][1]["index"], 1, "{action}: {report:?}");
        let error = report["failures"][1]["error"].as_str().unwrap();
        assert!(
            error.contains("Refusing cairn:~/rebase in a batch with file edits")
                && error.contains("as its own write")
                && error.contains("target:\"cairn:~/rebase\""),
            "{action}: the refusal must name the rule and the call that follows: {error}"
        );
    }
    assert!(
        repo.orch.jj_store_lock_waiters_for_test(&store).is_empty(),
        "a refused batch must leave nothing queued on the store lock"
    );
    drop(held);
    assert_eq!(repo.read("rebase-batch.txt"), "before\n");
}

#[tokio::test]
async fn a_file_batch_with_a_pull_request_action_is_refused_before_anything_applies() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("action-batch.txt", "before\n");
    repo.seal_base("seed pull-request action specimen");
    bind_remote_pr_to_job(&repo).await;
    let edits = cairn_pr::actions::prose_edit_seam::install(repo.project.path(), |_| Ok(()));
    let head = repo.branch_head();
    let store = jj::project_store_dir(repo.config.path(), repo.project.path());

    for atomic in [true, false] {
        for (target, action) in [
            ("cairn:~/create-pr", "publish"),
            ("cairn://p/chg/1/1/builder/create-pr", "merge"),
            ("cairn://p/chg/1/1/pr", "merge_when_ready"),
        ] {
            let report = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                repo.change_report(json!({
                    "changes": [
                        {
                            "target": "file:action-batch.txt",
                            "mode": "patch",
                            "payload": { "old_string": "before", "new_string": "after" }
                        },
                        { "target": target, "mode": "patch", "payload": { "action": action } }
                    ],
                    "commit_msg": "edit and act on the pull request in one batch",
                    "atomic": atomic
                })),
            )
            .await
            .unwrap_or_else(|_| panic!("{action} atomic={atomic}: the batch waited on a lock"));

            assert_eq!(
                report["applied"].as_array().map(Vec::len),
                Some(0),
                "{action} atomic={atomic}: {report:?}"
            );
            assert_eq!(
                failure_count(&report),
                2,
                "{action} atomic={atomic}: {report:?}"
            );
            assert_eq!(
                report["failures"][0]["index"], 0,
                "{action} atomic={atomic}"
            );
            assert!(
                report["failures"][0]["error"]
                    .as_str()
                    .is_some_and(|error| error.starts_with("Not applied: item 1 was refused")),
                "{action} atomic={atomic}: {report:?}"
            );
            assert_eq!(
                report["failures"][1]["index"], 1,
                "{action} atomic={atomic}"
            );
            let error = report["failures"][1]["error"].as_str().unwrap();
            assert!(
                error.contains("Refusing a pull-request action")
                    && error.contains("as its own write")
                    && error.contains("target:\"cairn:~/create-pr\""),
                "{action} atomic={atomic}: the refusal must name the rule and the call that follows: {error}"
            );
            assert!(
                report["commit"].is_null(),
                "{action} atomic={atomic}: {report:?}"
            );
        }
    }
    assert_eq!(repo.read("action-batch.txt"), "before\n");
    assert_eq!(repo.branch_head(), head, "the branch must not move");
    assert!(
        edits.probes().is_empty(),
        "the pull request must not be touched"
    );
    assert!(
        repo.orch.jj_store_lock_waiters_for_test(&store).is_empty(),
        "a refused batch must leave nothing queued on the store lock"
    );
}

#[tokio::test]
async fn a_task_re_acquiring_the_store_lock_it_holds_fails_fast_and_releases_it() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let store = jj::project_store_dir(repo.config.path(), repo.project.path());
    let orch = repo.orch.clone();
    let task_store = store.clone();
    let reentrant = cairn_common::task::spawn(async move {
        let _outer = orch.hold_jj_store_lock_for_test(&task_store).await;
        let _inner = orch.hold_jj_store_lock_for_test(&task_store).await;
    });
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), reentrant)
        .await
        .expect("a same-task re-acquire must not wait on its own guard");
    assert!(outcome.unwrap_err().is_panic());

    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        repo.orch.hold_jj_store_lock_for_test(&store),
    )
    .await
    .expect("the panicking task's guard must have been released");
}

#[tokio::test]
async fn a_thread_still_writes_resources() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.become_a_thread().await;

    let report = repo
        .change_report(json!({
            "changes": [{
                "target": "cairn://p/chg/messages",
                "mode": "append",
                "payload": { "content": "a thread speaking on its project" }
            }]
        }))
        .await;

    assert_successful_change(&report, 1);
    assert_eq!(
        count_rows(
            &repo.orch.db.local,
            "SELECT COUNT(*) FROM messages WHERE channel_type = 'project' AND content = 'a thread speaking on its project'"
        )
        .await,
        1,
        "the mutation must reach the database, not just the report: {report:?}"
    );
}

#[tokio::test]
async fn an_unknown_payload_key_refuses_only_its_own_item() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let batch = |atomic: bool| {
        json!({
            "atomic": atomic,
            "changes": [
                {"target": "cairn://p/chg/messages", "mode": "append", "payload": {"content": format!("the valid sibling, atomic {atomic}")}},
                {"target": "cairn://p/chg/messages", "mode": "append", "payload": {"content": "x", "zzqx": 1}},
                {"target": "cairn://p/chg/messages", "mode": "append", "payload": {"content": format!("after the refusal, atomic {atomic}")}}
            ]
        })
    };

    let report = repo.change_report(batch(false)).await;
    let applied: Vec<u64> = report["applied"]
        .as_array()
        .unwrap()
        .iter()
        .map(|change| change["index"].as_u64().unwrap())
        .collect();
    assert_eq!(applied, [0, 2], "{report:?}");
    let failures = report["failures"].as_array().unwrap();
    assert_eq!(failures.len(), 1, "{report:?}");
    assert_eq!(failures[0]["index"], 1);
    assert!(
        failures[0]["error"]
            .as_str()
            .unwrap()
            .contains("`zzqx` has no known meaning"),
        "{report:?}"
    );

    let report = repo.change_report(batch(true)).await;
    assert_eq!(report["applied"].as_array().unwrap().len(), 1, "{report:?}");
    assert_eq!(failure_count(&report), 2, "{report:?}");
    assert_eq!(
        count_rows(
            &repo.orch.db.local,
            "SELECT COUNT(*) FROM messages WHERE content LIKE 'after the refusal%'"
        )
        .await,
        1,
        "only the non-atomic write reached the item after the refusal"
    );
}

fn anchor_preserving_insertion(commit_msg: &str) -> serde_json::Value {
    json!({
        "changes": [{
            "target": "file:contracts.rs",
            "mode": "patch",
            "payload": {
                "old_string": "pub const PROJECT_IMAGE_CONTRACT: Contract = Contract {",
                "new_string": "pub const PROJECT_IMAGES_CONTRACT: Contract = Contract {\n    name: \"images\",\n};\n\npub const PROJECT_IMAGE_CONTRACT: Contract = Contract {"
            }
        }],
        "commit_msg": commit_msg
    })
}

fn seed_bad_good_files(repo: &ChangeTestRepo) {
    repo.write("bad.rs", "old bad\n");
    repo.write("good.rs", "old good\n");
}

fn bad_good_patch_payload(commit_msg: &str, atomic: bool) -> serde_json::Value {
    let mut payload = json!({
        "changes": [
            { "target": "file:bad.rs", "mode": "patch", "payload": { "old_string": "missing", "new_string": "new bad" } },
            { "target": "file:good.rs", "mode": "patch", "payload": { "old_string": "old good", "new_string": "new good" } }
        ],
        "commit_msg": commit_msg
    });
    if atomic {
        payload["atomic"] = json!(true);
    }
    payload
}

async fn test_file_change_orchestrator() -> Orchestrator {
    let temp = tempfile::tempdir().unwrap();
    orchestrator_with_config(&temp.keep()).await
}

async fn orchestrator_with_config(config_dir: &Path) -> Orchestrator {
    let (_db_temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let search_index = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(db, search_index));
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_git(RealGitClient)
            .with_http(github_with_open_pull_request())
            .build(),
    );
    Orchestrator::builder(
        db_state,
        services,
        config_dir.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

const TEST_KEY: &str = include_str!("../../../cairn-core/tests/fixtures/test_rsa_key.pem");

fn github_with_open_pull_request() -> MockHttpClient {
    let json = |status: u16, value: serde_json::Value| {
        HttpResponse::new(status, serde_json::to_vec(&value).unwrap())
    };
    MockHttpClient::new()
        .respond_to(
            "access_tokens",
            json(
                201,
                json!({"token": "ghs_test", "expires_at": "2099-01-01T00:00:00Z"}),
            ),
        )
        .respond_to("/pulls/4242/reviews", json(200, json!([])))
        .respond_to("/check-runs", json(200, json!({"check_runs": []})))
        .respond_to(
            "/pulls/4242",
            json(
                200,
                json!({
                    "title": "Old title", "body": null, "state": "open", "draft": false,
                    "mergeable": true, "mergeable_state": "clean", "additions": 1,
                    "deletions": 0, "merged": false, "head": {"sha": "0".repeat(40)}
                }),
            ),
        )
}

const MARKER_BODY: &str =
    "fn main() {\n<<<<<<< HEAD\n    ours();\n=======\n    theirs();\n>>>>>>> main\n}\n";

#[tokio::test]
async fn change_refuses_to_commit_content_carrying_conflict_markers() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };

    let report = repo
        .change_report(json!({
            "changes": [
                { "target": "file:src/main.rs", "mode": "create", "payload": { "content": MARKER_BODY } },
                { "target": "file:src/other.rs", "mode": "create", "payload": { "content": "fn other() {}\n" } }
            ],
            "commit_msg": "resolve conflict"
        }))
        .await;

    assert_eq!(failure_count(&report), 1, "{report:?}");
    assert_eq!(
        report["commit"]["status"].as_str().unwrap(),
        "failed",
        "{report:?}"
    );
}

#[tokio::test]
async fn change_commits_literal_markers_with_an_explicit_reason() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };

    let report = repo
        .change_report(json!({
            "changes": [
                { "target": "file:docs/conflicts.md", "mode": "create", "payload": { "content": MARKER_BODY } }
            ],
            "commit_msg": "document marker syntax",
            "conflict_markers_reason": "documenting Git conflict-marker syntax"
        }))
        .await;

    assert_successful_change(&report, 1);
    assert_eq!(
        repo.read("docs/conflicts.md").trim_end(),
        MARKER_BODY.trim_end()
    );
}

#[tokio::test]
async fn change_treats_a_blank_marker_reason_as_no_reason() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };

    let report = repo
        .change_report(json!({
            "changes": [
                { "target": "file:a.rs", "mode": "create", "payload": { "content": MARKER_BODY } }
            ],
            "commit_msg": "sneak it through",
            "conflict_markers_reason": "   "
        }))
        .await;

    assert_eq!(failure_count(&report), 1, "{report:?}");
}

#[tokio::test]
async fn a_file_write_without_commit_msg_commits_under_a_message_from_its_targets() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("lib.rs", "old();\n");
    repo.seal_base("seed lib");
    let head = repo.branch_head();

    let report = repo
        .change_report(json!({
            "changes": [
                {
                    "target": "file:",
                    "mode": "unified_patch",
                    "payload": { "patch": "*** Begin Patch\n*** Add File: new.rs\n+new();\n*** End Patch\n" }
                },
                {
                    "target": "file:lib.rs",
                    "mode": "update",
                    "payload": { "old_string": "old();", "new_string": "updated();" }
                }
            ]
        }))
        .await;

    assert_successful_change(&report, 2);
    assert_ne!(repo.branch_head(), head, "the write committed: {report:?}");
    assert_eq!(repo.read("new.rs"), "new();");
    assert_eq!(repo.read("lib.rs"), "updated();\n");
    let first = report["applied"][0]["summary"].as_str().unwrap();
    assert!(
        first.contains("Adjusted: `commit_msg` absent \u{2192} \"Update new.rs, lib.rs\""),
        "{first}"
    );
    let second = report["applied"][1]["summary"].as_str().unwrap();
    assert!(
        second.contains("Adjusted: `changes[1].mode` `update` \u{2192} `patch`"),
        "{second}"
    );
    let description = std::process::Command::new(&repo.jj_bin)
        .args([
            "log",
            "-r",
            "agent/CHG-1-builder-0",
            "--no-graph",
            "-T",
            "description",
        ])
        .current_dir(repo.dir.path())
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&description.stdout).trim(),
        "Update new.rs, lib.rs"
    );
}

#[tokio::test]
async fn change_default_non_atomic_resource_batch_continues_after_failure() {
    let orch = test_file_change_orchestrator().await;
    common::create_project(&orch.db.local, "mcp").await;

    let request = make_request(
        "/tmp/test-repo",
        json!({
            "changes": [
                { "target": "cairn://p/missing/messages", "mode": "append", "payload": { "content": "Lost" } },
                { "target": "cairn://p/mcp/messages", "mode": "append", "payload": { "content": "Applied after failure" } }
            ]
        }),
    );

    let report = parse_report(&handle_write(&orch, &request).await);

    assert_eq!(report["applied"].as_array().unwrap().len(), 1);
    assert_eq!(report["applied"][0]["index"], 1);
    assert_eq!(failure_count(&report), 1, "{report:?}");
    assert_eq!(report["failures"][0]["index"], 0);
    assert_eq!(
        count_rows(
            &orch.db.local,
            "SELECT COUNT(*) FROM messages WHERE channel_type = 'project' AND channel_id = 'mcp' AND content = 'Applied after failure'"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn change_default_non_atomic_failures_are_reported_with_blocking_appends() {
    let orch = test_file_change_orchestrator().await;

    let request = make_request(
        "/tmp/test-repo",
        json!({
            "changes": [
                { "target": "cairn://p/missing/messages", "mode": "append", "payload": { "content": "Lost" } },
                { "target": "cairn://p/mcp/1/1/builder/tasks", "mode": "append", "payload": { "subagentType": "Explore", "description": "noop", "prompt": "noop" } }
            ]
        }),
    );

    let result = handle_write(&orch, &request).await;
    let report = parse_report(result.split("\n\n").next().unwrap());

    assert_eq!(report["applied"].as_array().unwrap().len(), 0);
    assert_eq!(failure_count(&report), 2, "{report:?}");
    assert_eq!(report["failures"][0]["index"], 0);
    assert_eq!(report["failures"][1]["index"], 1);
    assert!(report.get("blocking").is_none(), "{report:?}");
}

#[tokio::test]
async fn a_preview_neither_reads_nor_hashes_a_credential() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let home = repo.config.path();
    std::fs::create_dir_all(home.join("clients")).unwrap();
    let credentials = [
        "operator_auth_secret",
        "mcp_auth_secret",
        "secrets.sealed",
        "clients/laptop.json",
    ];
    for name in credentials.iter().chain(&["notes.txt"]) {
        std::fs::write(home.join(name), "planted text\n").unwrap();
    }
    let preview = |name: &str, old: &str| {
        json!({"preview": true, "changes": [{
            "target": format!("file:{}", home.join(name).display()),
            "mode": "patch",
            "payload": {"old_string": old, "new_string": "x"},
        }]})
    };
    let ordinary = repo.change_raw(preview("notes.txt", "planted")).await;
    assert_successful_change(&parse_report(&ordinary), 1);
    assert!(ordinary.contains("\"hash\""), "{ordinary}");
    for name in credentials {
        let hit = repo.change_raw(preview(name, "planted")).await;
        assert!(
            hit.contains("operator credential boundary"),
            "{name}: {hit}"
        );
        assert!(!hit.contains("\"hash\""), "{name}: {hit}");
        assert_eq!(hit, repo.change_raw(preview(name, "absent")).await);
    }
}

#[tokio::test]
async fn one_protected_target_refuses_the_whole_write() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let credential = repo.config.path().join("mcp_auth_secret");
    std::fs::write(&credential, "planted text\n").unwrap();
    let head = repo.branch_head();
    for atomic in [false, true] {
        let report = repo
            .change_report(json!({
                "atomic": atomic,
                "commit_msg": "mixed targets",
                "changes": [
                    {"target": "file:ordinary.txt", "mode": "create",
                     "payload": {"content": "ordinary\n"}},
                    {"target": format!("file:{}", credential.display()), "mode": "replace",
                     "payload": {"content": "forged\n"}},
                ],
            }))
            .await;
        assert!(
            report["applied"].as_array().is_none_or(Vec::is_empty),
            "{report}"
        );
        assert_eq!(failure_count(&report), 2, "{report}");
        assert!(
            report.to_string().contains("operator credential boundary"),
            "{report}"
        );
        assert!(!repo.logical_exists("ordinary.txt"));
        assert_eq!(repo.branch_head(), head);
        assert_eq!(
            std::fs::read_to_string(&credential).unwrap(),
            "planted text\n"
        );
    }
}

#[tokio::test]
async fn a_preview_refuses_a_path_on_the_read_denylist() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let outside = tempfile::tempdir().unwrap();
    let denied = outside.path().join("denied");
    std::fs::create_dir_all(&denied).unwrap();
    std::fs::write(denied.join("key.txt"), "planted text\n").unwrap();
    std::fs::write(outside.path().join("notes.txt"), "planted text\n").unwrap();
    std::fs::write(
        repo.config.path().join("settings.yaml"),
        format!("sandboxDenyRead:\n  - {}\n", denied.display()),
    )
    .unwrap();
    let preview = |path: std::path::PathBuf, old: &str| {
        json!({"preview": true, "changes": [{
            "target": format!("file:{}", path.display()),
            "mode": "patch",
            "payload": {"old_string": old, "new_string": "x"},
        }]})
    };
    let ordinary = repo
        .change_raw(preview(outside.path().join("notes.txt"), "planted"))
        .await;
    assert_successful_change(&parse_report(&ordinary), 1);
    let hit = repo
        .change_raw(preview(denied.join("key.txt"), "planted"))
        .await;
    assert!(hit.contains("read denylist"), "{hit}");
    assert!(!hit.contains("\"hash\""), "{hit}");
    let miss = repo
        .change_raw(preview(denied.join("key.txt"), "absent"))
        .await;
    assert_eq!(hit, miss);
}

#[tokio::test]
async fn a_legacy_preview_address_still_applies_and_derives_a_commit_message() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let payload = json!({
        "changes": [{
            "target": "file:previewed.rs", "mode": "create",
            "payload": { "content": "previewed();\n" }
        }],
        "preview": true
    });
    repo.orch
        .db
        .local
        .execute("DELETE FROM events WHERE run_id = 'run-change'", ())
        .await
        .unwrap();
    record_write_call(&repo.orch.db.local, "toolu-derived-preview", &payload).await;
    let mut request = make_request_as_run(repo.cwd(), payload, Some("run-change"));
    request.tool_use_id = Some("toolu-derived-preview".to_string());
    let result = handle_write(&repo.orch, &request).await;
    let mut preview = parse_report(&result);
    assert_successful_change(&preview, 1);
    preview["apply_uri"] = preview["event_uri"].clone();
    assert_eq!(preview["apply_uri"], "cairn://p/chg/1/1/builder/chat/1/1");
    repo.orch.db.local.execute(
        "UPDATE events SET change_preview_status='pending' WHERE run_id='run-change' AND sequence=1",
        (),
    ).await.unwrap();
    repo.orch
        .db
        .local
        .execute(
            "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at)
         VALUES ('derived-preview-result','run-change','session-change',2,1,'tool_result',?1,1)",
            params![
                json!({"toolUseId":"toolu-derived-preview","toolResult":preview.to_string()})
                    .to_string()
            ],
        )
        .await
        .unwrap();
    let head = repo.branch_head();

    let db = &repo.orch.db.local;
    let raw = db
        .query_opt_text(
            "SELECT snapshot FROM executions WHERE id = 'exec-change'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    let mut frozen: serde_json::Value = serde_json::from_str(&raw).unwrap();
    frozen["agents"]["agent-1"]["readOnly"] = json!(true);
    db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = 'exec-change'",
        [frozen.to_string()],
    )
    .await
    .unwrap();
    let denied = repo
        .change_raw(json!({
            "changes": [{"target": preview["apply_uri"], "mode": "apply"}]
        }))
        .await;
    assert!(
        denied.contains("read-only and cannot write files"),
        "{denied}"
    );
    assert_eq!(repo.branch_head(), head);
    db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = 'exec-change'",
        [raw],
    )
    .await
    .unwrap();

    let applied = parse_report(
        &handle_write(
            &repo.orch,
            &make_request_as_run(
                repo.cwd(),
                json!({ "changes": [{"target": preview["apply_uri"], "mode": "apply"}] }),
                Some("run-change"),
            ),
        )
        .await,
    );

    assert_successful_change(&applied, 1);
    assert_ne!(repo.branch_head(), head, "the apply committed: {applied:?}");
    assert_eq!(repo.read("previewed.rs"), "previewed();\n");
    let summary = applied["applied"][0]["summary"].as_str().unwrap();
    assert!(
        summary.contains("Adjusted: `commit_msg` absent \u{2192} \"Add previewed.rs\""),
        "{summary}"
    );
}

async fn record_preview_beside_a_read(
    db: &LocalDb,
    tool_use_id: &str,
    payload: &serde_json::Value,
) {
    let data = json!({
        "eventType": "assistant",
        "sessionId": "session-change",
        "toolUses": [
            {"id": tool_use_id, "name": "mcp__cairn__write", "input": payload},
            {"id": format!("{tool_use_id}-read"), "name": "mcp__cairn__read", "input": {"paths": ["file:"]}}
        ],
        "isError": false
    })
    .to_string();
    db.execute(
        "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at, turn_id)
         VALUES (?1, 'run-change', 'session-change', 1, 1, 'assistant', ?2, 1, 'turn-change')",
        params![format!("event-{tool_use_id}"), data],
    ).await.unwrap();
}

fn late_preview_payload() -> serde_json::Value {
    json!({
        "changes": [{
            "target": "file:late.rs", "mode": "create",
            "payload": { "content": "late();\n" }
        }],
        "preview": true
    })
}

fn spawn_preview(
    repo: &ChangeTestRepo,
    tool_use_id: &str,
    payload: serde_json::Value,
) -> tokio::task::JoinHandle<String> {
    let mut request = make_request_as_run(repo.cwd(), payload, Some("run-change"));
    request.tool_use_id = Some(tool_use_id.to_string());
    let orch = repo.orch.clone();
    cairn_common::task::spawn(async move { handle_write(&orch, &request).await })
}

#[tokio::test]
async fn a_preview_beside_a_completed_read_round_trips_for_every_home() {
    for thread in [false, true] {
        for task in [false, true] {
            let orch = test_file_change_orchestrator().await;
            let project_id = common::create_project(&orch.db.local, "mcp").await;
            seed_change_run(
                &orch.db.local,
                &project_id,
                Path::new("/tmp"),
                "unused",
                "unused",
            )
            .await;
            if thread {
                orch.db.local.execute_script(
                    "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
                       SELECT 'thread-change',project_id,'change-thread','active','none',1,1 FROM issues WHERE id='issue-change';
                     UPDATE jobs SET thread_id='thread-change',issue_id=NULL,node_name='Thread',uri_segment='thread' WHERE id='job-change';
                     UPDATE runs SET issue_id=NULL WHERE id='run-change';
                     UPDATE executions SET issue_id=NULL,seq=NULL,recipe_id='host-thread-session-job' WHERE id='exec-change';"
                ).await.unwrap();
            }
            let mut home = if thread {
                "cairn://p/mcp/t/change-thread".to_string()
            } else {
                "cairn://p/mcp/1/1/builder".to_string()
            };
            if task {
                orch.db.local.execute_script(
                    "UPDATE jobs SET uri_segment='helper' WHERE id='job-change';
                     INSERT INTO jobs(id,execution_id,issue_id,project_id,thread_id,node_name,status,uri_segment,created_at,updated_at)
                       SELECT 'job-parent',execution_id,issue_id,project_id,thread_id,node_name,status,CASE WHEN thread_id IS NULL THEN 'builder' ELSE 'thread' END,1,1 FROM jobs WHERE id='job-change';
                     UPDATE jobs SET parent_job_id='job-parent',thread_id=NULL,node_name='helper',uri_segment='helper' WHERE id='job-change';"
                ).await.unwrap();
                home.push_str("/task/helper");
            }
            for read_first in [false, true] {
                orch.db
                    .local
                    .execute("DELETE FROM events WHERE run_id='run-change'", ())
                    .await
                    .unwrap();
                let content = format!("parallel-{thread}-{task}-{read_first}");
                let stored_content = format!("# Parallel preview\n\n{content}");
                let preview_id = format!("preview-{read_first}");
                let apply_id = format!("apply-{read_first}");
                let payload = json!({
                    "changes":[{"target":"cairn://p/mcp/messages","mode":"append","payload":{"title":"Parallel preview","content":content}}],
                    "preview":true
                });
                record_parallel_resource_call(&orch.db.local, 1, &preview_id, &payload, read_first)
                    .await;
                let request = make_request_as_run("/tmp", payload, Some("run-change"));
                assert!(request.tool_use_id.is_none());
                let result = handle_write(&orch, &request).await;
                let report = parse_report(&result);
                assert_successful_change(&report, 1);
                let uri = report["apply_uri"]
                    .as_str()
                    .expect("parallel preview must be applicable");
                assert!(
                    uri.starts_with(&format!("{home}/chat/")),
                    "{uri} versus {home}"
                );
                assert_eq!(
                    orch.db
                        .local
                        .query_one(
                            "SELECT COUNT(*) FROM messages WHERE content=?1",
                            params![stored_content.clone()],
                            |row| row.i64(0),
                        )
                        .await
                        .unwrap(),
                    0
                );
                record_parallel_resource_result(&orch.db.local, 3, &preview_id, &result).await;

                for foreign in [
                    uri.replacen(&home, "cairn://p/mcp/1/1/foreign", 1),
                    format!("{home}/chat/2/1"),
                ] {
                    let rejected = handle_write(
                        &orch,
                        &make_request_as_run(
                            "/tmp",
                            json!({"changes":[{"target":foreign,"mode":"apply"}]}),
                            Some("run-change"),
                        ),
                    )
                    .await;
                    let current_run_uri = uri.rsplit_once('/').unwrap().0;
                    assert_eq!(
                        rejected,
                        format!(
                            "mode=apply target {foreign} is not an event of this run ({current_run_uri}/…): a preview can be applied only in the run that made it. Preview again and apply the address it returns, or re-send the write without `preview`."
                        )
                    );
                }
                let apply = json!({"changes":[{"target":uri,"mode":"apply"}]});
                record_parallel_resource_call(&orch.db.local, 4, &apply_id, &apply, read_first)
                    .await;
                let applied = parse_report(
                    &handle_write(
                        &orch,
                        &make_request_as_run("/tmp", apply, Some("run-change")),
                    )
                    .await,
                );
                assert_successful_change(&applied, 1);
                assert_eq!(
                    orch.db
                        .local
                        .query_one(
                            "SELECT COUNT(*) FROM messages WHERE content=?1",
                            params![stored_content.clone()],
                            |row| row.i64(0),
                        )
                        .await
                        .unwrap(),
                    1
                );
            }
        }
    }
}

async fn record_parallel_resource_call(
    db: &LocalDb,
    sequence: i64,
    id: &str,
    payload: &serde_json::Value,
    read_first: bool,
) {
    let write = json!({"id":id,"name":"mcp__cairn__write","input":payload});
    let read = json!({"id":format!("{id}-read"),"name":"mcp__cairn__read","input":{"paths":["cairn://p/mcp/messages"]}});
    let uses = if read_first {
        vec![read, write]
    } else {
        vec![write, read]
    };
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
         VALUES (?1,'run-change','session-change','turn-change',?2,1,'assistant',?3,1)",
        params![format!("{id}-call"),sequence,json!({"eventType":"assistant","toolUses":uses}).to_string()]
    ).await.unwrap();
    record_parallel_resource_result(db, sequence + 1, &format!("{id}-read"), "read complete").await;
}

async fn record_parallel_resource_result(db: &LocalDb, sequence: i64, id: &str, result: &str) {
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
         VALUES (?1,'run-change','session-change','turn-change',?2,1,'tool_result',?3,1)",
        params![format!("{id}-result"),sequence,json!({"toolUseId":id,"toolResult":format!("{result}\n\nCall cairn:~/calls/{sequence}.")}).to_string()]
    ).await.unwrap();
}

#[tokio::test]
async fn parallel_write_previews_have_independent_addresses_hashes_and_status() {
    let orch = test_file_change_orchestrator().await;
    let db = &orch.db.local;
    let project = common::create_project(db, "mcp").await;
    seed_change_run(db, &project, Path::new("/tmp"), "unused", "unused").await;
    db.execute(
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
         VALUES ('issue-sibling',?1,2,'Sibling','active',1,1)",
        params![project],
    )
    .await
    .unwrap();
    let targets = [
        "cairn://p/mcp/messages",
        "cairn://p/mcp/1/messages",
        "cairn://p/mcp/2/messages",
        "cairn://p/mcp/messages",
    ];
    let call_ids = ["preview-1", "preview-2", "preview-3", "preview-4"];
    let payloads = std::array::from_fn::<_, 4, _>(|i| {
        json!({
            "preview":true,
            "changes":[{"target":targets[i],"mode":"append",
                        "payload":{"content":format!("preview {}", i + 1)}}]
        })
    });
    let mut uses = call_ids
        .iter()
        .zip(&payloads)
        .map(|(id, input)| json!({"id":id,"name":"mcp__cairn__write","input":input}))
        .collect::<Vec<_>>();
    uses.insert(
        1,
        json!({"id":"side-read","name":"mcp__cairn__read","input":{"paths":["file:"]}}),
    );
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
         VALUES ('parallel-previews','run-change','session-change','turn-change',1,1,'assistant',?1,1)",
        params![json!({"eventType":"assistant","toolUses":uses}).to_string()],
    ).await.unwrap();

    let write = |payload| async {
        handle_write(
            &orch,
            &make_request_as_run("/tmp", payload, Some("run-change")),
        )
        .await
    };
    let [a, b, c, d] = payloads.map(&write);
    let (a, b, c, d) = tokio::join!(a, b, c, d);
    let mut receipts = Vec::new();
    let event = "cairn://p/mcp/1/1/builder/chat/1/1";
    for (i, reply) in [a, b, c, d].into_iter().enumerate() {
        let report = parse_report(&reply);
        assert_successful_change(&report, 1);
        assert_eq!(report["event_uri"], event);
        let uri = format!("{event}?call={}", if i == 0 { 1 } else { i + 2 });
        assert_eq!(report["apply_uri"], uri);
        assert!(report["apply_unavailable"].is_null(), "{reply}");
        if i < 2 {
            eprintln!("{reply}");
        }
        record_parallel_resource_result(db, 2 + i as i64, call_ids[i], &reply).await;
        receipts.push(uri);
    }
    let apply = |uri| write(json!({"changes":[{"mode":"apply","target":uri}]}));
    let stored_messages = || async {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT content FROM messages ORDER BY content", ())
                    .await?;
                let mut content = Vec::new();
                while let Some(row) = rows.next().await? {
                    content.push(row.text(0)?);
                }
                Ok(content)
            })
        })
        .await
        .unwrap()
    };
    let read = orch
        .resources()
        .read_resource(
            &orch,
            &make_read_request("/tmp", &receipts[0]),
            &receipts[0],
        )
        .await;
    assert!(
        read.contains("mode=apply") && read.contains(event),
        "{read}"
    );
    for invalid in [
        event.to_string(),
        format!("{event}?call=0"),
        format!("{event}?call=2"),
        format!("{event}?call=6"),
    ] {
        let rejected = apply(invalid).await;
        for uri in &receipts {
            assert!(rejected.contains(uri), "{rejected}");
        }
    }
    assert!(stored_messages().await.is_empty());

    let mut expected = Vec::new();
    for index in [0, 3, 2, 1] {
        let reply = apply(receipts[index].clone()).await;
        if index == 3 {
            assert!(
                reply.starts_with("Preview is stale; no changes applied:"),
                "{reply}"
            );
        } else {
            assert_successful_change(&parse_report(&reply), 1);
            expected.push(format!("preview {}", index + 1));
            expected.sort();
        }
        assert_eq!(stored_messages().await, expected);
    }
    assert_eq!(
        apply(receipts[0].clone()).await,
        "Preview is not pending (status: applied)"
    );
    assert_eq!(
        apply(receipts[3].clone()).await,
        "Preview is not pending (status: stale)"
    );
}

#[tokio::test]
async fn a_preview_sent_in_a_mistaken_shape_is_applied_as_it_was_previewed() {
    let orch = test_file_change_orchestrator().await;
    let db = &orch.db.local;
    let project = common::create_project(db, "mcp").await;
    seed_change_run(db, &project, Path::new("/tmp"), "unused", "unused").await;
    let write = |payload| async {
        handle_write(
            &orch,
            &make_request_as_run("/tmp", payload, Some("run-change")),
        )
        .await
    };
    let item = |target: &str, content: &str| json!({"target": target, "mode": "append", "payload": {"content": content}});
    let project_channel = "cairn://p/mcp/messages";
    let issue_channel = "cairn://p/mcp/1/messages";
    for (index, (payload, content)) in [
        (
            json!({"preview": true,
                   "changes": json!([item(project_channel, "from a string")]).to_string()}),
            "from a string",
        ),
        (
            json!({"changes": [{"target": issue_channel, "mode": "append",
                                "content": "from beside", "preview": true}]}),
            "from beside",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("shaped-preview-{index}");
        let sequence = 1 + 3 * index as i64;
        record_parallel_resource_call(db, sequence, &id, &payload, false).await;
        let reply = write(payload).await;
        let report = parse_report(&reply);
        assert_successful_change(&report, 1);
        assert!(report["apply_uri"].is_string(), "{reply}");
        record_parallel_resource_result(db, sequence + 2, &id, &reply).await;
        let stored = || async {
            db.query_one(
                "SELECT COUNT(*) FROM messages WHERE content = ?1",
                params![content],
                |row| row.i64(0),
            )
            .await
            .unwrap()
        };
        assert_eq!(stored().await, 0, "a preview applies nothing");
        let applied = write(json!({"changes": [
            {"mode": "apply", "target": report["apply_uri"]}
        ]}))
        .await;
        assert_successful_change(&parse_report(&applied), 1);
        assert_eq!(stored().await, 1, "{applied}");
    }
}

#[tokio::test]
async fn a_preview_waits_past_its_grace_while_its_message_is_still_streaming() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.orch
        .db
        .local
        .execute(
            "INSERT INTO message_streams(id, run_id, session_id, turn_id, backend, sequence, status, created_at, updated_at)
             VALUES ('stream-batched', 'run-change', 'session-change', 'turn-change', 'claude', 1, 'open', 1, 1)",
            (),
        )
        .await
        .unwrap();
    let payload = late_preview_payload();
    let preview = spawn_preview(&repo, "toolu-streaming-preview", payload.clone());
    tokio::time::sleep(std::time::Duration::from_millis(2_500)).await;
    record_preview_beside_a_read(&repo.orch.db.local, "toolu-streaming-preview", &payload).await;
    repo.orch
        .db
        .local
        .execute(
            "UPDATE message_streams SET status = 'finalized' WHERE id = 'stream-batched'",
            (),
        )
        .await
        .unwrap();
    let report = parse_report(&preview.await.unwrap());
    assert_successful_change(&report, 1);
    assert!(report["apply_uri"].is_string(), "{report:?}");
}

#[tokio::test]
async fn a_preview_whose_tool_use_never_lands_is_a_plain_success_without_apply_uri() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let result = spawn_preview(&repo, "toolu-lost-preview", late_preview_payload())
        .await
        .unwrap();
    let rendered = cairn_common::delivery::change_result_text(&result);
    assert!(!rendered.is_error, "{}", rendered.text);
    assert!(!rendered.text.contains("failed"), "{}", rendered.text);
    let report = parse_report(&result);
    assert_successful_change(&report, 1);
    assert!(report.get("apply_uri").is_none(), "{report:?}");
    let note = report["apply_unavailable"].as_str().unwrap();
    assert!(
        note.contains("cannot be applied by reference")
            && note.contains("Re-send this preview on its own")
            && note.contains("re-send the same write without `preview`"),
        "{note}"
    );
    assert!(!repo.logical_exists("late.rs"));
}

#[tokio::test]
async fn a_missed_file_patch_says_what_the_file_holds_instead() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("lib.rs", "fn main() {\n\tlet total = 1;\n}\n");

    let report = repo
        .change_report(json!({
            "changes": [{ "target": "file:lib.rs", "mode": "patch", "payload": {
                "old_string": "    let total = 1;", "new_string": "    let total = 2;" } }],
            "commit_msg": "spaces for tabs"
        }))
        .await;
    let error = report["failures"][0]["error"].as_str().unwrap_or_default();
    assert!(
        error.starts_with("old_string not found; make sure the text matches exactly.\nIt matches line 2 if whitespace is ignored: the target indents with tabs; old_string uses spaces."),
        "{report:?}"
    );
    assert_eq!(repo.read("lib.rs"), "fn main() {\n\tlet total = 1;\n}\n");

    let report = repo
        .change_report(json!({
            "changes": [
                { "target": "file:lib.rs", "mode": "patch", "payload": {
                    "old_string": "let total = 1;", "new_string": "let sum = 1;" } },
                { "target": "file:lib.rs", "mode": "patch", "payload": {
                    "old_string": "\tlet total = 1;\n}", "new_string": "\tlet total = 3;\n}" } }
            ],
            "commit_msg": "two edits of one line"
        }))
        .await;
    let error = report["failures"][0]["error"].as_str().unwrap_or_default();
    assert!(
        error.starts_with("old_string not found; make sure the text matches exactly.\nThe nearest text is lines 2–3; it first differs from old_string at line 2, column 6:"),
        "{report:?}"
    );
    assert!(
        error.ends_with("old_string is in the file as it stood before this write: an earlier change in the same write edited it away."),
        "{report:?}"
    );
}

#[tokio::test]
async fn change_atomic_true_preserves_file_group_fail_fast() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    seed_bad_good_files(&repo);

    let report = repo
        .change_report(bad_good_patch_payload("atomic fail fast", true))
        .await;

    assert_eq!(report["applied"].as_array().unwrap().len(), 0);
    assert_eq!(failure_count(&report), 2, "{report:?}");
    assert_eq!(report["failures"][0]["target"], "file:bad.rs", "{report:?}");
    assert!(
        report["failures"][0]["error"]
            .as_str()
            .is_some_and(|error| error.contains("old_string not found")),
        "{report:?}"
    );
    assert_eq!(
        report["failures"][1]["target"], "file:good.rs",
        "{report:?}"
    );
    assert!(
        report["failures"][1]["error"]
            .as_str()
            .is_some_and(|error| error.starts_with("Not attempted: item 0 failed")),
        "{report:?}"
    );
    assert_eq!(report["transactional"], true);
    assert_eq!(repo.read("bad.rs"), "old bad\n");
    assert_eq!(repo.read("good.rs"), "old good\n");
}

fn assert_discarded(report: &serde_json::Value, index: u64, failed: u64) {
    assert!(
        !indices(report, "applied").contains(&index),
        "a discarded edit is never applied: {report}"
    );
    assert_eq!(
        unsettled_note(report, index),
        format!(
            "not_applied: not applied: item {failed} failed before this write's file changes were committed, so this edit was discarded"
        ),
        "{report}"
    );
}

#[tokio::test]
async fn an_atomic_mixed_write_reports_its_discarded_file_edit_as_not_applied() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let payload = json!({
        "atomic": true,
        "commit_msg": "never committed",
        "changes": [
            { "target": "file:discarded.txt", "mode": "create", "payload": { "content": "gone\n" } },
            { "target": "cairn://p/chg/messages", "mode": "append", "payload": { "content": "item-0" } },
            { "target": "cairn://p/missing/messages", "mode": "append", "payload": { "content": "item-1" } },
            { "target": "file:unreached.txt", "mode": "create", "payload": { "content": "never\n" } }
        ]
    });
    let request = guarded_request(&repo, "tool-atomic-discard", &payload).await;
    let head = repo.branch_head();

    let raw = handle_write(&repo.orch, &request).await;
    let report = parse_report(&raw);
    assert_eq!(indices(&report, "applied"), vec![1], "{report}");
    assert_eq!(indices(&report, "failures"), vec![2, 3], "{report}");
    assert_discarded(&report, 0, 2);
    assert!(
        report["failures"][1]["error"]
            .as_str()
            .is_some_and(|error| error.starts_with("Not attempted: item 2 failed")),
        "{report}"
    );
    assert_eq!(report["partial_success"], true, "{report}");
    assert!(report.get("commit").is_none(), "{report}");
    let shown = cairn_common::delivery::change_result_text(&raw);
    assert!(
        shown
            .text
            .contains("[0] file:discarded.txt create (prepared but not applied)"),
        "{}",
        shown.text
    );

    assert_eq!(repo.branch_head(), head, "nothing was committed");
    assert!(!repo.logical_exists("discarded.txt"));
    assert_eq!(item_counts(&repo).await, vec![1, 0, 0]);

    let replayed = replay_within(&repo, &request).await;
    assert!(replayed.get("replayed").is_some(), "{replayed}");
    assert_eq!(indices(&replayed, "applied"), vec![1], "{replayed}");
    assert_discarded(&replayed, 0, 2);
}

#[tokio::test]
async fn an_atomic_file_write_reports_every_edit_before_the_failure_as_discarded() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    seed_bad_good_files(&repo);
    let good = json!({
        "target": "file:good.rs", "mode": "patch",
        "payload": { "old_string": "old good", "new_string": "new good" }
    });
    let failing = [
        json!({
            "target": "file:bad.rs", "mode": "patch",
            "payload": { "old_string": "no such anchor", "new_string": "never" }
        }),
        json!({
            "target": "file:", "mode": "rename",
            "payload": { "old_name": "no_such_symbol", "new_name": "renamed" }
        }),
    ];
    for failing in failing {
        let report = repo
            .change_report(json!({
                "atomic": true,
                "preview": false,
                "commit_msg": "never committed",
                "changes": [good, failing]
            }))
            .await;
        assert!(indices(&report, "applied").is_empty(), "{report}");
        assert_eq!(indices(&report, "failures"), vec![1], "{report}");
        assert_discarded(&report, 0, 1);
        assert!(report.get("commit").is_none(), "{report}");
        assert_eq!(repo.read("good.rs"), "old good\n");
    }
}

#[tokio::test]
async fn a_refused_commit_reports_every_file_edit_as_not_applied() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    for (n, atomic) in [false, true].into_iter().enumerate() {
        let report = repo
            .change_report(json!({
                "atomic": atomic,
                "commit_msg": "resolve conflict",
                "changes": [
                    { "target": "file:marked.rs", "mode": "create", "payload": { "content": MARKER_BODY } },
                    { "target": "file:sibling.rs", "mode": "create", "payload": { "content": "fn sibling() {}\n" } },
                    { "target": "cairn://p/chg/messages", "mode": "append", "payload": { "content": format!("item-{n}") } }
                ]
            }))
            .await;
        assert_eq!(indices(&report, "applied"), vec![2], "{report}");
        assert_eq!(indices(&report, "failures"), vec![0], "{report}");
        assert_discarded(&report, 1, 0);
        assert_eq!(report["commit"]["status"], "failed", "{report}");
        assert!(!repo.logical_exists("sibling.rs"));
    }
    assert_eq!(item_counts(&repo).await, vec![1, 1, 0]);
}

#[tokio::test]
async fn change_patches_file_with_codex_patch_envelope() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("lib.rs", "let x = 1;\n");

    let report = repo
        .change_report(json!({
            "changes": [{
                "target": "file:lib.rs",
                "mode": "patch",
                "payload": {
                    "diff": "*** Begin Patch
*** Update File: file:lib.rs
@@ -1,1 +1,1 @@
-let x = 1;
+let x = 2;
*** End Patch
"
                }
            }],
            "commit_msg": "apply codex patch"
        }))
        .await;

    assert_successful_change(&report, 1);
    assert_eq!(report["commit"]["status"], "committed", "{report:?}");
    assert_eq!(repo.read("lib.rs"), "let x = 2;\n");
}

#[tokio::test]
async fn change_default_non_atomic_applies_matching_file_items() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    seed_bad_good_files(&repo);

    let report = repo
        .change_report(bad_good_patch_payload("apply matching only", false))
        .await;

    assert_eq!(report["applied"].as_array().unwrap().len(), 1);
    assert_eq!(report["applied"][0]["index"], 1);
    assert_eq!(failure_count(&report), 1, "{report:?}");
    assert_eq!(report["failures"][0]["index"], 0);
    assert_eq!(report["partial_success"], true);
    assert_eq!(report["commit"]["status"], "committed", "{report:?}");
    assert_eq!(repo.read("bad.rs"), "old bad\n");
    assert_eq!(repo.read("good.rs"), "new good\n");
}

#[tokio::test]
async fn change_rejects_malformed_diff_before_apply() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("lib.rs", "let x = 1;\n");

    let report = repo
        .change_report(json!({
            "changes": [{
                "target": "file:lib.rs",
                "mode": "patch",
                "payload": {
                    "diff": "*** Begin Patch\n*** Update File: file:lib.rs\n-let x = 1;\n+let x = 2;\n*** End Patch\n"
                }
            }],
            "commit_msg": "malformed diff"
        }))
        .await;

    assert_eq!(failure_count(&report), 1);
}

#[tokio::test]
async fn change_default_non_atomic_chained_file_items_compose() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("other.rs", "old other\n");

    let report = repo
        .change_report(
        json!({
            "changes": [
                { "target": "file:chain.rs", "mode": "create", "payload": { "content": "first\n" } },
                { "target": "file:chain.rs", "mode": "patch", "payload": { "old_string": "first", "new_string": "second" } },
                { "target": "file:other.rs", "mode": "patch", "payload": { "old_string": "missing", "new_string": "new other" } }
            ],
            "commit_msg": "chain compose"
        }),
    )
    .await;

    assert_eq!(report["applied"].as_array().unwrap().len(), 2);
    assert_eq!(failure_count(&report), 1, "{report:?}");
    assert_eq!(repo.read("chain.rs"), "second\n");
    assert_eq!(repo.read("other.rs"), "old other\n");
}

#[tokio::test]
async fn change_unified_patch_applies_multi_file_envelope() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("lib.rs", "old();\n");
    repo.write("delete.rs", "delete();\n");

    let report = repo
        .change_report(
        json!({
            "changes": [{
                "target": "file:",
                "mode": "unified_patch",
                "payload": { "patch": "*** Begin Patch\n*** Add File: add.rs\n+add();\n*** Update File: lib.rs\n@@ -1,1 +1,1 @@\n-old();\n+new();\n*** Delete File: delete.rs\n*** End Patch\n" }
            }],
            "commit_msg": "multi-file envelope"
        }),
    )
    .await;

    assert_successful_change(&report, 3);
    assert_eq!(repo.read("add.rs"), "add();");
    assert_eq!(repo.read("lib.rs"), "new();\n");
    assert!(!repo.logical_exists("delete.rs"));
}

#[tokio::test]
async fn a_sealed_write_replays_without_preparing_its_now_missing_base_or_waiting_for_the_store() {
    for atomic in [false, true] {
        let Some(repo) = ChangeTestRepo::try_new().await else {
            eprintln!("skipping: jj not resolvable");
            return;
        };
        repo.write("replay-coordinate.txt", "tail\n");
        let payload = json!({
            "changes": [{
                "target": "file:replay-coordinate.txt",
                "mode": "patch",
                "payload": { "old_string": "tail", "new_string": "head\ntail" }
            }],
            "atomic": atomic,
            "commit_msg": "seal the original delivery"
        });
        let first = repo
            .change_report_as_tool_use("toolu_missing_base_replay", payload.clone())
            .await;
        assert_successful_change(&first, 1);
        let head = repo.branch_head();
        repo.orch
            .db
            .local
            .execute(
                "UPDATE jobs SET base_branch = 'no-such-integration-target' WHERE id = 'job-chg'",
                (),
            )
            .await
            .unwrap();
        let store = jj::project_store_dir(repo.config.path(), repo.project.path());
        let held = repo.orch.hold_jj_store_lock_for_test(&store).await;
        let replay = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            repo.change_report_as_tool_use("toolu_missing_base_replay", payload),
        )
        .await
        .expect("a sealed replay neither prepares nor waits for a store writer");
        drop(held);
        assert_successful_change(&replay, 1);
        assert!(replay["replayed"].is_string(), "{replay:?}");
        assert_eq!(replay["commit"]["sha"], first["commit"]["sha"]);
        assert_eq!(repo.branch_head(), head);
        assert_eq!(repo.read("replay-coordinate.txt"), "head\ntail\n");
    }
}

#[tokio::test]
async fn a_write_whose_publication_failed_is_not_replayed_as_committed() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("notes.txt", "tail\n");
    repo.open_remote_pr_on_branch().await;
    repo.break_origin();

    let payload = json!({
        "changes": [{
            "target": "file:notes.txt",
            "mode": "patch",
            "payload": { "old_string": "tail", "new_string": "head\ntail" }
        }],
        "commit_msg": "prepend head"
    });

    let first = repo
        .change_report_as_tool_use("toolu_unpublished", payload.clone())
        .await;
    assert_eq!(
        first["commit"]["status"], "sealed locally; unpublished",
        "a commit whose required push failed must not report as committed: {first:?}"
    );

    let replay = repo
        .change_report_as_tool_use("toolu_unpublished", payload)
        .await;
    assert_eq!(
        replay["commit"]["status"], "sealed locally; unpublished",
        "the redelivery must be answered with what actually happened: {replay:?}"
    );
    assert_eq!(
        replay["commit"]["sha"], first["commit"]["sha"],
        "and with the commit the first delivery landed, not a second one"
    );
    assert_eq!(
        repo.read("notes.txt"),
        "head\ntail\n",
        "the redelivery must still not re-apply the patch"
    );
}

async fn bind_remote_pr_to_job(repo: &ChangeTestRepo) {
    let db = &repo.orch.db.local;
    cairn_core::github::credentials::testing::connect(db, 123, TEST_KEY, 999).await;
    db.execute(
        "INSERT INTO merge_requests
         (id, job_id, project_id, title, source_branch, target_branch, status, is_local, opened_at, updated_at, github_pr_number, github_pr_url)
         VALUES ('mr-deferred', 'job-change', ?1, 'Old title', 'agent/CHG-1-builder-0', 'main', 'open', 0, 1, 1, 4242, 'https://github.com/octo/widget/pull/4242')",
        cairn_db::turso::params![repo.project_id.clone()],
    )
    .await
    .unwrap();
}

fn file_and_create_pr_payload() -> serde_json::Value {
    json!({
        "changes": [
            {
                "target": "file:notes.txt",
                "mode": "patch",
                "payload": { "old_string": "tail", "new_string": "head\ntail" }
            },
            {
                "target": "cairn://p/chg/1/1/builder/create-pr",
                "mode": "create",
                "payload": { "title": "Deferred title", "body": "Deferred body" }
            }
        ],
        "commit_msg": "prepend head"
    })
}

#[tokio::test]
async fn a_mixed_batch_syncs_its_create_pr_artifact_after_releasing_its_locks() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("notes.txt", "tail\n");
    bind_remote_pr_to_job(&repo).await;
    let edits = cairn_pr::actions::prose_edit_seam::install(repo.project.path(), |_| {
        Err("scripted: GitHub refused the edit".to_string())
    });

    let first = repo
        .change_report_as_tool_use("toolu_deferred_sync", file_and_create_pr_payload())
        .await;

    assert!(first["commit"]["sha"].is_string(), "{first:?}");
    assert_eq!(repo.read("notes.txt"), "head\ntail\n");
    let probes = edits.probes();
    assert_eq!(probes.len(), 1, "one pull-request edit: {probes:?}");
    assert_eq!(probes[0].pr_number, 4242);
    assert_eq!(
        probes[0].store_lock_holder, None,
        "the pull request is edited with the store lock free"
    );
    assert_eq!(
        probes[0].branch_reservation_holder, None,
        "and with the branch reservation free"
    );
    let summary = assert_applied_pr_sync(&first, "scripted: GitHub refused the edit");
    assert!(summary.contains("sync is blocked"), "{first:?}");

    let replay = repo
        .change_report_as_tool_use("toolu_deferred_sync", file_and_create_pr_payload())
        .await;
    assert_eq!(replay["commit"]["sha"], first["commit"]["sha"]);
    assert_applied_pr_sync(&replay, "scripted: GitHub refused the edit");
    assert_eq!(edits.probes().len(), 1, "a redelivery edits nothing again");
}

fn assert_applied_pr_sync<'a>(report: &'a serde_json::Value, message: &str) -> &'a str {
    assert!(
        !report["failures"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|failure| failure["index"] == 1),
        "a saved artifact was not refused: {report:?}"
    );
    let summary = report["applied"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["index"] == 1)
        .and_then(|change| change["summary"].as_str())
        .expect("the artifact was stored");
    assert!(
        summary.contains("version 1") && summary.contains(message),
        "{report:?}"
    );
    summary
}

#[tokio::test]
async fn a_failed_branch_push_leaves_the_deferred_create_pr_sync_unsynced() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("notes.txt", "tail\n");
    bind_remote_pr_to_job(&repo).await;
    repo.break_origin();
    let edits = cairn_pr::actions::prose_edit_seam::install(repo.project.path(), |_| Ok(()));

    let first = repo
        .change_report_as_tool_use("toolu_deferred_unpublished", file_and_create_pr_payload())
        .await;

    assert_eq!(
        first["commit"]["status"], "sealed locally; unpublished",
        "{first:?}"
    );
    assert_applied_pr_sync(&first, "branch push failed");
    assert!(
        first["failures"]
            .as_array()
            .unwrap()
            .iter()
            .any(|failure| failure["kind"] == "publication"),
        "{first:?}"
    );
    let held = repo
        .orch
        .db
        .local
        .query_opt_text(
            "SELECT prose_hold_artifact_id FROM merge_requests WHERE id = 'mr-deferred'",
            (),
        )
        .await
        .unwrap();
    assert!(held.is_some(), "the saved version still owes publication");
    assert!(
        edits.probes().is_empty(),
        "no pull-request edit after a failed push"
    );
    let replay = repo
        .change_report_as_tool_use("toolu_deferred_unpublished", file_and_create_pr_payload())
        .await;
    assert_applied_pr_sync(&replay, "branch push failed");
}

#[tokio::test]
async fn distinct_tool_use_ids_still_apply_independently() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write(
        "contracts.rs",
        "pub const PROJECT_IMAGE_CONTRACT: Contract = Contract {\n    name: \"image\",\n};\n",
    );

    let first = repo
        .change_report_as_tool_use("toolu_one", anchor_preserving_insertion("first insert"))
        .await;
    assert_successful_change(&first, 1);
    let second = repo
        .change_report_as_tool_use("toolu_two", anchor_preserving_insertion("second insert"))
        .await;
    assert_successful_change(&second, 1);

    let landed = repo.read("contracts.rs");
    assert_eq!(
        landed.matches("PROJECT_IMAGES_CONTRACT").count(),
        2,
        "distinct tool calls are distinct edits: {landed}"
    );
    assert_ne!(first["commit"]["sha"], second["commit"]["sha"]);
}

#[tokio::test]
async fn stop_after_real_file_write_settlement_replays_authoritative_provider_context() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let tool_use_id = "tool-stop-file";
    let payload = json!({
        "changes": [{"target": "file:stopped.txt", "mode": "create",
                     "payload": {"content": "durable\n"}}],
        "commit_msg": "write before stop"
    });
    record_write_call(&repo.orch.db.local, tool_use_id, &payload).await;
    let gate = gate_settled_delivery("run-change", tool_use_id);
    let mut request = make_request(repo.cwd(), payload);
    request.run_id = Some("run-change".to_string());
    request.tool_use_id = Some(tool_use_id.to_string());

    let (delivered, ()) = tokio::join!(handle_write(&repo.orch, &request), async {
        gate.entered().await;
        lifecycle::stop_session(&repo.orch, "run-change").unwrap();
        gate.release();
    });

    let report: serde_json::Value = serde_json::from_str(&delivered).unwrap();
    let sha = report["commit"]["sha"].as_str().unwrap();
    assert_eq!(sha, repo.branch_head());
    assert_eq!(repo.read("stopped.txt"), "durable\n");
    let stopped = stopped_result(&repo.orch.db.local, tool_use_id).await;
    let resumed = resumed_model_context(&repo);
    assert!(stopped.contains(sha), "{stopped}");
    assert!(resumed.contains(sha), "{resumed}");
    let effects = replacement_effects(&repo).await;
    assert!(!effects.blocks_admission);
    let notice = effects.context().unwrap();
    assert!(notice.contains("File changes: 1 applied."), "{notice}");
    assert!(notice.contains("Commits: 1 applied."), "{notice}");
    assert!(notice.contains(sha), "{notice}");
    for private in ["stopped.txt", "durable", "write before stop"] {
        assert!(!notice.contains(private), "{notice}");
    }
    assert_eq!(repo.read("stopped.txt"), "durable\n");
    assert_eq!(repo.branch_head(), sha);
}

#[tokio::test]
async fn stop_after_real_resource_write_settlement_replays_exactly_once_provider_context() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let tool_use_id = "tool-stop-resource";
    repo.orch
        .db
        .local
        .execute(
            "UPDATE projects SET next_issue_number = 100 WHERE id = ?1",
            (repo.project_id.clone(),),
        )
        .await
        .unwrap();
    let payload = json!({
        "changes": [
            {"target": "cairn://p/chg/messages", "mode": "append",
             "payload": {"content": "settled once"}},
            {"target": "cairn://p/chg/issues", "mode": "append",
             "payload": {"title": "ISSUE_EFFECT_SOURCE_CANARY"}}
        ]
    });
    record_write_call(&repo.orch.db.local, tool_use_id, &payload).await;
    let gate = gate_settled_delivery("run-change", tool_use_id);
    let mut request = make_request(repo.cwd(), payload);
    request.run_id = Some("run-change".to_string());
    request.tool_use_id = Some(tool_use_id.to_string());

    let (delivered, ()) = tokio::join!(handle_write(&repo.orch, &request), async {
        gate.entered().await;
        lifecycle::stop_session(&repo.orch, "run-change").unwrap();
        gate.release();
    });

    let report = parse_report(&delivered);
    assert_successful_change(&report, 2);
    assert_eq!(
        common::scalar_i64_by_id(
            &repo.orch.db.local,
            "SELECT COUNT(*) FROM messages WHERE channel_type = 'project' AND channel_id = (SELECT key FROM projects WHERE id = ?1) AND content = 'settled once'",
            &repo.project_id,
        )
        .await,
        1
    );
    let stopped = stopped_result(&repo.orch.db.local, tool_use_id).await;
    let resumed = resumed_model_context(&repo);
    let stopped_event = parse_report(&stopped);
    let stopped_report = parse_report(stopped_event["toolResult"].as_str().unwrap());
    assert_eq!(stopped_report["applied"], report["applied"]);
    let effects = replacement_effects(&repo).await;
    assert!(!effects.blocks_admission);
    let notice = effects.context().unwrap();
    assert!(notice.contains("Messages: 1 applied."), "{notice}");
    assert!(notice.contains("Issue changes: 1 applied."), "{notice}");
    assert!(!notice.contains("ISSUE_EFFECT_SOURCE_CANARY"), "{notice}");
    assert_eq!(
        common::scalar_i64_by_id(
            &repo.orch.db.local,
            "SELECT COUNT(*) FROM issues WHERE project_id = ?1 AND title = 'ISSUE_EFFECT_SOURCE_CANARY'",
            &repo.project_id,
        ).await,
        1,
        "replacement effects accounting must not undo the issue"
    );
    assert!(!notice.contains("settled once"), "{notice}");
    assert!(!notice.contains("cairn://p/chg/messages"), "{notice}");
    let summary = report["applied"][0]["summary"].as_str().unwrap();
    assert!(!summary.is_empty(), "{report}");
    assert!(resumed.contains(summary), "{resumed}");
    assert_eq!(
        common::scalar_i64_by_id(
            &repo.orch.db.local,
            "SELECT COUNT(*) FROM events WHERE run_id = ?1 AND event_type = 'tool_result'",
            "run-change",
        )
        .await,
        1
    );
}

fn three_appends() -> serde_json::Value {
    json!({
        "changes": (0..3).map(|n| json!({
            "target": "cairn://p/chg/messages",
            "mode": "append",
            "payload": {"content": format!("item-{n}")}
        })).collect::<Vec<_>>()
    })
}

async fn guarded_request(
    repo: &ChangeTestRepo,
    tool_use_id: &str,
    payload: &serde_json::Value,
) -> McpCallbackRequest {
    record_write_call(&repo.orch.db.local, tool_use_id, payload).await;
    let mut request = make_request(repo.cwd(), payload.clone());
    request.run_id = Some("run-change".to_string());
    request.tool_use_id = Some(tool_use_id.to_string());
    request
}

async fn item_counts(repo: &ChangeTestRepo) -> Vec<i64> {
    let mut counts = Vec::new();
    for n in 0..3 {
        counts.push(
            repo.orch
                .db
                .local
                .query_opt_i64(
                    "SELECT COUNT(*) FROM messages WHERE content = ?1",
                    params![format!("item-{n}")],
                )
                .await
                .unwrap()
                .unwrap_or(0),
        );
    }
    counts
}

fn indices(report: &serde_json::Value, key: &str) -> Vec<u64> {
    report[key]
        .as_array()
        .map(|entries| {
            entries
                .iter()
                .filter_map(|entry| entry["index"].as_u64())
                .collect()
        })
        .unwrap_or_default()
}

fn unsettled_note(report: &serde_json::Value, index: u64) -> String {
    assert!(
        report["failures"]
            .as_array()
            .is_none_or(|failures| failures.iter().all(|failure| failure["index"] != index)),
        "a stopped item is never a failure: {report}"
    );
    report["unsettled"]
        .as_array()
        .and_then(|items| items.iter().find(|item| item["index"] == index))
        .map(|item| {
            format!(
                "{}: {}",
                item["state"].as_str().unwrap_or_default(),
                item["note"].as_str().unwrap_or_default()
            )
        })
        .unwrap_or_default()
}

async fn replay_within(repo: &ChangeTestRepo, request: &McpCallbackRequest) -> serde_json::Value {
    let replayed = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        handle_write(&repo.orch, request),
    )
    .await
    .expect("a stopped write's row is sealed, so a replay answers within 5s");
    parse_report(&replayed)
}

#[tokio::test]
async fn a_write_stopped_between_items_reports_exactly_what_it_applied() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let tool_use_id = "tool-stop-between-items";
    let payload = three_appends();
    let request = guarded_request(&repo, tool_use_id, &payload).await;
    let gate = gate_resource_item("run-change", tool_use_id, 2, ItemPhase::BeforeDispatch);

    let (delivered, ()) = tokio::join!(handle_write(&repo.orch, &request), async {
        gate.entered().await;
        let orch = repo.orch.clone();
        let stopper =
            tokio::task::spawn_blocking(move || lifecycle::stop_session(&orch, "run-change"));
        while !repo.orch.write_stops.is_raised("run-change", tool_use_id) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        gate.release();
        stopper.await.unwrap().unwrap();
    });

    let delivered = parse_report(&delivered);
    assert_eq!(indices(&delivered, "applied"), vec![0, 1], "{delivered}");
    assert_eq!(indices(&delivered, "unsettled"), vec![2], "{delivered}");
    assert_eq!(item_counts(&repo).await, vec![1, 1, 0]);

    let stopped = parse_report(&stopped_result(&repo.orch.db.local, tool_use_id).await);
    let stopped = parse_report(stopped["toolResult"].as_str().unwrap());
    assert_eq!(indices(&stopped, "applied"), vec![0, 1], "{stopped}");
    assert!(
        unsettled_note(&stopped, 2).starts_with("not_started: not applied"),
        "{stopped}"
    );
    assert!(
        stopped["interrupted_during_write"]
            .as_str()
            .is_some_and(|note| note.contains("do not resend them")),
        "{stopped}"
    );
    assert!(
        stopped.get("interrupted_after_effect").is_none(),
        "{stopped}"
    );

    let replayed = replay_within(&repo, &request).await;
    assert!(replayed.get("replayed").is_some(), "{replayed}");
    assert_eq!(indices(&replayed, "applied"), vec![0, 1], "{replayed}");
    assert_eq!(indices(&replayed, "unsettled"), vec![2], "{replayed}");
    assert_eq!(
        item_counts(&repo).await,
        vec![1, 1, 0],
        "the replay ran nothing"
    );
}

#[tokio::test]
async fn a_write_dropped_between_items_seals_what_it_applied() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let tool_use_id = "tool-drop-between-items";
    let payload = three_appends();
    let request = guarded_request(&repo, tool_use_id, &payload).await;
    let gate = gate_resource_item("run-change", tool_use_id, 2, ItemPhase::BeforeDispatch);
    {
        let mut delivery = std::pin::pin!(handle_write(&repo.orch, &request));
        tokio::select! {
            _ = &mut delivery => panic!("the write must park before item 2"),
            () = gate.entered() => {}
        }
    }

    let replayed = replay_within(&repo, &request).await;
    assert_eq!(indices(&replayed, "applied"), vec![0, 1], "{replayed}");
    assert!(
        unsettled_note(&replayed, 2).starts_with("not_started: not applied"),
        "{replayed}"
    );
    assert_eq!(item_counts(&repo).await, vec![1, 1, 0]);
}

#[tokio::test]
async fn a_write_dropped_during_an_item_reports_it_not_confirmed() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let tool_use_id = "tool-drop-during-item";
    let payload = three_appends();
    let request = guarded_request(&repo, tool_use_id, &payload).await;
    let gate = gate_resource_item("run-change", tool_use_id, 2, ItemPhase::AfterDispatch);
    {
        let mut delivery = std::pin::pin!(handle_write(&repo.orch, &request));
        tokio::select! {
            _ = &mut delivery => panic!("the write must park after item 2 dispatched"),
            () = gate.entered() => {}
        }
    }
    assert_eq!(item_counts(&repo).await, vec![1, 1, 1]);

    let replayed = replay_within(&repo, &request).await;
    assert_eq!(indices(&replayed, "applied"), vec![0, 1], "{replayed}");
    assert!(
        unsettled_note(&replayed, 2).starts_with("unconfirmed: not confirmed"),
        "{replayed}"
    );
    assert_eq!(
        item_counts(&repo).await,
        vec![1, 1, 1],
        "the replay ran nothing"
    );
}

fn file_then_three_appends() -> serde_json::Value {
    let mut changes = vec![json!({
        "target": "file:mixed.txt",
        "mode": "create",
        "payload": {"content": "mixed\n"}
    })];
    changes.extend(
        three_appends()["changes"]
            .as_array()
            .unwrap()
            .iter()
            .cloned(),
    );
    json!({ "changes": changes, "commit_msg": "mixed write" })
}

#[tokio::test]
async fn a_mixed_write_dropped_between_items_runs_nothing_twice() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let tool_use_id = "tool-mixed-drop";
    let payload = file_then_three_appends();
    let request = guarded_request(&repo, tool_use_id, &payload).await;
    let head = repo.branch_head();
    let gate = gate_resource_item("run-change", tool_use_id, 3, ItemPhase::BeforeDispatch);
    {
        let mut delivery = std::pin::pin!(handle_write(&repo.orch, &request));
        tokio::select! {
            _ = &mut delivery => panic!("the write must park before item 3"),
            () = gate.entered() => {}
        }
    }

    let replayed = replay_within(&repo, &request).await;
    assert!(replayed.get("replayed").is_some(), "{replayed}");
    assert_eq!(indices(&replayed, "applied"), vec![1, 2], "{replayed}");
    assert!(
        unsettled_note(&replayed, 0).starts_with("not_applied: not applied"),
        "the file item was never committed: {replayed}"
    );
    assert!(
        unsettled_note(&replayed, 3).starts_with("not_started: not applied"),
        "{replayed}"
    );
    assert_eq!(
        item_counts(&repo).await,
        vec![1, 1, 0],
        "the replay ran nothing"
    );
    assert_eq!(repo.branch_head(), head, "nothing was committed");
    assert!(!repo.logical_exists("mixed.txt"));
}

#[tokio::test]
async fn a_mixed_write_stopped_between_items_commits_nothing() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let tool_use_id = "tool-mixed-stop";
    let payload = file_then_three_appends();
    let request = guarded_request(&repo, tool_use_id, &payload).await;
    let head = repo.branch_head();
    let gate = gate_resource_item("run-change", tool_use_id, 3, ItemPhase::BeforeDispatch);

    let (delivered, ()) = tokio::join!(handle_write(&repo.orch, &request), async {
        tokio::time::timeout(std::time::Duration::from_secs(60), gate.entered())
            .await
            .expect("the write must park before item 3");
        let orch = repo.orch.clone();
        let stopper =
            tokio::task::spawn_blocking(move || lifecycle::stop_session(&orch, "run-change"));
        while !repo.orch.write_stops.is_raised("run-change", tool_use_id) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        gate.release();
        stopper.await.unwrap().unwrap();
    });

    let delivered = parse_report(&delivered);
    assert_eq!(indices(&delivered, "applied"), vec![1, 2], "{delivered}");
    assert_eq!(indices(&delivered, "unsettled"), vec![0, 3], "{delivered}");
    assert_eq!(item_counts(&repo).await, vec![1, 1, 0]);
    assert_eq!(repo.branch_head(), head, "nothing was committed");

    let stopped = parse_report(&stopped_result(&repo.orch.db.local, tool_use_id).await);
    let stopped = parse_report(stopped["toolResult"].as_str().unwrap());
    assert_eq!(indices(&stopped, "applied"), vec![1, 2], "{stopped}");
    for index in [0, 3] {
        assert!(
            unsettled_note(&stopped, index).contains("not applied"),
            "{stopped}"
        );
    }

    let replayed = replay_within(&repo, &request).await;
    assert!(replayed.get("replayed").is_some(), "{replayed}");
    assert_eq!(indices(&replayed, "applied"), vec![1, 2], "{replayed}");
    assert_eq!(
        item_counts(&repo).await,
        vec![1, 1, 0],
        "the replay ran nothing"
    );
    assert_eq!(repo.branch_head(), head, "the replay committed nothing");
}

#[tokio::test]
async fn a_mixed_write_whose_file_edit_failed_replays_without_rerunning_its_appends() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let mut payload = file_then_three_appends();
    payload["changes"][0] = json!({
        "target": "file:absent.txt",
        "mode": "patch",
        "payload": {"old_string": "no such anchor", "new_string": "never"}
    });
    let changes = payload["changes"].as_array_mut().unwrap();
    changes.extend((0..120).map(|n| {
        json!({
            "target": "cairn://p/chg/messages",
            "mode": "append",
            "payload": {"content": format!("pad-{n}")}
        })
    }));
    let request = guarded_request(&repo, "tool-mixed-file-failed", &payload).await;
    let head = repo.branch_head();

    let limit = cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES;
    let report = handle_write(&repo.orch, &request).await;
    assert!(report.len() > limit, "the report outgrows the limit");
    let fitted =
        cairn_mcp::handlers::write::fit_report_to_delivery(&repo.orch, &request, report, limit)
            .await;
    let shown = cairn_common::delivery::change_result_text(&fitted);
    assert!(shown.is_error, "{}", shown.text);
    assert!(
        shown
            .text
            .starts_with("1 of 124 changes failed: [0] file:absent.txt patch"),
        "{}",
        shown.text
    );
    assert!(shown.text.len() <= limit, "{} bytes", shown.text.len());
    let footer = shown.text.rsplit("continue: ").next().unwrap();
    assert!(
        footer.starts_with("cairn://") && footer.contains("/chat/") && footer.ends_with(']'),
        "{}",
        shown.text
    );
    assert_eq!(item_counts(&repo).await, vec![1, 1, 1]);
    let replayed = replay_within(&repo, &request).await;
    assert!(replayed.get("replayed").is_some(), "{replayed}");
    assert_eq!(
        indices(&replayed, "applied"),
        (1..=123).collect::<Vec<u64>>(),
        "every append replays as applied, none runs again: {replayed}"
    );
    assert_eq!(indices(&replayed, "failures"), vec![0], "{replayed}");
    assert_eq!(
        item_counts(&repo).await,
        vec![1, 1, 1],
        "the replay ran nothing"
    );
    assert_eq!(repo.branch_head(), head, "nothing was committed");
}

#[tokio::test]
async fn a_failed_resource_only_write_replays_its_failure() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let payload = json!({
        "atomic": true,
        "changes": [{
            "target": "cairn://p/missing/messages",
            "mode": "append",
            "payload": { "content": "never appended" }
        }]
    });

    record_write_call(&repo.orch.db.local, "toolu_resource_failure", &payload).await;
    let first = repo
        .change_report_as_tool_use("toolu_resource_failure", payload.clone())
        .await;
    let replay = repo
        .change_report_as_tool_use("toolu_resource_failure", payload)
        .await;

    assert_eq!(failure_count(&first), 1, "{first:?}");
    assert!(replay["replayed"].is_string(), "{replay:?}");
    assert_eq!(replay["failures"], first["failures"]);
    let effects = replacement_effects(&repo).await;
    assert!(!effects.blocks_admission);
    let notice = effects.context().unwrap();
    assert!(notice.contains("Messages: 1 failed."), "{notice}");
    assert!(!notice.contains("applied"), "{notice}");
    assert!(!notice.contains("never appended"), "{notice}");
    assert!(!notice.contains("missing"), "{notice}");
}

fn revert_payload(commit: &str) -> serde_json::Value {
    json!({
        "changes": [{
            "target": "file:",
            "mode": "revert",
            "payload": { "commit": commit }
        }],
        "commit_msg": "revert selected change"
    })
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn handler_revert_preserves_disjoint_work_reports_paths_and_records_ledger() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };

    let selected = repo
        .change_report(json!({
            "changes": [
                { "target": "file:selected.txt", "mode": "create", "payload": { "content": "selected\n" } },
                { "target": "file:also-selected.txt", "mode": "create", "payload": { "content": "also\n" } }
            ],
            "commit_msg": "selected change"
        }))
        .await;
    assert_successful_change(&selected, 2);
    let selected_sha = selected["commit"]["sha"].as_str().unwrap();

    let later = repo
        .change_report(json!({
            "changes": [{
                "target": "file:later.txt",
                "mode": "create",
                "payload": { "content": "later\n" }
            }],
            "commit_msg": "disjoint later change"
        }))
        .await;
    assert_successful_change(&later, 1);

    let reverted = repo
        .change_report_as_tool_use("toolu_revert_success", revert_payload(selected_sha))
        .await;
    assert_successful_change(&reverted, 1);
    assert!(!repo.logical_exists("selected.txt"));
    assert!(!repo.logical_exists("also-selected.txt"));
    assert_eq!(repo.read("later.txt"), "later\n");
    assert_eq!(
        count_rows(
            &repo.orch.db.local,
            "SELECT COUNT(*) FROM file_changes WHERE job_id = 'job-change' AND status = 'deleted' AND file_path IN ('selected.txt', 'also-selected.txt') AND additions = 0 AND deletions = 1"
        )
        .await,
        2,
        "the handler must ledger the inverse changes, not the original additions"
    );

    let replay = repo
        .change_report_as_tool_use("toolu_revert_success", revert_payload(selected_sha))
        .await;
    assert!(replay["replayed"].is_string(), "{replay:?}");
    assert_eq!(replay["commit"]["sha"], reverted["commit"]["sha"]);
    assert_eq!(replay["applied"], reverted["applied"]);
    assert_eq!(
        count_rows(
            &repo.orch.db.local,
            "SELECT COUNT(*) FROM file_changes WHERE job_id = 'job-change' AND status = 'deleted' AND file_path IN ('selected.txt', 'also-selected.txt')"
        )
        .await,
        2,
        "a replayed revert must not duplicate the file-change ledger"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn handler_revert_overlap_failure_leaves_head_and_ledger_unchanged() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };

    let selected = repo
        .change_report(json!({
            "changes": [{
                "target": "file:shared.txt",
                "mode": "create",
                "payload": { "content": "selected\n" }
            }],
            "commit_msg": "selected change"
        }))
        .await;
    assert_successful_change(&selected, 1);
    let selected_sha = selected["commit"]["sha"].as_str().unwrap();
    let later = repo
        .change_report(json!({
            "changes": [{
                "target": "file:shared.txt",
                "mode": "replace",
                "payload": { "content": "later\n" }
            }],
            "commit_msg": "overlapping later change"
        }))
        .await;
    assert_successful_change(&later, 1);
    let ledger_before = count_rows(
        &repo.orch.db.local,
        "SELECT COUNT(*) FROM file_changes WHERE job_id = 'job-change'",
    )
    .await;

    let failed = repo
        .change_report_as_tool_use("toolu_revert_overlap", revert_payload(selected_sha))
        .await;
    assert_eq!(failure_count(&failed), 1, "{failed:?}");
    assert_eq!(failed["applied"], json!([]), "{failed:?}");
    assert!(failed.get("partial_success").is_none(), "{failed:?}");
    assert!(failed.get("commit").is_none(), "{failed:?}");
    assert_eq!(repo.read("shared.txt"), "later\n");
    assert_eq!(
        count_rows(
            &repo.orch.db.local,
            "SELECT COUNT(*) FROM file_changes WHERE job_id = 'job-change'",
        )
        .await,
        ledger_before
    );

    let retry = repo
        .change_report_as_tool_use("toolu_revert_overlap", revert_payload(selected_sha))
        .await;
    assert_eq!(retry["failures"], failed["failures"]);
    assert!(
        retry.get("replayed").is_none(),
        "failed file writes remain retryable"
    );
    assert_eq!(retry["applied"], json!([]), "{retry:?}");
    assert_eq!(repo.read("shared.txt"), "later\n");
}

#[tokio::test]
async fn change_preview_uses_logical_head_and_applies_without_a_checkout() {
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    repo.write("lib.rs", "old();\n");
    repo.write("stale.rs", "old();\n");
    std::fs::write(repo.path("asset.png"), [0x89, 0x50, 0xff, 0x00]).unwrap();
    repo.write("symbols.rs", "fn alpha() {}\nfn call() { alpha(); }\n");
    assert_successful_change(
        &repo
            .change_report(json!({
                "changes": [{
                    "target": "file:stale.rs", "mode": "replace",
                    "payload": { "content": "logical();\n" }
                }],
                "commit_msg": "advance past checkout"
            }))
            .await,
        1,
    );
    let head = repo.branch_head();
    let empty = tempfile::tempdir().unwrap();
    for cwd in [empty.path(), repo.dir.path()] {
        let payload = json!({
            "changes": [
                {
                    "target": "file:", "mode": "unified_patch",
                    "payload": { "patch": "*** Begin Patch\n*** Add File: add.rs\n+add();\n*** Update File: lib.rs\n@@ -1,1 +1,1 @@\n-old();\n+new();\n*** End Patch\n" }
                },
                {
                    "target": "file:stale.rs", "mode": "patch",
                    "payload": { "old_string": "logical();", "new_string": "patched();" }
                },
                {
                    "target": "file:symbols.rs", "mode": "rename",
                    "payload": { "old_name": "alpha", "new_name": "beta" }
                }
            ],
            "preview": true, "atomic": true
        });
        repo.orch
            .db
            .local
            .execute("DELETE FROM events WHERE run_id = 'run-change'", ())
            .await
            .unwrap();
        record_write_call(&repo.orch.db.local, "toolu-preview", &payload).await;
        let mut request = make_request_as_run(cwd.to_str().unwrap(), payload, Some("run-change"));
        request.tool_use_id = Some("toolu-preview".to_string());
        let store = jj::project_store_dir(repo.config.path(), repo.project.path());
        repo.orch.db.local.execute(
            "INSERT INTO run_batch_detached(request_id,job_id,run_id,label,commits,holds_branch,state,reason,created_ms)
             VALUES('preview-active-batch','job-change','run-change','read-only batch',0,1,'running','test',1)",
            (),
        ).await.unwrap();
        let held = repo.orch.hold_jj_store_lock_for_test(&store).await;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            handle_write(&repo.orch, &request),
        )
        .await
        .expect("preview must not wait for a write hold");
        assert!(repo.orch.jj_store_lock_waiters_for_test(&store).is_empty());
        drop(held);
        repo.orch
            .db
            .local
            .execute(
                "DELETE FROM run_batch_detached WHERE request_id = 'preview-active-batch'",
                (),
            )
            .await
            .unwrap();
        let report = parse_report(&result);
        assert_successful_change(&report, 4);
        assert_eq!(repo.branch_head(), head);
        let targets = report["target_hashes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hash| hash["target"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            targets,
            vec![
                "file:",
                "file:add.rs",
                "file:lib.rs",
                "file:stale.rs",
                "file:symbols.rs"
            ]
        );
        assert_eq!(report["target_hashes"][0]["kind"], "logical-tree");
        assert!(!report["target_hashes"][1]["exists"].as_bool().unwrap());
        assert!(report["target_hashes"][3]["exists"].as_bool().unwrap());
        assert_eq!(
            std::fs::read_to_string(repo.path("stale.rs")).unwrap(),
            "old();\n"
        );
        assert!(!empty.path().join("lib.rs").exists());
        if cwd == empty.path() {
            continue;
        }
        repo.orch.db.local.execute(
            "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at)
             VALUES ('preview-result','run-change','session-change',2,1,'tool_result',?1,1)",
            params![json!({"toolUseId":"toolu-preview","toolResult":result}).to_string()],
        ).await.unwrap();
        let apply_request = make_request_as_run(
            empty.path().to_str().unwrap(),
            json!({
                "changes": [{"target":report["apply_uri"],"mode":"apply"}],
                "commit_msg":"apply logical preview"
            }),
            Some("run-change"),
        );
        let applied = parse_report(&handle_write(&repo.orch, &apply_request).await);
        assert_successful_change(&applied, 4);
        assert_eq!(
            repo.read("symbols.rs"),
            "fn beta() {}\nfn call() { beta(); }\n"
        );
        assert_eq!(repo.read("lib.rs"), "new();\n");
        assert_eq!(repo.read("stale.rs"), "patched();\n");
        assert_eq!(repo.read("add.rs"), "add();");
        assert!(!empty.path().join("lib.rs").exists());
    }
}

async fn tool_results_for(db: &LocalDb, tool_use_id: &str) -> Vec<serde_json::Value> {
    let tool_use_id = tool_use_id.to_string();
    db.read(move |conn| {
        let tool_use_id = tool_use_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT data FROM events WHERE event_type = 'tool_result'
                     AND json_extract(data, '$.toolUseId') = ?1",
                    params![tool_use_id.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(serde_json::from_str(&row.text(0)?).unwrap());
            }
            Ok(out)
        })
    })
    .await
    .unwrap()
}

fn kill_for_silence(repo: &ChangeTestRepo) -> tokio::task::JoinHandle<Result<(), String>> {
    let orch = repo.orch.clone();
    tokio::task::spawn_blocking(move || {
        lifecycle::kill_session_with_reason(
            &orch,
            "run-change",
            "provider_silence_recovery",
            lifecycle::TerminalPolicy::Keep,
        )
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_cut_off_before_its_commit_is_answered_once_as_nothing_applied() {
    use cairn_core::internal::callback::delivery::{serve_delivery, Delivery, DropAction};
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let tool_use_id = "toolu-cut-before-seal";
    let payload = json!({
        "changes": [
            {"target": "file:one.txt", "mode": "create", "payload": {"content": "1\n"}},
            {"target": "file:two.txt", "mode": "create", "payload": {"content": "2\n"}}
        ],
        "commit_msg": "two files"
    });
    let request = guarded_request(&repo, tool_use_id, &payload).await;
    let head = repo.branch_head();
    let (reached, _resume) = cairn_mcp::handlers::write::test_pause::before_seal(tool_use_id);
    let delivery = Delivery::new();
    let orch = repo.orch.clone();
    let write = cairn_common::task::spawn(serve_delivery(delivery.clone(), async move {
        handle_write(&orch, &request).await
    }));
    tokio::time::timeout(std::time::Duration::from_secs(60), reached.notified())
        .await
        .expect("the write parks before it seals");

    assert_eq!(delivery.on_unanswered_drop(), DropAction::Abort);
    write.abort();
    assert!(write.await.unwrap_err().is_cancelled());
    kill_for_silence(&repo).await.unwrap().unwrap();

    let results = tool_results_for(&repo.orch.db.local, tool_use_id).await;
    assert_eq!(results.len(), 1, "{results:?}");
    let result = &results[0];
    assert_eq!(result["raw"]["reason"], "process_lost", "{result}");
    assert_eq!(result["raw"]["effect"], "none", "{result}");
    assert_eq!(
        result["raw"]["exit_reason"], "provider_silence_recovery",
        "{result}"
    );
    result["toolResult"].as_str().unwrap();
    assert_eq!(repo.branch_head(), head, "nothing was committed");
    assert!(!repo.logical_exists("one.txt"));
    assert!(!repo.logical_exists("two.txt"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_cut_off_after_its_commit_finishes_and_is_answered_once_as_landed() {
    use cairn_core::internal::callback::delivery::{serve_delivery, Delivery, DropAction};
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let tool_use_id = "toolu-cut-after-commit";
    let payload = json!({
        "changes": [{"target": "file:landed.txt", "mode": "create",
                     "payload": {"content": "landed\n"}}],
        "commit_msg": "landed before the kill"
    });
    let request = guarded_request(&repo, tool_use_id, &payload).await;
    let (reached, resume) = cairn_mcp::handlers::write::test_pause::after_publication(tool_use_id);
    let delivery = Delivery::new();
    let orch = repo.orch.clone();
    let write = cairn_common::task::spawn(serve_delivery(delivery.clone(), async move {
        handle_write(&orch, &request).await
    }));
    tokio::time::timeout(std::time::Duration::from_secs(60), reached.notified())
        .await
        .expect("the write parks after publishing its commit");

    assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
    let kill = kill_for_silence(&repo);
    resume.notify_one();
    kill.await.unwrap().unwrap();
    let delivered = parse_report(&write.await.unwrap());

    let sha = delivered["commit"]["sha"]
        .as_str()
        .expect("the write committed");
    assert_eq!(sha, repo.branch_head());
    assert_eq!(repo.read("landed.txt"), "landed\n");
    let rows = repo
        .orch
        .db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM write_replay_ledger WHERE run_id = 'run-change' AND tool_use_id = ?1",
            params![tool_use_id],
        )
        .await
        .unwrap();
    assert_eq!(rows, Some(1), "the publication recorded its row");
    let results = tool_results_for(&repo.orch.db.local, tool_use_id).await;
    assert_eq!(results.len(), 1, "{results:?}");
    let result = &results[0];
    assert_eq!(result["raw"]["reason"], "process_lost", "{result}");
    assert_eq!(result["raw"]["effect"], "landed", "{result}");
    assert_eq!(result["isError"], false, "{result}");
    let text = result["toolResult"].as_str().unwrap();
    assert!(text.contains(sha), "{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mixed_write_cut_off_between_items_stops_there_and_is_answered_partial() {
    use cairn_core::internal::callback::delivery::{serve_delivery, Delivery, DropAction};
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let tool_use_id = "toolu-mixed-cut-off";
    let payload = file_then_three_appends();
    let request = guarded_request(&repo, tool_use_id, &payload).await;
    let head = repo.branch_head();
    let gate = gate_resource_item("run-change", tool_use_id, 3, ItemPhase::BeforeDispatch);
    let delivery = Delivery::new();
    let orch = repo.orch.clone();
    let write = cairn_common::task::spawn(serve_delivery(delivery.clone(), async move {
        handle_write(&orch, &request).await
    }));
    tokio::time::timeout(std::time::Duration::from_secs(60), gate.entered())
        .await
        .expect("the write parks before item 3");

    assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
    assert!(repo.orch.write_stops.is_raised("run-change", tool_use_id));
    gate.release();
    let delivered = parse_report(&write.await.unwrap());
    assert_eq!(indices(&delivered, "applied"), vec![1, 2], "{delivered}");
    kill_for_silence(&repo).await.unwrap().unwrap();

    assert_eq!(item_counts(&repo).await, vec![1, 1, 0]);
    assert_eq!(repo.branch_head(), head, "nothing was committed");
    let results = tool_results_for(&repo.orch.db.local, tool_use_id).await;
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(results[0]["raw"]["effect"], "partial", "{}", results[0]);
    let text = results[0]["toolResult"].as_str().unwrap();
    let report = parse_report(text.split_once('\n').unwrap().1);
    assert_eq!(indices(&report, "applied"), vec![1, 2], "{report}");
    assert!(
        unsettled_note(&report, 0).starts_with("not_applied: not applied"),
        "{report}"
    );
    assert!(
        unsettled_note(&report, 3).starts_with("not_started: not applied"),
        "{report}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_uncorrelated_resource_write_cut_off_between_items_stops_there() {
    use cairn_core::internal::callback::delivery::{serve_delivery, Delivery, DropAction};
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let request = make_request_as_run(repo.cwd(), three_appends(), Some("run-change"));
    let gate = gate_resource_item("run-change", "", 1, ItemPhase::BeforeDispatch);
    let delivery = Delivery::new();
    let orch = repo.orch.clone();
    let write = cairn_common::task::spawn(serve_delivery(delivery.clone(), async move {
        handle_write(&orch, &request).await
    }));
    tokio::time::timeout(std::time::Duration::from_secs(60), gate.entered())
        .await
        .expect("the write parks before item 1");

    assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
    gate.release();
    let delivered = parse_report(&write.await.unwrap());

    assert_eq!(indices(&delivered, "applied"), vec![0], "{delivered}");
    assert!(
        unsettled_note(&delivered, 1).starts_with("not_started: not applied"),
        "{delivered}"
    );
    assert!(
        unsettled_note(&delivered, 2).starts_with("not_started: not applied"),
        "{delivered}"
    );
    assert_eq!(item_counts(&repo).await, vec![1, 0, 0]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_write_parked_in_bookkeeping_reads_applied_with_its_commit() {
    use cairn_core::internal::callback::delivery::{
        serve_delivery, Delivery, DropAction, ItemState,
    };
    use cairn_core::internal::callback::dispatch_types::DispatchOutput;
    use cairn_core::internal::security::{Crossing, ObservedSafe};
    use cairn_mcp::dispatch::finish_delivery;
    let Some(repo) = ChangeTestRepo::try_new().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let tool_use_id = "toolu-parked-bookkeeping";
    let payload = json!({
        "changes": [{"target": "file:parked.txt", "mode": "create",
                     "payload": {"content": "parked\n"}}],
        "commit_msg": "parked bookkeeping"
    });
    let mut request = guarded_request(&repo, tool_use_id, &payload).await;
    request.callback_id = Some("cb-parked-file".to_string());
    let (sealing, seal) = cairn_mcp::handlers::write::test_pause::before_seal(tool_use_id);
    let gate = gate_settled_delivery("run-change", tool_use_id);
    let delivery = Delivery::new();
    let write = {
        let (orch, request) = (repo.orch.clone(), request.clone());
        cairn_common::task::spawn(serve_delivery(delivery.clone(), async move {
            handle_write(&orch, &request).await
        }))
    };
    let ledger_rows = || async {
        repo.orch
            .db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM write_replay_ledger WHERE run_id = 'run-change' AND tool_use_id = ?1",
                params![tool_use_id],
            )
            .await
            .unwrap()
    };
    tokio::time::timeout(std::time::Duration::from_secs(60), sealing.notified())
        .await
        .expect("the write parks before it seals");
    assert_eq!(
        ledger_rows().await,
        Some(0),
        "no ledger write before the seal"
    );
    assert_eq!(delivery.snapshot().commit, None);

    seal.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(60), gate.entered())
        .await
        .expect("the write parks in its bookkeeping after the commit");
    let snapshot = delivery.snapshot();
    assert_eq!(snapshot.items, [ItemState::Applied]);
    let sha = snapshot
        .commit
        .expect("the accepted commit is checkpointed");
    assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
    gate.release();
    let content = write.await.unwrap();
    assert_eq!(sha, repo.branch_head());
    assert_eq!(ledger_rows().await, Some(1));

    let output = ObservedSafe::observe(
        DispatchOutput {
            content,
            ..Default::default()
        },
        Crossing::FinalResponse,
    );
    finish_delivery(&repo.orch, &request, &delivery, &output).await;
    let notice = repo
        .orch
        .db
        .local
        .query_one(
            "SELECT content FROM suppressed_wakes WHERE source_kind = 'write_outcome'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert!(
        notice.contains(&format!(
            "It has now finished: 1 applied (commit {})",
            &sha[..12]
        )),
        "{notice}"
    );
    assert!(!notice.contains("failed"), "{notice}");
}

#[path = "branch_library_write_tests.rs"]
mod branch_library_write_tests;
