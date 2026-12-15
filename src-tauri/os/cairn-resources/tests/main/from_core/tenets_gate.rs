//! Moved from cairn-core `tenets/gate_tests.rs`.

use cairn_common::identity::PrincipalRef;
use cairn_core::internal::db::DbState;
use cairn_core::internal::execution::gates::sweep::sweep_at;
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core::internal::services::testing::{RecordingProcessSpawner, TestServicesBuilder};
use cairn_core::internal::storage::{LocalDb, RowExt, SearchIndex};
use cairn_core::tenets::Answer;
use cairn_core::tenets::Answered;
use cairn_core::tenets::Proposal;
use cairn_core::tenets::Proposer;
use cairn_core::tenets::TenetOrigin;
use cairn_core::tenets::Verdict;
use serde_json::{json, Value};
use std::sync::Arc;

const NOW: i64 = 1_900_000_000;

/// The one recipe on disk; it stands for any recipe, planning ones included.
const RECIPE: &str = "chore";

/// The planning thread's session run.
const THREAD_RUN: &str = "run-thread";

/// A coordinator working issue 9: an agent, but acting for no thread.
const COORD_RUN: &str = "run-coord";

const TENET_1: &str = "cairn://p/prj/tenets/1";

struct Env {
    _temp: tempfile::TempDir,
    orch: Orchestrator,
    db: Arc<LocalDb>,
}

/// A project `prj` with a planning thread on a live session run, a
/// coordinator on issue 9, and its live children 1..=3.
async fn env(name: &str) -> Env {
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(cairn_core::internal::storage::migrated_test_db(name).await);
    let config_dir = temp.path().join("config");
    let project_dir = temp.path().join("project");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
    std::fs::create_dir_all(project_dir.join(".cairn/agents")).unwrap();
    std::fs::write(
        config_dir.join("recipes/chore.yaml"),
        include_str!("../../../../../packs/core/recipes/chore.yaml"),
    )
    .unwrap();
    std::fs::write(
        config_dir.join("agents/build.md"),
        include_str!("../../../../../packs/core/agents/build.md"),
    )
    .unwrap();
    let mut seed = format!(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, next_issue_number, created_at, updated_at)
           VALUES('p', 'default', 'Project', 'prj', '{}', 10, 1, 1);
         INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
           VALUES ('t-plan', 'p', 'plan', 'active', 'none', 1, 1);
         INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment)
           VALUES ('j-thread', 't-plan', 'p', 'thread', 'thread', 'running', 1, 1, 'thread');
         INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
           VALUES ('run-thread', 'p', 'j-thread', 'live', 1, 1);
         INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
           VALUES('ip', 'p', 9, 'Parent', 'active', 'active', 'none', 1, 1);
         INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES('ep', 'recipe', 'ip', 'p', 'running', 1, 1);
         INSERT INTO jobs(id, execution_id, project_id, issue_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
           VALUES('coord', 'ep', 'p', 'ip', 'Coordinator', 'running', 'sess', 'coordinator', 1, 1);
         INSERT INTO runs(id, project_id, job_id, issue_id, status, created_at, updated_at)
           VALUES('run-coord', 'p', 'coord', 'ip', 'live', 1, 1);",
        project_dir.display()
    );
    for number in 1..=3 {
        seed.push_str(&format!(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_issue_id, parent_job_id, created_at, updated_at)
               VALUES('i{number}', 'p', {number}, 'Issue {number}', 'active', 'active', 'none', 'ip', 'coord', 1, 1);"
        ));
    }
    db.execute_script(&seed).await.unwrap();

    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let mut clock = cairn_core::internal::services::testing::MockClock::new();
    clock.expect_now().returning(|| NOW);
    clock.expect_now_u64().returning(|| NOW as u64);
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_clock(clock)
            .with_process(RecordingProcessSpawner::new().clone())
            .build(),
    );
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(db.clone(), search)),
        services,
        config_dir,
        std::sync::Arc::new(cairn_resources::ResourcesHost),
    )
    .build();
    Env {
        _temp: temp,
        orch,
        db,
    }
}

/// The `after` list that holds a filing on tenet `number` of `prj`.
fn on_tenet(number: i64) -> Value {
    json!([{"fact": "tenet_verdict", "tenet": format!("cairn://p/prj/tenets/{number}"), "outcome": "answered"}])
}

async fn texts(env: &Env, sql: &str) -> Vec<String> {
    env.db.query_all(sql, (), |row| row.text(0)).await.unwrap()
}

async fn count(env: &Env, sql: &str) -> i64 {
    env.db.query_opt_i64(sql, ()).await.unwrap().unwrap()
}

/// The newest execution on issue `number`: (id, status).
async fn execution(env: &Env, number: i32) -> (String, String) {
    env.db
        .query_all(
            format!(
                "SELECT e.id, e.status FROM executions e JOIN issues i ON i.id = e.issue_id
                  WHERE i.number = {number} ORDER BY e.seq DESC LIMIT 1"
            ),
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
        .pop()
        .expect("an execution")
}

fn human() -> PrincipalRef {
    PrincipalRef::Human {
        issuer: "https://auth.example".into(),
        subject: "alice".into(),
        organization: None,
    }
}

async fn answer(env: &Env, number: i64, verdict: Verdict, comment: Option<&str>) -> Answered {
    answer_at(env, number, 1, verdict, comment).await
}

/// The operator's answer to revision `revision` of tenet `number`.
async fn answer_at(
    env: &Env,
    number: i64,
    revision: i64,
    verdict: Verdict,
    comment: Option<&str>,
) -> Answered {
    cairn_core::tenets::answer_and_wake(
        &env.orch,
        &env.db,
        "p",
        number,
        Answer {
            verdict,
            comment: comment.map(str::to_string),
            principal: human(),
            revision,
        },
    )
    .await
    .unwrap()
}

async fn thread_messages(env: &Env) -> Vec<String> {
    texts(
        env,
        "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-thread') ORDER BY created_at, id",
    )
    .await
}

fn request(run: Option<&str>) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: run.map(str::to_string),
        tool: "write".to_string(),
        payload: Value::Null,
        tool_use_id: None,
        origin: None,
    }
}

/// One append through the agent's own `write` path: its summary and the
/// change data it reports, or the refusal.
async fn append(
    env: &Env,
    run: &str,
    target: &str,
    payload: Value,
) -> Result<(String, Option<Value>), String> {
    cairn_resources::testing::mutations::dispatch_resource_change(
        &env.orch,
        &request(Some(run)),
        0,
        &ChangeItem {
            target: target.to_string(),
            mode: ChangeMode::Append,
            payload: Some(payload),
        },
        false,
    )
    .await
    .map(|change| (change.summary, change.data))
    .map_err(|failure| failure.error)
}

async fn write(env: &Env, run: &str, target: &str, payload: Value) -> Result<String, String> {
    append(env, run, target, payload)
        .await
        .map(|(summary, _)| summary)
}

/// A tenet the planning thread proposed through the tenets collection.
async fn proposed_tenet(env: &Env, rationale: Option<&str>) -> i64 {
    cairn_core::tenets::propose(
        &env.db,
        env.orch.services.emitter.as_ref(),
        NOW,
        &Proposer {
            project_id: "p".into(),
            thread_id: "t-plan".into(),
            principal: PrincipalRef::Agent {
                node: "cairn://p/prj/plan".into(),
                run_id: Some(THREAD_RUN.into()),
            },
        },
        Proposal {
            statement: "Plan the migration now, not after the release.".into(),
            rationale: rationale.map(str::to_string),
            supersedes: Vec::new(),
            origin: TenetOrigin::Standing,
        },
    )
    .await
    .unwrap()
    .number
}

/// The issue-`number` filing that holds on tenet `tenet`, by `run`.
async fn file_on(env: &Env, run: &str, number: i32, tenet: i64) -> String {
    write(
        env,
        run,
        &format!("cairn://p/prj/{number}/executions"),
        json!({"recipe": RECIPE, "after": on_tenet(tenet)}),
    )
    .await
    .unwrap()
}

/// `after` sent beside an issue filing's `execution` object can mean only
/// `execution.after`: the write carries it there, says so, and the filing holds.
#[tokio::test]
async fn a_top_level_after_beside_execution_files_the_issue_held() {
    let env = env("tenet-gate-top-level-after.db").await;
    let tenet = proposed_tenet(&env, None).await;
    let mut call = request(Some(THREAD_RUN));
    call.payload = json!({"changes": [{
        "target": "cairn://p/prj/issues",
        "mode": "append",
        "payload": {"title": "Held plan", "execution": {"recipe": RECIPE}, "after": on_tenet(tenet)}
    }]});
    let report = cairn_core::internal::mcp::handlers::write::handle_write(&env.orch, &call).await;
    let parsed: Value = serde_json::from_str(&report).unwrap();
    assert_eq!(parsed["applied"].as_array().unwrap().len(), 1, "{report}");
    assert!(
        report.contains("`after` \u{2192} `execution.after`"),
        "{report}"
    );
    assert_eq!(report.matches("Adjusted:").count(), 1, "{report}");
    assert_eq!(execution(&env, 10).await.1, "held");
}

/// The refusal an issue filing gets through the agent's `write`, which no
/// issue survives.
async fn filing_refusal(env: &Env, payload: Value) -> String {
    let mut call = request(Some(THREAD_RUN));
    call.payload = json!({"changes": [{"target": "cairn://p/prj/issues", "mode": "append", "payload": payload}]});
    let report = cairn_core::internal::mcp::handlers::write::handle_write(&env.orch, &call).await;
    let parsed: Value = serde_json::from_str(&report).unwrap();
    assert!(
        parsed["applied"].as_array().is_none_or(Vec::is_empty),
        "{report}"
    );
    assert_eq!(
        count(env, "SELECT COUNT(*) FROM issues WHERE number >= 10").await,
        0,
        "{report}"
    );
    parsed["failures"][0]["error"].as_str().unwrap().to_string()
}

/// A top-level `after` with no single home is refused, saying which value to
/// keep or what shape to send; one that moves still meets the gate grammar,
/// refused exactly as `execution.after` is, with the move named.
#[tokio::test]
async fn a_top_level_after_with_no_single_home_or_a_bad_clause_is_refused() {
    let env = env("tenet-gate-top-level-after-refused.db").await;
    let tenet = proposed_tenet(&env, None).await;

    let both = filing_refusal(
        &env,
        json!({"title": "t", "execution": {"recipe": RECIPE, "after": on_tenet(tenet)}, "after": on_tenet(tenet)}),
    )
    .await;
    assert!(
        both.contains("keep `execution.after` and drop the top-level `after`"),
        "{both}"
    );

    let orphan = filing_refusal(&env, json!({"title": "t", "after": on_tenet(tenet)})).await;
    assert!(
        orphan.contains("`after` belongs to `execution`")
            && orphan.contains("`execution:{recipe:\"…\", after:[…]}`"),
        "{orphan}"
    );

    let bad = json!([{"fact": "no_such_fact"}]);
    let inside = filing_refusal(
        &env,
        json!({"title": "t", "execution": {"recipe": RECIPE, "after": bad}}),
    )
    .await;
    let moved = filing_refusal(
        &env,
        json!({"title": "t", "execution": {"recipe": RECIPE}, "after": bad}),
    )
    .await;
    assert_eq!(
        moved,
        format!(
            "{inside}\nAdjusted: `changes[0].payload.after` `after` \u{2192} `execution.after` \
             (the one object this action takes it in)."
        )
    );

    // A key inside `execution` the filing does not read is refused, never
    // dropped: dropping this one would start the work ungated.
    let misspelled = filing_refusal(
        &env,
        json!({"title": "t", "execution": {"recipe": RECIPE, "afer": on_tenet(tenet)}}),
    )
    .await;
    assert!(
        misspelled.contains("payload.execution has no key `afer` (did you mean `after`?)"),
        "{misspelled}"
    );
}

/// The blanket rule is gone: a thread files whatever recipe it judges right,
/// with no tenet, through either door, and the work starts.
#[tokio::test]
async fn a_thread_files_any_recipe_without_a_tenet_and_it_starts() {
    let env = env("tenet-gate-none.db").await;
    write(
        &env,
        THREAD_RUN,
        "cairn://p/prj/1/executions",
        json!({"recipe": RECIPE}),
    )
    .await
    .unwrap();
    assert_eq!(execution(&env, 1).await.1, "running");

    write(
        &env,
        THREAD_RUN,
        "cairn://p/prj/issues",
        json!({"title": "A plan", "execution": {"recipe": RECIPE}}),
    )
    .await
    .unwrap();

    assert_eq!(count(&env, "SELECT COUNT(*) FROM execution_gates").await, 0);
    assert_eq!(count(&env, "SELECT COUNT(*) FROM tenets").await, 0);
}

/// `proposal` and `tenet` are no filing's keys. Either, on either door, is
/// refused before anything is written, and the refusal names the two forms
/// that remain: the tenets append, and the `after` clause.
#[tokio::test]
async fn a_filing_carrying_proposal_or_tenet_is_refused_pointing_at_after() {
    let env = env("tenet-gate-keys.db").await;
    let tenet = proposed_tenet(&env, None).await;
    for keys in [
        json!({"proposal": {"statement": "Plan it."}}),
        json!({"tenet": tenet}),
    ] {
        let mut appended = json!({"recipe": RECIPE});
        let mut execution = json!({"recipe": RECIPE});
        for (key, value) in keys.as_object().unwrap() {
            appended[key] = value.clone();
            execution[key] = value.clone();
        }
        for (target, payload) in [
            ("cairn://p/prj/1/executions", appended),
            (
                "cairn://p/prj/issues",
                json!({"title": "Unasked plan", "execution": execution}),
            ),
        ] {
            write(&env, THREAD_RUN, target, payload).await.unwrap_err();
        }
    }
    assert_eq!(
        count(
            &env,
            "SELECT COUNT(*) FROM executions WHERE issue_id != 'ip'"
        )
        .await,
        0
    );
    assert_eq!(
        count(
            &env,
            "SELECT COUNT(*) FROM issues WHERE title = 'Unasked plan'"
        )
        .await,
        0,
        "a refused filing leaves no orphan issue"
    );
    assert_eq!(count(&env, "SELECT COUNT(*) FROM tenets").await, 1);
}

/// Proposing is the tenets append alone, and it still names the tenet it
/// proposed as change data; a filing proposes nothing and names none.
#[tokio::test]
async fn only_the_tenets_append_reports_a_proposed_tenet() {
    let env = env("tenet-gate-data.db").await;
    let (_, direct) = append(
        &env,
        THREAD_RUN,
        "cairn://p/prj/tenets",
        json!({"statement": "Standing."}),
    )
    .await
    .unwrap();
    assert_eq!(direct, Some(json!({"tenet": TENET_1})));

    let (_, filed) = append(
        &env,
        THREAD_RUN,
        "cairn://p/prj/1/executions",
        json!({"recipe": RECIPE, "after": on_tenet(1)}),
    )
    .await
    .unwrap();
    assert_eq!(filed, None);

    let (_, created) = append(
        &env,
        THREAD_RUN,
        "cairn://p/prj/issues",
        json!({"title": "A plan", "execution": {"recipe": RECIPE, "after": on_tenet(1)}}),
    )
    .await
    .unwrap();
    let mut created = created.unwrap();
    // The filing's own record is the execution it started, held on the tenet;
    // nothing in it reports a tenet.
    let execution = created
        .as_object_mut()
        .and_then(|data| data.remove("execution"))
        .expect("the filing records its execution");
    assert_eq!(execution["state"], "held", "{execution}");
    assert_eq!(
        created,
        json!({
            "projectKey": "prj",
            "number": 10,
            "uri": "cairn://p/prj/10",
            "receipt": {"outcome": "empty", "candidates": []},
        })
    );
}

#[tokio::test]
async fn an_after_tenet_clause_holds_the_filing_on_the_verdict() {
    let env = env("tenet-gate-held.db").await;
    let tenet = proposed_tenet(&env, None).await;
    let mut after = on_tenet(tenet);
    after[0].as_object_mut().unwrap().remove("outcome");
    after[0]["resolution"] = json!("answered");
    let summary = write(
        &env,
        THREAD_RUN,
        "cairn://p/prj/1/executions",
        json!({"recipe": RECIPE, "after": after}),
    )
    .await
    .unwrap();
    assert!(
        summary.contains("Adjusted: `payload.after[0].resolution`"),
        "{summary}"
    );

    let (execution_id, status) = execution(&env, 1).await;
    assert_eq!(status, "held");
    let view = cairn_core::tenets::get(&env.db, "p", 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.gates.len(), 1, "the read projection finds the gate");
    assert!(view.gates[0].held);

    let census = env
        .db
        .read(move |conn| {
            let execution_id = execution_id.clone();
            Box::pin(async move {
                cairn_core::internal::execution::gates::census::census_for_executions_conn(
                    conn,
                    &[execution_id],
                )
                .await
            })
        })
        .await
        .unwrap();
    census.values().next().unwrap();

    // The issue-create door holds the same way.
    write(
        &env,
        THREAD_RUN,
        "cairn://p/prj/issues",
        json!({"title": "Second plan", "execution": {"recipe": RECIPE, "after": on_tenet(tenet)}}),
    )
    .await
    .unwrap();
    assert_eq!(
        count(
            &env,
            "SELECT COUNT(*) FROM executions WHERE status = 'held'"
        )
        .await,
        2,
        "one tenet can hold a whole plan's filings"
    );
}

#[tokio::test]
async fn a_yes_releases_and_comments_on_the_held_issue() {
    let env = env("tenet-gate-yes.db").await;
    let tenet = proposed_tenet(
        &env,
        Some("Rejected: waiting, because the backlog doubles by then."),
    )
    .await;
    file_on(&env, THREAD_RUN, 1, tenet).await;
    let answered = answer(&env, tenet, Verdict::Yes, Some("after the release")).await;
    assert_eq!(
        answered.wake.as_deref(),
        Some("j-thread"),
        "an approval wakes the proposer"
    );

    let report = sweep_at(&env.orch, NOW).await.unwrap();
    let (execution_id, status) = execution(&env, 1).await;
    assert_eq!(report.released, vec![execution_id]);
    assert_eq!(status, "running");

    let comments = texts(&env, "SELECT content FROM comments WHERE issue_id = 'i1'").await;
    assert_eq!(
        comments,
        vec![
            "Tenet #1 approved by the operator (signed in as alice): Plan the migration \
             now, not after the release.\nRationale: Rejected: waiting, because the backlog \
             doubles by then.\nComment: after the release."
                .to_string()
        ]
    );

    let messages = thread_messages(&env).await;
    assert_eq!(messages.len(), 1, "{messages:?}");
    assert_eq!(
        texts(
            &env,
            "SELECT wake FROM attention_pushes WHERE key LIKE 'tenet-verdict:%'"
        )
        .await,
        vec!["wake".to_string()]
    );
}

#[tokio::test]
async fn an_already_approved_tenet_releases_at_creation_and_comments_once() {
    let env = env("tenet-gate-approved.db").await;
    let tenet = proposed_tenet(&env, None).await;
    answer(&env, tenet, Verdict::Yes, Some("go")).await;
    file_on(&env, THREAD_RUN, 1, tenet).await;
    assert_eq!(execution(&env, 1).await.1, "running");
    // A second filing gets its own copy, and a re-sweep no other.
    file_on(&env, THREAD_RUN, 2, tenet).await;
    sweep_at(&env.orch, NOW).await.unwrap();
    assert_eq!(
        count(&env, "SELECT COUNT(*) FROM comments WHERE issue_id = 'i1'").await,
        1
    );
    assert_eq!(
        count(&env, "SELECT COUNT(*) FROM comments WHERE issue_id = 'i2'").await,
        1
    );
}

/// A rewording of an approved tenet holds nothing: work already released
/// stays released, a new filing on the tenet starts at once, and the answer
/// tells the proposing thread and no gated issue.
#[tokio::test]
async fn a_rewording_awaiting_the_operator_leaves_the_gate_released() {
    let env = env("tenet-gate-rewording.db").await;
    let tenet = proposed_tenet(&env, None).await;
    answer(&env, tenet, Verdict::Yes, None).await;
    file_on(&env, THREAD_RUN, 1, tenet).await;
    assert_eq!(execution(&env, 1).await.1, "running");

    let amended = cairn_core::tenets::amend(
        &env.db,
        env.orch.services.emitter.as_ref(),
        NOW,
        "p",
        tenet,
        "t-plan",
        &PrincipalRef::Agent {
            node: "cairn://p/prj/plan".into(),
            run_id: Some(THREAD_RUN.into()),
        },
        cairn_core::tenets::Amendment {
            statement: Some("Plan the migration this week.".into()),
            reason: "a date, not an ordering".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(amended.awaiting, Some(2));

    file_on(&env, THREAD_RUN, 2, tenet).await;
    sweep_at(&env.orch, NOW).await.unwrap();
    assert_eq!(execution(&env, 1).await.1, "running");
    assert_eq!(execution(&env, 2).await.1, "running");

    let comments = || {
        count(
            &env,
            "SELECT COUNT(*) FROM comments WHERE issue_id IN ('i1', 'i2')",
        )
    };
    let before = comments().await;
    answer_at(&env, tenet, 2, Verdict::Yes, None).await;
    assert_eq!(comments().await, before, "a rewording releases nothing");
    // Both verdicts can share a `created_at` tick, so their order is not the
    // answers' order: the rewording's verdict is asserted by content.
    let messages = thread_messages(&env).await;
    assert_eq!(
        messages
            .iter()
            .filter(|message| message.contains("approved your rewording of tenet #1"))
            .count(),
        1,
        "{messages:?}"
    );
}

/// A decline forecloses the filing and wakes the thread that PROPOSED the
/// tenet, whoever filed the work held on it: here a coordinator filed it, and
/// the coordinator hears nothing.
#[tokio::test]
async fn no_forecloses_and_wakes_the_proposer_not_the_filer() {
    let env = env("tenet-gate-no.db").await;
    let tenet = proposed_tenet(&env, None).await;
    file_on(&env, COORD_RUN, 1, tenet).await;
    let answered = answer(&env, tenet, Verdict::No, Some("not this quarter")).await;
    assert_eq!(
        answered.wake.as_deref(),
        Some("j-thread"),
        "a decline steers"
    );

    let first = sweep_at(&env.orch, NOW).await.unwrap();
    let second = sweep_at(&env.orch, NOW).await.unwrap();
    assert_eq!(first.foreclosed.len(), 1);
    assert!(second.foreclosed.is_empty());
    assert_eq!(execution(&env, 1).await.1, "held", "held, not cancelled");
    assert_eq!(
        texts(&env, "SELECT foreclosed_reason FROM execution_gates").await,
        vec!["tenet #1 declined: not this quarter".to_string()]
    );
    assert_eq!(
        count(&env, "SELECT COUNT(*) FROM comments").await,
        0,
        "a decline comments on nothing"
    );

    let messages = thread_messages(&env).await;
    assert_eq!(
        messages.len(),
        2,
        "the verdict, then the foreclosure: {messages:?}"
    );
    assert_eq!(
        count(
            &env,
            "SELECT COUNT(*) FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord')"
        )
        .await,
        0,
        "the tenet's judgment is the proposing thread's, not the filer's"
    );
}

#[tokio::test]
async fn withdrawing_the_tenet_forecloses_its_filing() {
    let env = env("tenet-gate-withdraw.db").await;
    let tenet = proposed_tenet(&env, None).await;
    file_on(&env, THREAD_RUN, 1, tenet).await;
    cairn_core::tenets::withdraw(
        &env.db,
        env.orch.services.emitter.as_ref(),
        NOW,
        "p",
        tenet,
        "t-plan",
    )
    .await
    .unwrap();
    let report = sweep_at(&env.orch, NOW).await.unwrap();
    assert_eq!(report.foreclosed.len(), 1);
    assert_eq!(thread_messages(&env).await.len(), 1);
}

/// A filing launches the recipe id its file declares: a path or file-name
/// spelling is refused at both doors, naming the id, before anything is
/// written; a case variant launches the canonical id.
#[tokio::test]
async fn a_filing_names_its_recipe_by_id() {
    let env = env("tenet-gate-spellings.db").await;
    let spellings = [format!("{RECIPE}.yaml"), format!("../recipes/{RECIPE}")];
    for spelling in &spellings {
        write(
            &env,
            THREAD_RUN,
            "cairn://p/prj/1/executions",
            json!({"recipe": spelling}),
        )
        .await
        .unwrap_err();
        write(
            &env,
            THREAD_RUN,
            "cairn://p/prj/issues",
            json!({"title": "Spelled plan", "execution": {"recipe": spelling}}),
        )
        .await
        .unwrap_err();
    }
    assert_eq!(
        count(
            &env,
            "SELECT COUNT(*) FROM issues WHERE title = 'Spelled plan'"
        )
        .await,
        0,
        "a refused spelling leaves no orphan issue"
    );

    write(
        &env,
        THREAD_RUN,
        "cairn://p/prj/1/executions",
        json!({"recipe": "CHORE"}),
    )
    .await
    .unwrap();
    assert_eq!(
        texts(
            &env,
            "SELECT recipe_id FROM executions WHERE issue_id != 'ip'"
        )
        .await,
        vec!["chore".to_string()]
    );
}
