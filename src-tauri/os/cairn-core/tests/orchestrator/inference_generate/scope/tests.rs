use cairn_core::internal::callback::types::{ChangeItem, ChangeMode};
use cairn_core::internal::orchestrator::inference_generate::scope::testing::*;
use cairn_core::internal::orchestrator::inference_generate::scope::*;
use cairn_core::internal::orchestrator::inference_generate::{GenerationRow, RUNNING};
use cairn_core_base::db::DbState;
use serde_json::json;
use serde_json::Value;

fn scope(bound: bool) -> Scope {
    scope_of(generation(RUNNING), bound)
}

fn write(changes: Value) -> Value {
    json!({ "changes": changes })
}

fn one(target: &str, mode: &str, payload: Value) -> Value {
    write(json!([{ "target": target, "mode": mode, "payload": payload }]))
}

fn admits(scope: &Scope, tool: &str, payload: Value) -> bool {
    classify(scope, tool, &payload).is_ok()
}

#[test]
fn a_scoped_session_reads_and_waits_but_runs_nothing() {
    let scope = scope(false);
    for tool in READ_TOOLS {
        assert!(
            admits(&scope, tool, json!({"paths": ["file:src/lib.rs"]})),
            "{tool}"
        );
    }
    for tool in ["process_info", "check_run", "change", "unknown"] {
        assert!(!admits(&scope, tool, json!({})), "{tool}");
    }
    assert!(admits(
        &scope,
        "run",
        json!({"commands": [{"waitFor": {"duration": "3m"}}]})
    ));
    assert!(admits(
        &scope,
        "run",
        json!({"commands": [{"waitFor": {"duration": 1000}, "description": "wait"}]})
    ));
    for refused in [
        json!({"commands": [{"command": "ls"}]}),
        json!({"commands": [{"code": "1", "interpreter": "python"}]}),
        json!({"commands": [{"target": "cairn://mcp/turso/query"}]}),
        json!({"commands": [{"target": "cairn://skills/testing/scripts/run"}]}),
        json!({"commands": [{"code": "1", "interpreter": "python", "repl": "x"}]}),
        json!({"commands": [{"waitFor": {"kind": "terminal", "ref": "cairn:~/terminal/x", "on": "exit"}}]}),
        json!({"commands": [{"waitFor": {"duration": "3m"}, "command": "ls"}]}),
        json!({"commands": [{"waitFor": {"duration": "3m"}}, {"waitFor": {"duration": "3m"}}]}),
        json!({"commands": [{"waitFor": {"duration": "3m"}}], "commit_msg": "x"}),
        json!({"commands": [{"waitFor": {"duration": "3m"}}], "executor": {"os": "linux"}}),
        json!({"commands": []}),
    ] {
        assert!(!admits(&scope, "run", refused.clone()), "{refused}");
    }
}

#[test]
fn a_scoped_session_keeps_only_its_own_bookkeeping_under_every_alias() {
    let scope = scope(false);
    for target in [
        "cairn:~/questions",
        "cairn://p/prj/9/1/agent/questions",
        "cairn://p/PRJ/9/1/agent/questions",
        "cairn:@/9/1/agent/questions",
    ] {
        assert!(
            admits(
                &scope,
                "write",
                one(target, "append", json!({"questions": []}))
            ),
            "{target}"
        );
    }
    assert!(!admits(
        &scope,
        "write",
        one("cairn:~/questions", "patch", json!({}))
    ));
    for mode in ["create", "append", "patch", "replace", "delete"] {
        assert!(
            admits(&scope, "write", one("cairn:~/todos", mode, json!({}))),
            "{mode}"
        );
    }
    assert!(admits(
        &scope,
        "write",
        one("cairn:~/return", "create", json!({"content": "done"}))
    ));
    assert!(admits(
        &scope,
        "write",
        one("cairn:~/return", "patch", json!({"content": "done"}))
    ));
    for refused in [
        one("cairn:~/return", "patch", json!({"confirmed": true})),
        one("cairn:~/return", "patch", json!({"action": "merge"})),
        one(
            "cairn:~/plan",
            "create",
            json!({"title": "t", "content": "c"}),
        ),
        one(
            "cairn:~/create-pr",
            "create",
            json!({"title": "t", "body": "b"}),
        ),
        one(
            "cairn://p/prj/9/1/other/questions",
            "append",
            json!({"questions": []}),
        ),
        one("cairn://p/prj/8/1/agent/todos", "patch", json!({})),
        one("cairn:~/tasks", "append", json!({"prompt": "x"})),
        one("cairn:~/permissions", "append", json!({})),
        one("cairn:~/terminal/dev", "create", json!({"command": "bash"})),
        one("cairn:~/browser", "create", json!({"url": "https://x"})),
        one(
            "cairn:~/repl/py",
            "create",
            json!({"interpreter": "python"}),
        ),
        one("cairn:~/wakes", "append", json!({})),
        one("cairn:~/questions?x=1", "append", json!({"questions": []})),
        one(
            "cairn://p/prj/9/messages",
            "append",
            json!({"content": "x"}),
        ),
        one("cairn://p/prj/12", "patch", json!({"status": "closed"})),
        one("cairn://p/prj/issues", "append", json!({"title": "x"})),
        one("cairn://posts", "append", json!({"content": "x"})),
    ] {
        assert!(!admits(&scope, "write", refused.clone()), "{refused}");
    }
}

#[test]
fn a_scoped_session_edits_no_file_commits_nothing_and_applies_no_preview() {
    let scope = scope(true);
    for mode in [
        "create",
        "append",
        "patch",
        "replace",
        "delete",
        "unified_patch",
        "rename",
    ] {
        for target in ["file:src/lib.rs", "src/lib.rs", "file:", "file:/etc/hosts"] {
            assert!(
                !admits(&scope, "write", one(target, mode, json!({"content": "x"}))),
                "{mode} {target}"
            );
        }
    }
    assert!(!admits(
        &scope,
        "write",
        one("file:", "revert", json!({"commit": "abc"}))
    ));
    assert!(!admits(
        &scope,
        "write",
        json!({"changes": [{"target": "cairn://p/prj/9/1/agent/chat/1/7", "mode": "apply"}], "commit_msg": "^"})
    ));
    assert!(!admits(
        &scope,
        "write",
        json!({"changes": [{"target": "cairn://p/prj/9/1/agent/chat/1/7", "mode": "apply"}]})
    ));
    assert!(!admits(
        &scope,
        "write",
        json!({"changes": [{"target": "cairn:~/todos", "mode": "patch", "payload": {}}], "commit_msg": "x"})
    ));
    assert!(!admits(&scope, "write", write(json!([]))));
    assert!(admits(
        &scope,
        "write",
        json!({"preview": true, "changes": [{"target": "cairn://inference/profiles", "mode": "append", "payload": {"generated": {}}}]})
    ));
    assert!(!admits(
        &scope,
        "write",
        json!({"preview": true, "changes": [{"target": "file:a", "mode": "create", "payload": {"content": "x"}}]})
    ));
}

#[test]
fn a_mixed_batch_is_refused_whole() {
    let scope = scope(true);
    let questions =
        json!({"target": "cairn:~/questions", "mode": "append", "payload": {"questions": []}});
    let draft = json!({"target": "cairn://inference/profiles", "mode": "append", "payload": {"generated": {}}});
    assert!(admits(
        &scope,
        "write",
        write(json!([questions.clone(), draft.clone()]))
    ));
    for intruder in [
        json!({"target": "file:src/lib.rs", "mode": "create", "payload": {"content": "x"}}),
        json!({"target": "cairn:~/tasks", "mode": "append", "payload": {"prompt": "x"}}),
        json!({"target": "cairn://inference/pools", "mode": "patch", "payload": {"pool": "bbs"}}),
    ] {
        for order in [
            json!([questions.clone(), draft.clone(), intruder.clone()]),
            json!([intruder.clone(), questions.clone()]),
        ] {
            assert!(!admits(&scope, "write", write(order.clone())), "{order}");
        }
    }
    assert!(!admits(
        &scope,
        "write",
        one(
            "cairn://inference/profiles",
            "append",
            json!({"generated": {}, "import": {"preview": true}})
        )
    ));
    assert!(!admits(
        &scope,
        "write",
        one(
            "cairn://inference/profiles",
            "append",
            json!({"generated": {}, "generate": null})
        )
    ));
    assert!(!admits(
        &scope,
        "write",
        one(
            "cairn://inference/generations/g-1",
            "patch",
            json!({"approve": {}, "outcome": {}})
        )
    ));
}

#[test]
fn the_generations_own_doors_open_only_to_its_bound_session() {
    let bound = scope(true);
    let other = scope(false);
    let draft = one(
        "cairn://inference/profiles",
        "append",
        json!({"generated": {"profile": "x"}}),
    );
    let profile = one(&format!("{HOME}/profile"), "create", json!({}));
    let approve = one(
        "cairn://inference/generations/g-1",
        "patch",
        json!({"approve": {}}),
    );
    let outcome = one(
        "cairn://inference/generations/g-1",
        "patch",
        json!({"outcome": {"outcome": "gaveUp"}}),
    );
    let verify = one(
        "cairn://inference/profiles/qwen-draft",
        "patch",
        json!({"verify": {"pool": "bbs-1+bbs-2"}}),
    );
    let verify_alias = one(
        "cairn://inference/profiles/qwen-draft",
        "patch",
        json!({"verify": {"pool": "bbs-2+bbs-1"}}),
    );
    for door in [&draft, &profile, &outcome, &verify, &verify_alias] {
        assert!(admits(&bound, "write", door.clone()), "{door}");
        let refusal = classify(&other, "write", door).unwrap_err();
        assert!(refusal.contains("exact job, node"), "{refusal}");
    }
    assert!(classify(&bound, "write", &approve).is_err());
    assert!(classify(&other, "write", &approve).is_err());
    for written in [
        one(
            &format!("{HOME}/profile"),
            "create",
            json!({"title": "t", "content": "mine"}),
        ),
        one(
            &format!("{HOME}/profile"),
            "patch",
            json!({"confirmed": true}),
        ),
        one(&format!("{HOME}/profile"), "replace", json!({})),
    ] {
        let refusal = classify(&bound, "write", &written).unwrap_err();
        assert!(
            refusal.contains("Cairn writes the profile from your verified draft; send {}"),
            "{refusal}"
        );
    }
    assert!(admits(
        &bound,
        "write",
        one(&format!("{HOME}/profile"), "patch", json!({}))
    ));
    let preview = one(
        "cairn://inference/profiles",
        "append",
        json!({"import": {"url": "u", "service": "s", "preview": true}}),
    );
    assert!(admits(&other, "write", preview.clone()));
    assert!(admits(&bound, "write", preview));
    for refused in [
        one(
            "cairn://inference/profiles",
            "append",
            json!({"import": {"url": "u", "service": "s"}}),
        ),
        one(
            "cairn://inference/profiles",
            "append",
            json!({"import": {"url": "u", "preview": "true"}}),
        ),
        one(
            "cairn://inference/profiles",
            "append",
            json!({"import": {"url": "u", "preview": false}}),
        ),
        one(
            "cairn://inference/profiles",
            "append",
            json!({"generate": {}}),
        ),
        one(
            "cairn://inference/generations/g-2",
            "patch",
            json!({"outcome": {"outcome": "gaveUp"}}),
        ),
        one(
            "cairn://inference/generations/g-1",
            "patch",
            json!({"cancel": true}),
        ),
        one(
            "cairn://inference/profiles/other",
            "patch",
            json!({"verify": {"pool": "bbs-1+bbs-2"}}),
        ),
        one(
            "cairn://inference/profiles/qwen-draft",
            "patch",
            json!({"verify": {"pool": "halo"}}),
        ),
        one(
            "cairn://inference/profiles/qwen-draft",
            "patch",
            json!({"verify": {"pool": "bbs-1+bbs-2", "all": true}}),
        ),
        one(
            "cairn://inference/models/Qwen%2FQwen3-Embedding-4B",
            "patch",
            json!({"verify": {"pool": "bbs-1+bbs-2"}}),
        ),
        one("cairn://inference/models", "append", json!({"repo": "x/y"})),
        one("cairn://inference", "patch", json!({"upsert": {}})),
        one("cairn://inference", "replace", json!({"yaml": ""})),
        one(
            "cairn://inference/pools",
            "patch",
            json!({"pool": "bbs", "pin": "x"}),
        ),
        one(
            "cairn://inference/requests",
            "append",
            json!({"model": "x"}),
        ),
        one(
            "cairn://inference/deployments/d",
            "patch",
            json!({"action": "start"}),
        ),
        one("cairn://settings", "patch", json!({})),
    ] {
        assert!(!admits(&bound, "write", refused.clone()), "{refused}");
    }
    let mut undrafted = generation(RUNNING);
    undrafted.draft_profile = None;
    let drafted = scope_of(undrafted, true);
    assert!(!admits(&drafted, "write", verify));
}

fn caller() -> Caller {
    Caller {
        job_id: Some("j-agent".into()),
        execution_id: Some("e1".into()),
        issue_ids: vec!["i9".into()],
        home: Some(HOME.into()),
        local: true,
    }
}

#[test]
fn only_the_exact_local_job_node_and_execution_bind() {
    assert!(binds(&generation(RUNNING), &caller()));
    let mut uppercase = generation(RUNNING);
    uppercase.node_uri = "cairn://p/PRJ/9/1/agent".into();
    assert!(
        binds(&uppercase, &caller()),
        "a node is matched canonically"
    );
    type Unbind = Box<dyn Fn(&mut GenerationRow, &mut Caller)>;
    let unbinding: Vec<(&str, Unbind)> = vec![
        (
            "another job",
            Box::new(|_, c| c.job_id = Some("j-other".into())),
        ),
        (
            "another node",
            Box::new(|_, c| c.home = Some("cairn://p/prj/9/1/other".into())),
        ),
        (
            "a sub-agent",
            Box::new(|_, c| c.home = Some(format!("{HOME}/task/probe"))),
        ),
        (
            "another execution",
            Box::new(|_, c| c.execution_id = Some("e2".into())),
        ),
        (
            "no execution",
            Box::new(|g, c| {
                g.execution_id = None;
                c.execution_id = None;
            }),
        ),
        (
            "another issue",
            Box::new(|_, c| c.issue_ids = vec!["i8".into()]),
        ),
        ("a team replica's run", Box::new(|_, c| c.local = false)),
        (
            "a starting generation",
            Box::new(|g, _| g.state = "starting".into()),
        ),
        (
            "an ended generation",
            Box::new(|g, _| g.state = "gaveUp".into()),
        ),
        (
            "a legacy workflow",
            Box::new(|g, _| g.mode = "workflow".into()),
        ),
        (
            "an unbound job",
            Box::new(|g, c| {
                g.job_id = String::new();
                c.job_id = None;
            }),
        ),
        (
            "an unbound node",
            Box::new(|g, _| g.node_uri = String::new()),
        ),
    ];
    for (case, change) in unbinding {
        let (mut generation, mut caller) = (generation(RUNNING), caller());
        change(&mut generation, &mut caller);
        assert!(!binds(&generation, &caller), "{case}");
    }
}

#[test]
fn a_generated_draft_is_recognised_wherever_the_replay_guard_must_hold() {
    let item = |target: &str, mode: ChangeMode, payload: Value| ChangeItem {
        target: target.into(),
        mode,
        payload: Some(payload),
    };
    assert!(submits_draft(&item(
        "cairn://inference/profiles",
        ChangeMode::Append,
        json!({"generated": {}})
    )));
    assert!(!submits_draft(&item(
        "cairn://inference/profiles",
        ChangeMode::Append,
        json!({"import": {"preview": true}})
    )));
    assert!(!submits_draft(&item(
        "cairn:~/questions",
        ChangeMode::Append,
        json!({"generated": {}})
    )));
    assert!(!submits_draft(&item(
        "cairn://inference/profiles",
        ChangeMode::Patch,
        json!({"generated": {}})
    )));
}

async fn marker(dbs: &DbState, run_id: &str) -> Option<Marker> {
    marker_for_run(&dbs.local, run_id).await.unwrap()
}

#[tokio::test]
async fn the_bound_run_reaches_its_doors_and_every_other_issue_job_is_held_to_reads() {
    let dbs = dbs().await;
    assert_eq!(
        cairn_core_base::jobs::queries::home_uri_for_job(&dbs.local, "j-agent")
            .await
            .unwrap()
            .as_deref(),
        Some(HOME)
    );
    assert!(refuse_in(&dbs, &request("r-agent", "write", file_edit()))
        .await
        .is_none());
    with_generation(&dbs, generation(RUNNING)).await;

    assert!(refuse_in(&dbs, &request("r-agent", "write", draft()))
        .await
        .is_none());
    assert!(refuse_in(&dbs, &request("r-resumed", "write", draft()))
        .await
        .is_none());
    assert!(refuse_in(&dbs, &request("r-agent", "write", file_edit()))
        .await
        .is_some());
    assert!(refuse_in(
        &dbs,
        &request(
            "r-agent",
            "run",
            json!({"commands": [{"command": "rm -rf /"}]})
        )
    )
    .await
    .is_some());

    let second = refuse_in(&dbs, &request("r-second", "write", draft()))
        .await
        .unwrap();
    assert!(second.contains("exact job, node"), "{second}");
    assert!(refuse_in(
        &dbs,
        &request("r-second", "read_batch", json!({"paths": ["cairn:~"]}))
    )
    .await
    .is_none());

    assert!(refuse_in(&dbs, &request("r-builder", "write", file_edit()))
        .await
        .is_none());
    assert!(refuse_in(&dbs, &request("r-missing", "write", file_edit()))
        .await
        .is_none());
    assert!(refuse_in(&dbs, &request("", "write", file_edit()))
        .await
        .is_none());
}

#[tokio::test]
async fn a_starting_generation_scopes_every_job_on_its_issue_and_opens_no_door() {
    let dbs = dbs().await;
    let mut starting = generation("starting");
    starting.job_id = String::new();
    starting.node_uri = String::new();
    starting.execution_id = None;
    with_generation(&dbs, starting).await;
    for run in ["r-agent", "r-second"] {
        assert!(
            refuse_in(&dbs, &request(run, "write", draft()))
                .await
                .is_some(),
            "{run}"
        );
        assert!(
            refuse_in(&dbs, &request(run, "write", file_edit()))
                .await
                .is_some(),
            "{run}"
        );
        assert!(
            refuse_in(&dbs, &request(run, "read", json!({"path": "x"})))
                .await
                .is_none(),
            "{run}"
        );
    }
    assert!(refuse_in(&dbs, &request("r-builder", "write", file_edit()))
        .await
        .is_none());
}

#[tokio::test]
async fn an_ended_generation_keeps_its_session_scoped_with_its_doors_closed() {
    let dbs = dbs().await;
    let mut ended = generation("gaveUp");
    ended.finished_at = Some(2);
    with_generation(&dbs, ended).await;
    for run in ["r-agent", "r-resumed"] {
        let refusal = refuse_in(&dbs, &request(run, "write", draft()))
            .await
            .unwrap();
        assert!(refusal.contains("is gaveUp"), "{refusal}");
        for door in [
            one(
                "cairn://inference/generations/g-1",
                "patch",
                json!({"outcome": {"outcome": "gaveUp"}}),
            ),
            one(&format!("{HOME}/profile"), "create", json!({})),
            one(
                "cairn://inference/profiles/qwen-draft",
                "patch",
                json!({"verify": {"pool": "bbs-1+bbs-2"}}),
            ),
        ] {
            assert!(
                refuse_in(&dbs, &request(run, "write", door))
                    .await
                    .is_some(),
                "{run}"
            );
        }
        assert!(
            refuse_in(&dbs, &request(run, "write", file_edit()))
                .await
                .is_some(),
            "{run}"
        );
        assert!(refuse_in(
            &dbs,
            &request(
                run,
                "write",
                one("cairn:~/questions", "append", json!({"questions": []}))
            )
        )
        .await
        .is_none());
    }
}

#[tokio::test]
async fn a_generation_bound_to_another_execution_or_node_opens_no_door() {
    for change in [
        (|g: &mut GenerationRow| g.execution_id = Some("e-other".into())) as fn(&mut GenerationRow),
        |g: &mut GenerationRow| g.node_uri = "cairn://p/prj/9/1/second".into(),
        |g: &mut GenerationRow| g.job_id = "j-second".into(),
    ] {
        let dbs = dbs().await;
        let mut row = generation(RUNNING);
        change(&mut row);
        with_generation(&dbs, row).await;
        assert!(refuse_in(&dbs, &request("r-agent", "write", draft()))
            .await
            .is_some());
    }
}

#[tokio::test]
async fn an_unmarked_run_is_ordinary_without_reading_its_run_or_route() {
    let dbs = dbs().await;
    with_generation(&dbs, generation(RUNNING)).await;
    for run in ["r-missing", "r-builder"] {
        assert_eq!(marker(&dbs, run).await, None, "{run}");
        assert!(
            refuse_in(&dbs, &request(run, "write", file_edit()))
                .await
                .is_none(),
            "{run}"
        );
    }
}

#[tokio::test]
async fn an_erased_bound_job_leaves_its_runs_scoped_by_their_markers() {
    let dbs = dbs().await;
    with_generation(&dbs, generation(RUNNING)).await;
    dbs.local
        .execute("DELETE FROM jobs WHERE id = 'j-agent'", ())
        .await
        .unwrap();
    dbs.local
        .execute("DELETE FROM issues WHERE id = 'i9'", ())
        .await
        .unwrap();
    for run in ["r-agent", "r-resumed"] {
        assert!(marker(&dbs, run).await.is_some(), "{run}");
        let door = refuse_in(&dbs, &request(run, "write", draft()))
            .await
            .unwrap();
        assert!(door.contains("exact job, node"), "{run}: {door}");
        for (tool, payload) in [
            ("write", file_edit()),
            ("run", json!({"commands": [{"command": "true"}]})),
            (
                "write",
                one("cairn:~/todos", "replace", json!({"todos": []})),
            ),
        ] {
            assert!(
                refuse_in(&dbs, &request(run, tool, payload))
                    .await
                    .is_some(),
                "{run} {tool}"
            );
        }
        assert!(
            refuse_in(&dbs, &request(run, "read", json!({"path": "x"})))
                .await
                .is_none(),
            "{run}"
        );
    }
}

#[tokio::test]
async fn a_marker_naming_a_missing_generation_refuses() {
    let dbs = dbs().await;
    dbs.local
            .execute(
                "INSERT INTO inference_generation_runs (run_id, generation_id, job_id, issue_id, marked_at)
                 VALUES ('r-agent', 'g-gone', 'j-agent', 'i9', 1)",
                (),
            )
            .await
            .unwrap();
    let refusal = refuse_in(&dbs, &request("r-agent", "read", json!({"path": "x"})))
        .await
        .unwrap();
    assert!(refusal.contains("generation g-gone"), "{refusal}");
    assert!(refusal.contains("failed lookup"), "{refusal}");
}

#[tokio::test]
async fn an_unreadable_marker_refuses_only_the_calls_it_hit() {
    let dbs = dbs().await;
    with_generation(&dbs, generation(RUNNING)).await;
    dbs.local
        .execute(
            "ALTER TABLE inference_generation_runs RENAME TO held_generation_runs",
            (),
        )
        .await
        .unwrap();
    for run in ["r-builder", "r-agent"] {
        let refusal = refuse_in(&dbs, &request(run, "read", json!({"path": "x"})))
            .await
            .unwrap();
        assert!(
            refusal.contains("could not read whether run"),
            "{run}: {refusal}"
        );
        assert!(refusal.contains("not a scope violation"), "{refusal}");
    }
    dbs.local
        .execute(
            "ALTER TABLE held_generation_runs RENAME TO inference_generation_runs",
            (),
        )
        .await
        .unwrap();
    assert!(refuse_in(&dbs, &request("r-builder", "write", file_edit()))
        .await
        .is_none());
    assert!(refuse_in(&dbs, &request("r-agent", "write", draft()))
        .await
        .is_none());
    let scoped = refuse_in(&dbs, &request("r-agent", "write", file_edit()))
        .await
        .unwrap();
    assert!(scoped.contains("This session generates"), "{scoped}");
}

#[tokio::test]
async fn a_relaunched_run_is_scoped_from_its_marker() {
    let dbs = dbs().await;
    with_generation(&dbs, generation(RUNNING)).await;
    let later = chrono::Utc::now().timestamp();
    for (run, job) in [("r-relaunch", "j-agent"), ("r-task", "j-second")] {
        dbs.local
                .execute(
                    "INSERT INTO runs (id, project_id, job_id, issue_id, status, created_at, updated_at)
                     VALUES (?1, 'p', ?2, 'i9', 'live', ?3, ?3)",
                    (run, job, later),
                )
                .await
                .unwrap();
        assert_eq!(
            mark_run(&dbs.local, run, Some(job), &["i9"])
                .await
                .unwrap()
                .as_deref(),
            Some("g-1"),
            "{run}"
        );
        assert!(
            refuse_in(&dbs, &request(run, "write", file_edit()))
                .await
                .is_some(),
            "{run}"
        );
    }
    assert!(refuse_in(&dbs, &request("r-relaunch", "write", draft()))
        .await
        .is_none());
    assert!(refuse_in(&dbs, &request("r-task", "write", draft()))
        .await
        .is_some());
    assert_eq!(
        mark_run(&dbs.local, "r-builder", Some("j-builder"), &["i8"])
            .await
            .unwrap(),
        None
    );
    assert_eq!(marker(&dbs, "r-builder").await, None);
}

#[tokio::test]
async fn a_run_is_marked_for_its_own_jobs_generation_once() {
    let dbs = dbs().await;
    let mut older = generation("gaveUp");
    older.started_at = 1;
    cairn_core::internal::orchestrator::inference_generate::insert_generation(&dbs.local, &older)
        .await
        .unwrap();
    let mut newer = generation(RUNNING);
    newer.id = "g-2".into();
    newer.job_id = "j-second".into();
    newer.execution_id = Some("e2".into());
    newer.started_at = 5;
    cairn_core::internal::orchestrator::inference_generate::insert_generation(&dbs.local, &newer)
        .await
        .unwrap();
    let marked = |run: &'static str, job: &'static str| {
        let dbs = &dbs;
        async move { mark_run(&dbs.local, run, Some(job), &["i9"]).await.unwrap() }
    };
    assert_eq!(marked("r-agent", "j-agent").await.as_deref(), Some("g-1"));
    assert_eq!(marked("r-second", "j-second").await.as_deref(), Some("g-2"));
    assert_eq!(marked("r-resumed", "j-other").await.as_deref(), Some("g-2"));
    assert_eq!(marked("r-agent", "j-second").await.as_deref(), Some("g-1"));
    assert_eq!(mark_issue_runs(&dbs.local, "g-2", "i9").await.unwrap(), 0);
    assert_eq!(
        marker(&dbs, "r-agent")
            .await
            .map(|m| m.generation_id)
            .as_deref(),
        Some("g-1")
    );
}
