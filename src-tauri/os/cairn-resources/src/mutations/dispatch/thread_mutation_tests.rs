//! The THREAD resource's own write path, which the crud-level tests do not
//! reach: they exercise `threads::crud::update` directly, while an agent's
//! `write` arrives here as a `ChangeItem` and takes a different arm.

use super::*;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core::models::CreateThread;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use cairn_models::types::catalog::{claude_models, ProviderModelCatalog};
use std::sync::Arc;

async fn seeded_orch() -> Orchestrator {
    seeded_orch_with_emitter().await.0
}

async fn apply_dry_run(orch: &Orchestrator, item: &ChangeItem) -> ResourceMutationResult<String> {
    dispatch_resource_change(orch, &request(), 0, item, true)
        .await
        .map(|change| change.summary)
}

#[tokio::test]
async fn agent_thread_mutations_emit_scoped_db_changes_and_dry_runs_stay_silent() {
    let (orch, emitter) = seeded_orch_with_emitter().await;
    let thread_id = seed_thread(&orch).await;

    apply_dry_run(&orch, &patch(serde_json::json!({ "name": "preview" })))
        .await
        .unwrap();
    assert!(
        emitter.events_named("db-change").is_empty(),
        "{:?}",
        emitter.events_named("db-change")
    );

    apply(&orch, &patch(serde_json::json!({ "name": "north-star" })))
        .await
        .unwrap();
    let events = emitter.events_named("db-change");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["table"], "threads");
    assert_eq!(events[0]["action"], "update");
    assert_eq!(events[0]["threadId"], thread_id);
    assert_eq!(events[0]["projectId"], "p");
    assert_eq!(events[0]["name"], "north-star");
    assert_eq!(
        events[0]["previousHome"],
        serde_json::json!({"name": "roadmap", "child": null})
    );

    let second = ChangeItem {
        target: "cairn://p/prj/north-star".into(),
        mode: ChangeMode::Patch,
        payload: Some(serde_json::json!({ "name": "planning-board" })),
    };
    apply(&orch, &second).await.unwrap();
    let transitions = emitter.events_named("db-change");
    assert_eq!(transitions[1]["previousHome"]["name"], "north-star");
    assert_eq!(transitions[1]["name"], "planning-board");

    // The operator's own creation; an agent's append files a request.
    cairn_core::threads::crud::create(
        &orch.db.local,
        CreateThread {
            parent_thread_id: None,
            project_id: "p".into(),
            name: Some("planning".into()),
            jurisdiction: None,
            definition: None,
            model: None,
        },
    )
    .await
    .unwrap();

    let delete = ChangeItem {
        target: "cairn://p/prj/planning".into(),
        mode: ChangeMode::Delete,
        payload: None,
    };
    apply(&orch, &delete).await.unwrap();
    let deleted = emitter.events_named("db-change");
    assert_eq!(deleted.len(), 3);
    assert_eq!(deleted[2]["action"], "delete");
    assert_eq!(deleted[2]["name"], "planning");
}

/// A parent rename moves each child's derived address, closed children
/// included, so each gets the pane-repair event with its old and new typed
/// home. A same-leaf child of another parent is not announced.
#[tokio::test]
async fn a_parent_rename_announces_each_childs_moved_address() {
    let (orch, emitter) = seeded_orch_with_emitter().await;
    let parent_id = seed_thread(&orch).await;
    let child = |parent: &str, name: &str| CreateThread {
        parent_thread_id: Some(parent.to_string()),
        project_id: "p".into(),
        name: Some(name.into()),
        jurisdiction: Some("a child".into()),
        definition: None,
        model: None,
    };
    let db = &orch.db.local;
    let latency = cairn_core::threads::crud::create(db, child(&parent_id, "latency"))
        .await
        .unwrap();
    let archive = cairn_core::threads::crud::create(db, child(&parent_id, "archive"))
        .await
        .unwrap();
    cairn_core::threads::crud::update(
        db,
        cairn_core::models::UpdateThread {
            id: archive.id.clone(),
            name: None,
            jurisdiction: None,
            definition: None,
            status: Some(cairn_core::models::ThreadStatus::Closed),
            model: None,
        },
    )
    .await
    .unwrap();
    let other = cairn_core::threads::crud::create(
        db,
        CreateThread {
            parent_thread_id: None,
            name: Some("harness".into()),
            ..child("", "")
        },
    )
    .await
    .unwrap();
    let other_latency = cairn_core::threads::crud::create(db, child(&other.id, "latency"))
        .await
        .unwrap();

    let before = emitter.events_named("db-change").len();
    apply(&orch, &patch(serde_json::json!({ "name": "north-star" })))
        .await
        .unwrap();
    let events = emitter.events_named("db-change")[before..].to_vec();
    let home = |name: &str, child: Option<&str>| serde_json::json!({"name": name, "child": child});
    let by_id = |id: &str| {
        events
            .iter()
            .find(|event| event["threadId"] == id)
            .unwrap_or_else(|| panic!("no event for {id}: {events:?}"))
            .clone()
    };

    assert_eq!(events.len(), 3, "{events:?}");
    let parent = by_id(&parent_id);
    assert_eq!(parent["home"], home("north-star", None));
    assert_eq!(parent["previousHome"], home("roadmap", None));
    for (id, leaf) in [(&latency.id, "latency"), (&archive.id, "archive")] {
        let event = by_id(id);
        assert_eq!(event["action"], "update");
        assert_eq!(event["projectId"], "p");
        assert_eq!(event["name"], leaf);
        assert_eq!(event["home"], home("north-star", Some(leaf)));
        assert_eq!(event["previousHome"], home("roadmap", Some(leaf)));
    }
    assert!(events
        .iter()
        .all(|event| event["threadId"] != other_latency.id.as_str()));

    // Only derived addresses moved: the children keep their ids, leaves and
    // statuses, and the closed one stays closed.
    let archived = cairn_core_base::threads::queries::get(db, &archive.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(archived.parent_name.as_deref(), Some("north-star"));
    assert_eq!(archived.status, cairn_core::models::ThreadStatus::Closed);

    // A patch that renames nothing announces only the thread itself.
    let before = emitter.events_named("db-change").len();
    let jurisdiction = ChangeItem {
        target: "cairn://p/prj/north-star".into(),
        mode: ChangeMode::Patch,
        payload: Some(serde_json::json!({ "jurisdiction": "the plan" })),
    };
    apply(&orch, &jurisdiction).await.unwrap();
    let quiet = emitter.events_named("db-change")[before..].to_vec();
    assert_eq!(quiet.len(), 1, "{quiet:?}");
    assert!(quiet[0]["previousHome"].is_null());
}

#[tokio::test]
async fn thread_creation_resource_refuses_a_bad_model_without_persisting() {
    let (orch, emitter) = seeded_orch_with_emitter().await;
    for (selection, expected) in [
        (serde_json::json!({"model": "gpt-5.5"}), "gpt-5.5"),
        (
            serde_json::json!({"model": {"backend": "codex", "model": "gpt-5.5"}}),
            "gpt-5.5",
        ),
        (
            serde_json::json!({"model": {"model": "gpt-5.6-sol"}}),
            "must name the provider",
        ),
        (serde_json::json!({"model": 5}), "payload.model must be"),
        (
            serde_json::json!({"backend": "codex"}),
            "Unknown payload key",
        ),
    ] {
        let mut payload = selection.as_object().unwrap().clone();
        payload.insert("name".into(), serde_json::json!("refused"));
        payload.insert("jurisdiction".into(), serde_json::json!("A charter"));
        // Refused while freezing the ask, before any request is filed.
        let item = ChangeItem {
            target: "cairn://p/prj/threads".into(),
            mode: ChangeMode::Append,
            payload: Some(serde_json::Value::Object(payload)),
        };
        let refusal = apply(&orch, &item).await.unwrap_err();
        assert!(refusal.error.contains(expected), "{}", refusal.error);
        assert!(cairn_core_base::threads::queries::list(&orch.db.local, "p")
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM jobs WHERE project_id = 'p'", (),)
                .await
                .unwrap(),
            Some(0)
        );
        assert!(
            emitter.events_named("db-change").is_empty(),
            "{:?}",
            emitter.events_named("db-change")
        );
    }
}

/// The operator's direct creation of top-level `name` on `model`, a bare name
/// or a `{backend, model}` pair as the app sends it.
async fn admit(orch: &Orchestrator, name: &str, model: serde_json::Value) -> Result<(), String> {
    let selection = match &model {
        serde_json::Value::String(bare) => {
            cairn_core::models::ModelSelection::new("", cairn_core::models::Model::new(bare))
        }
        pair => cairn_core::models::ModelSelection::new(
            pair["backend"].as_str().unwrap(),
            cairn_core::models::Model::new(pair["model"].as_str().unwrap()),
        ),
    };
    cairn_core::threads::crud::create_with_admission(
        orch,
        &orch.db.local,
        CreateThread {
            parent_thread_id: None,
            project_id: "p".into(),
            name: Some(name.into()),
            jurisdiction: None,
            definition: None,
            model: Some(selection),
        },
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

/// Tenet 1472 at thread creation: an Antigravity model is reached by naming
/// its provider, and the provider outlives the name-only `jobs.model` because
/// it is seated in the thread's host snapshot, which every turn resolves from,
/// installed in the birth transaction itself. A bare Gemini name is refused
/// rather than placed by its spelling.
#[tokio::test(flavor = "multi_thread")]
async fn thread_creation_resource_seats_an_antigravity_selection() {
    let (orch, _emitter) = seeded_orch_with_emitter().await;
    let mut enabled = orch.enabled_providers();
    enabled.push(cairn_core::internal::backends::agy::AGY_BACKEND_KEY.to_string());
    orch.update_settings(cairn_core::models::UpdateSettings {
        enabled_providers: Some(enabled),
        ..Default::default()
    })
    .unwrap();
    let agents = orch.config_dir.join("agents");
    std::fs::create_dir_all(&agents).unwrap();
    std::fs::write(
        agents.join("thread.md"),
        "---\nname: Thread\ndescription: Holds an ongoing topic\nmodels: [lg]\n---\n\nHold the topic.\n",
    )
    .unwrap();

    for bare in [
        serde_json::json!("gemini-4-neon"),
        serde_json::json!("gemini-4-neon-high"),
        serde_json::json!({"backend": "claude", "model": "gemini-4-neon"}),
        serde_json::json!({"backend": "claude", "model": "gemini-4-neon-high"}),
    ] {
        let refused = admit(&orch, "bare", bare).await.unwrap_err();
        assert!(refused.contains("gemini-4-neon"), "{refused}");
    }
    assert!(
        cairn_core_base::threads::queries::list(&orch.db.local, "p")
            .await
            .unwrap()
            .is_empty(),
        "a refused bare name allocates nothing"
    );

    admit(
        &orch,
        "neon",
        serde_json::json!({"backend": "agy", "model": "gemini-4-neon"}),
    )
    .await
    .unwrap();
    let (job_id, job_model, backend): (String, Option<String>, String) = orch
        .db
        .local
        .query_one(
            format!(
                "SELECT j.id, j.model, s.backend FROM jobs j
                 JOIN threads t ON t.id = j.thread_id
                 JOIN sessions s ON s.id = j.current_session_id
                 WHERE t.name = 'neon' AND {}",
                cairn_core::threads::SESSION_JOB_SHAPE
            ),
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?, row.text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(job_model.as_deref(), Some("gemini-4-neon"));
    assert_eq!(backend, "agy");

    // Exercise an edit on an already established host, including a bare id
    // refusal before seating the explicit pair again.
    let edit = |model| ChangeItem {
        target: "cairn://p/prj/neon".into(),
        mode: ChangeMode::Patch,
        payload: Some(serde_json::json!({"model": model})),
    };
    apply(&orch, &edit(serde_json::json!("opus")))
        .await
        .unwrap();
    assert!(apply(&orch, &edit(serde_json::json!("gemini-4-neon")))
        .await
        .is_err());
    assert_eq!(
        orch.db
            .local
            .query_text("SELECT model FROM jobs WHERE id = ?1", (job_id.clone(),))
            .await
            .unwrap()
            .as_deref(),
        Some("opus"),
        "a refused bare edit preserves the previous model"
    );
    apply(
        &orch,
        &edit(serde_json::json!({"backend":"agy", "model":"gemini-4-neon"})),
    )
    .await
    .unwrap();

    let job_model = orch
        .db
        .local
        .query_text("SELECT model FROM jobs WHERE id = ?1", (job_id.clone(),))
        .await
        .unwrap();
    assert_eq!(job_model.as_deref(), Some("gemini-4-neon"));
    // What every turn asks: the host snapshot's selection beside jobs.model,
    // before and after the per-turn tracking refresh.
    for refresh in [false, true] {
        if refresh {
            cairn_core::internal::execution::jobs::ensure_job_agent_snapshot(&orch, &job_id)
                .await
                .unwrap();
        }
        let snapshot = orch
            .db
            .local
            .query_text(
                "SELECT e.snapshot FROM executions e JOIN jobs j ON j.execution_id = e.id
                 WHERE j.id = ?1",
                (job_id.clone(),),
            )
            .await
            .unwrap()
            .expect("creation seats the thread's host");
        let snapshot = cairn_core::config::snapshot_migrate::load(&snapshot).unwrap();
        let agent = &snapshot.agents["thread"];
        assert!(
            agent.edited_keys.is_empty(),
            "the thread still tracks its agent"
        );
        assert_eq!(
            cairn_core::internal::backends::effective_backend_name(
                agent.selection.as_ref(),
                job_model.as_deref()
            )
            .as_deref(),
            Some("agy"),
            "refreshed: {refresh}"
        );
    }
}

async fn seeded_orch_with_emitter() -> (Orchestrator, Arc<CapturingEmitter>) {
    let local = LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
        .await
        .unwrap();
    local
        .execute_script(
            "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('p','w','P','prj','/tmp/p',1,1);",
        )
        .await
        .unwrap();
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let db = Arc::new(DbState::new(Arc::new(local), search));
    let emitter = Arc::new(CapturingEmitter::new());
    let orch = OrchestratorBuilder::new(
        db,
        Arc::new(
            TestServicesBuilder::new()
                .with_emitter(emitter.clone())
                .build(),
        ),
        tempfile::tempdir().unwrap().keep(),
        crate::test_support::test_surface_ports(),
    )
    .build();
    orch.update_settings(cairn_core::models::UpdateSettings {
        enabled_providers: Some(vec!["claude".into(), "codex".into()]),
        ..Default::default()
    })
    .unwrap();
    let mut codex = claude_models().remove(0);
    codex.id = "gpt-5.6-sol".into();
    codex.model = "gpt-5.6-sol".into();
    codex.display_name = "gpt-5.6-sol".into();
    for (backend, models) in [("claude", claude_models()), ("codex", vec![codex])] {
        orch.seed_model_catalog_for_test(ProviderModelCatalog {
            backend: backend.into(),
            models,
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        });
    }
    let agents = orch.config_dir.join("agents");
    std::fs::create_dir_all(&agents).unwrap();
    std::fs::write(
        agents.join("thread.md"),
        "---\nname: Thread\ndescription: Holds a topic\nmodels: [lg]\n---\nHold the topic.\n",
    )
    .unwrap();
    (orch, emitter)
}

fn request() -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: None,
        tool: "change".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
    }
}

fn patch(payload: serde_json::Value) -> ChangeItem {
    ChangeItem {
        target: "cairn://p/prj/roadmap".to_string(),
        mode: ChangeMode::Patch,
        payload: Some(payload),
    }
}

async fn apply(orch: &Orchestrator, item: &ChangeItem) -> ResourceMutationResult<String> {
    dispatch_resource_change(orch, &request(), 0, item, false)
        .await
        .map(|change| change.summary)
}

/// `item` as the verified desktop operator writes it.
#[cfg(test)]
async fn apply_as_operator(
    orch: &Orchestrator,
    item: &ChangeItem,
) -> ResourceMutationResult<String> {
    let request = operator_request();
    dispatch_resource_change(orch, &request, 0, item, false)
        .await
        .map(|change| change.summary)
}

/// A request as the verified desktop operator makes it.
#[cfg(test)]
fn operator_request() -> McpCallbackRequest {
    McpCallbackRequest {
        origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
        ..request()
    }
}

async fn seed_thread(orch: &Orchestrator) -> String {
    cairn_core::threads::crud::create(
        &orch.db.local,
        CreateThread {
            parent_thread_id: None,
            project_id: "p".into(),
            name: Some("roadmap".into()),
            jurisdiction: None,
            definition: None,
            model: None,
        },
    )
    .await
    .unwrap()
    .id
}

async fn session_model(orch: &Orchestrator, thread_id: &str) -> Option<String> {
    orch.db
        .local
        .query_one(
            format!(
                "SELECT j.model FROM jobs j WHERE j.thread_id = ?1 AND {}",
                cairn_core::threads::SESSION_JOB_SHAPE
            ),
            cairn_db::turso::params![thread_id],
            |row| row.opt_text(0),
        )
        .await
        .unwrap()
}

async fn current_session(orch: &Orchestrator, thread_id: &str) -> (String, String) {
    orch.db
        .local
        .query_one(
            format!(
                "SELECT s.id, s.backend FROM sessions s
                 JOIN jobs j ON j.current_session_id = s.id
                 WHERE j.thread_id = ?1 AND {}",
                cairn_core::threads::SESSION_JOB_SHAPE
            ),
            cairn_db::turso::params![thread_id],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn same_provider_thread_model_patch_keeps_the_native_session() {
    let orch = seeded_orch().await;
    let thread_id = seed_thread(&orch).await;
    let before = current_session(&orch, &thread_id).await;

    apply(&orch, &patch(serde_json::json!({ "model": "fable" })))
        .await
        .unwrap();

    assert_eq!(
        session_model(&orch, &thread_id).await.as_deref(),
        Some("fable"),
        "the edit updates the job's launch model"
    );
    assert_eq!(current_session(&orch, &thread_id).await, before);
}

#[tokio::test]
async fn cross_provider_thread_model_edits_rotate_at_edit_time() {
    let orch = seeded_orch().await;
    let mut enabled = orch.enabled_providers();
    enabled.push(cairn_core::internal::backends::agy::AGY_BACKEND_KEY.to_string());
    orch.update_settings(cairn_core::models::UpdateSettings {
        enabled_providers: Some(enabled),
        ..Default::default()
    })
    .unwrap();
    let thread_id = seed_thread(&orch).await;
    let job_id = session_job_id(&orch).await;
    let (source_id, _) = current_session(&orch, &thread_id).await;
    orch.db
        .local
        .execute(
            "UPDATE sessions SET backend = 'codex' WHERE id = ?1",
            (source_id,),
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE jobs SET model = 'gpt-5.6-sol' WHERE id = ?1",
            (job_id.clone(),),
        )
        .await
        .unwrap();
    // A task carrying this thread id is not the thread's session job.
    orch.db
        .local
        .execute(
            "INSERT INTO jobs (id, thread_id, parent_job_id, project_id, node_name,
                           uri_segment, status, model, created_at, updated_at)
         VALUES ('decoy-task', ?1, ?2, 'p', 'Survey', 'survey', 'complete', 'sonnet', 9, 9)",
            (thread_id.clone(), job_id.clone()),
        )
        .await
        .unwrap();

    for (index, (snapshot_edit, backend, model)) in [
        (false, "claude", "fable"),
        (false, "agy", "gemini-4-neon"),
        (true, "claude", "fable"),
        (true, "agy", "gemini-4-neon"),
    ]
    .into_iter()
    .enumerate()
    {
        let (source_id, source_backend) = current_session(&orch, &thread_id).await;
        let run_id = format!("provider-change-run-{index}");
        orch.db.local.execute(
            "INSERT INTO runs (id, job_id, project_id, session_id, status, created_at, updated_at)
             VALUES (?1, ?2, 'p', ?3, 'live', 1, 1)",
            (run_id.clone(), job_id.clone(), source_id.clone()),
        ).await.unwrap();
        let selection =
            cairn_core::models::ModelSelection::new(backend, cairn_core::models::Model::new(model));
        if snapshot_edit {
            let execution_id =
                cairn_core::internal::execution::jobs::ensure_job_agent_snapshot(&orch, &job_id)
                    .await
                    .unwrap()
                    .unwrap();
            let json = orch
                .db
                .local
                .query_text(
                    "SELECT snapshot FROM executions WHERE id = ?1",
                    (execution_id.clone(),),
                )
                .await
                .unwrap()
                .unwrap();
            let mut agent = cairn_core::config::snapshot_migrate::load(&json)
                .unwrap()
                .agents["thread"]
                .clone();
            agent.selection = Some(selection.clone());
            cairn_core::internal::execution::snapshot_edit::update_execution_agent(
                &orch,
                &execution_id,
                "thread",
                serde_json::json!({"selection": agent.selection}),
                None,
                None,
            )
            .await
            .unwrap();
        } else {
            apply(
                &orch,
                &patch(serde_json::json!({
                    "model": {"backend": backend, "model": model}
                })),
            )
            .await
            .unwrap();
        }

        let (successor_id, successor_backend) = current_session(&orch, &thread_id).await;
        assert_ne!(
            successor_id, source_id,
            "the edit eagerly creates a successor"
        );
        assert_eq!(successor_backend, backend);
        assert_eq!(
            session_model(&orch, &thread_id).await.as_deref(),
            Some(model)
        );
        assert_eq!(
            orch.db
                .local
                .query_one(
                    "SELECT status, terminal_reason, replaced_by_id FROM sessions WHERE id = ?1",
                    (source_id,),
                    |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
                )
                .await
                .unwrap(),
            (
                "closed".into(),
                Some("provider_change".into()),
                Some(successor_id.clone())
            ),
        );
        assert_eq!(
            orch.db
                .local
                .query_one(
                    "SELECT status, exit_reason FROM runs WHERE id = ?1",
                    (run_id.clone(),),
                    |row| Ok((row.text(0)?, row.opt_text(1)?)),
                )
                .await
                .unwrap(),
            ("exited".into(), Some("provider_change".into())),
        );
        let successor = cairn_core::sessions::queries::get(&orch.db.local, &successor_id)
            .await
            .unwrap();
        assert_eq!(
            successor.backend_id, None,
            "Continue has not launched a native session"
        );
        assert!(orch
            .process_state
            .find_process_by_session(&successor_id)
            .is_none());
        let boundary = orch.db.local.query_text(
            "SELECT data FROM events WHERE run_id = ?1 AND event_type = 'system:session_boundary'",
            (run_id,),
        ).await.unwrap().expect("provider-change boundary at the edit");
        let boundary: serde_json::Value = serde_json::from_str(&boundary).unwrap();
        assert_eq!(boundary["raw"]["kind"], "provider_change");
        assert_eq!(boundary["raw"]["fromBackend"], source_backend);
        assert_eq!(boundary["raw"]["toBackend"], backend);
        assert_eq!(boundary["raw"]["model"], model);

        cairn_core::internal::execution::jobs::ensure_job_agent_snapshot(&orch, &job_id)
            .await
            .unwrap();
        let json = orch.db.local.query_text(
            "SELECT e.snapshot FROM executions e JOIN jobs j ON j.execution_id = e.id WHERE j.id = ?1",
            (job_id.clone(),),
        ).await.unwrap().unwrap();
        let snapshot = cairn_core::config::snapshot_migrate::load(&json).unwrap();
        assert_eq!(
            snapshot.agents["thread"].selection.as_ref(),
            Some(&selection)
        );
        assert_eq!(
            cairn_core::internal::backends::effective_backend_name(
                snapshot.agents["thread"].selection.as_ref(),
                Some(model),
            )
            .as_deref(),
            Some(backend),
            "the Continue launch keeps the seated provider after refresh",
        );
    }
    assert_eq!(
        orch.db
            .local
            .query_text("SELECT model FROM jobs WHERE id = 'decoy-task'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("sonnet"),
        "a spawned task keeps the model it ran with",
    );
}

async fn session_job_id(orch: &Orchestrator) -> String {
    orch.db
        .local
        .read(|conn| {
            Box::pin(async move {
                cairn_core_base::threads::address::session_job_id_by_home_conn(
                    conn,
                    "prj",
                    &cairn_uri::ThreadHome::top("roadmap"),
                )
                .await
            })
        })
        .await
        .unwrap()
        .expect("thread session job")
}

#[tokio::test]
async fn thread_stop_interrupts_live_run_and_dry_run_is_silent() {
    let orch = seeded_orch().await;
    seed_thread(&orch).await;
    let job_id = session_job_id(&orch).await;
    orch.db.local.execute(
        "INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at) VALUES ('thread-live-run', ?1, 'p', 'live', 1, 1)",
        (job_id.clone(),),
    ).await.unwrap();
    let item = patch(serde_json::json!({"action": "stop"}));

    apply_dry_run(&orch, &item).await.unwrap();
    assert_eq!(
        orch.db
            .local
            .query_text("SELECT status FROM runs WHERE id = 'thread-live-run'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("live")
    );

    apply(&orch, &item).await.unwrap();
    assert_ne!(
        orch.db
            .local
            .query_text("SELECT status FROM runs WHERE id = 'thread-live-run'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("live")
    );
}

#[tokio::test]
async fn thread_stop_cancels_runless_pending_turn_and_idles_job() {
    let orch = seeded_orch().await;
    seed_thread(&orch).await;
    let job_id = session_job_id(&orch).await;
    let session_id = orch
        .db
        .local
        .query_text(
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            (job_id.clone(),),
        )
        .await
        .unwrap()
        .expect("thread session");
    let snapshot = serde_json::json!({
        "recipe": {
            "id": "host-thread", "name": "Session Host", "description": null,
            "trigger": "manual", "nodes": [], "edges": []
        },
        "agents": {},
        "skills": {},
        "triggerContext": { "issueId": null, "projectId": "p", "triggerType": "manual" },
        "delegatedPackets": [],
        "createdAt": 1
    })
    .to_string();
    orch.db.local.execute(
        "INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot, triggered_by)
         VALUES ('thread-host-execution', 'host-thread', 'p', 'running', 1, ?1, 'manual')",
        (snapshot,),
    ).await.unwrap();
    orch.db
        .local
        .execute(
            "UPDATE jobs SET execution_id = 'thread-host-execution' WHERE id = ?1",
            (job_id.clone(),),
        )
        .await
        .unwrap();
    orch.db.local.execute(
        "INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES ('thread-pending-turn', ?1, ?2, 1, 'pending', 'follow_up', 1, 1)",
        cairn_db::turso::params![session_id, job_id.clone()],
    ).await.unwrap();
    orch.db.local.execute(
        "UPDATE jobs SET status = 'running', current_turn_id = 'thread-pending-turn' WHERE id = ?1",
        (job_id.clone(),),
    ).await.unwrap();

    cairn_core::internal::execution::advancement::recompute_job(&orch, &job_id).unwrap();
    assert_eq!(
        orch.db
            .local
            .query_text("SELECT status FROM jobs WHERE id = ?1", (job_id.clone(),))
            .await
            .unwrap()
            .as_deref(),
        Some("running"),
        "a passive thread host with a live pending turn is running"
    );

    apply(&orch, &patch(serde_json::json!({"action": "stop"})))
        .await
        .unwrap();
    assert_eq!(
        orch.db
            .local
            .query_text(
                "SELECT state FROM turns WHERE id = 'thread-pending-turn'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
        Some("cancelled")
    );
    assert_eq!(
        orch.db
            .local
            .query_text("SELECT status FROM jobs WHERE id = ?1", (job_id.clone(),))
            .await
            .unwrap()
            .as_deref(),
        Some("idle")
    );

    orch.db
        .local
        .execute(
            "UPDATE jobs SET status = 'complete' WHERE id = ?1",
            (job_id.clone(),),
        )
        .await
        .unwrap();
    let direct = orch
        .db
        .local
        .read({
            let job_id = job_id.clone();
            move |conn| {
                let job_id = job_id.clone();
                Box::pin(async move {
                    cairn_core::internal::execution::advancement::recompute_job_status_conn(
                        conn, &job_id,
                    )
                    .await
                })
            }
        })
        .await
        .unwrap();
    assert_eq!(direct, cairn_db::models::JobStatus::Complete);

    cairn_core::internal::execution::advancement::recompute_job(&orch, &job_id).unwrap();
    assert_eq!(
        orch.db
            .local
            .query_text("SELECT status FROM jobs WHERE id = ?1", (job_id,))
            .await
            .unwrap()
            .as_deref(),
        Some("complete"),
        "a closed thread's terminal status is sticky in the execution sweep"
    );
}

#[tokio::test]
async fn patch_leaves_the_rest_of_the_thread_alone_when_only_the_model_moves() {
    let orch = seeded_orch().await;
    let thread_id = seed_thread(&orch).await;

    apply(&orch, &patch(serde_json::json!({ "model": "fable" })))
        .await
        .unwrap();

    let thread = cairn_core_base::threads::queries::get(&orch.db.local, &thread_id)
        .await
        .unwrap()
        .expect("the thread");
    assert_eq!(thread.name, "roadmap");
    assert_eq!(thread.status, cairn_db::models::ThreadStatus::Active);
}

#[tokio::test]
async fn an_empty_model_is_refused_rather_than_silently_clearing_one() {
    let orch = seeded_orch().await;
    let thread_id = seed_thread(&orch).await;

    let refused = apply(&orch, &patch(serde_json::json!({ "model": "   " }))).await;
    assert!(refused.is_err(), "a blank model names nothing");
    assert_eq!(session_model(&orch, &thread_id).await, None);

    let refused = apply(&orch, &patch(serde_json::json!({ "model": 5 }))).await;
    assert!(refused.is_err(), "a non-string model names nothing");
}

/// Closing and reopening through the resource patch reaches the same persisted
/// state the desktop command reaches, because both build the same
/// `crud::update` operation. Two entry points, one implementation — which is
/// the whole reason the direct-SQL status path was removed.
#[tokio::test]
async fn closing_and_reopening_through_the_resource_matches_the_desktop_update() {
    let orch = seeded_orch().await;
    let thread_id = seed_thread(&orch).await;

    apply(&orch, &patch(serde_json::json!({ "status": "closed" })))
        .await
        .unwrap();
    let via_resource = cairn_core_base::threads::queries::get(&orch.db.local, &thread_id)
        .await
        .unwrap()
        .expect("the thread");
    assert_eq!(via_resource.status, cairn_db::models::ThreadStatus::Closed);

    // Reopen and re-close, this time through the command's own path.
    let update = |status| cairn_core::models::UpdateThread {
        id: thread_id.clone(),
        name: None,
        jurisdiction: None,
        definition: None,
        status: Some(status),
        model: None,
    };
    cairn_core::threads::crud::update(
        &orch.db.local,
        update(cairn_db::models::ThreadStatus::Active),
    )
    .await
    .unwrap();
    let via_command = cairn_core::threads::crud::update(
        &orch.db.local,
        update(cairn_db::models::ThreadStatus::Closed),
    )
    .await
    .unwrap();

    assert_eq!(
        (
            via_command.thread.status,
            via_command.thread.name,
            via_command.thread.jurisdiction
        ),
        (
            via_resource.status,
            via_resource.name,
            via_resource.jurisdiction
        ),
        "the agent-side patch and the desktop command land on one end state"
    );
}

/// Name-based resolution must keep finding a closed thread, or a thread could be
/// closed and then never reopened, renamed, or deleted from the resource side.
#[tokio::test]
async fn a_closed_thread_is_still_addressable_by_name() {
    let orch = seeded_orch().await;
    let thread_id = seed_thread(&orch).await;
    apply(&orch, &patch(serde_json::json!({ "status": "closed" })))
        .await
        .unwrap();

    apply(&orch, &patch(serde_json::json!({ "status": "active" })))
        .await
        .expect("a closed thread resolves by name so it can be reopened");

    assert_eq!(
        cairn_core_base::threads::queries::get(&orch.db.local, &thread_id)
            .await
            .unwrap()
            .expect("the thread")
            .status,
        cairn_db::models::ThreadStatus::Active
    );
}

#[tokio::test]
async fn an_unknown_status_is_refused_and_changes_nothing() {
    let orch = seeded_orch().await;
    let thread_id = seed_thread(&orch).await;

    apply(
        &orch,
        &patch(serde_json::json!({ "status": "archived", "jurisdiction": "own it" })),
    )
    .await
    .expect_err("the vocabulary is exactly active and closed");

    let thread = cairn_core_base::threads::queries::get(&orch.db.local, &thread_id)
        .await
        .unwrap()
        .expect("the thread");
    assert_eq!(thread.status, cairn_db::models::ThreadStatus::Active);
    assert_eq!(
        thread.jurisdiction, None,
        "a refused patch applies none of its keys"
    );
}

async fn thread_overview(orch: &Orchestrator) -> String {
    crate::threads::read_thread(
        &orch.db.local,
        &orch.db.all_dbs().await,
        "prj",
        &cairn_uri::ThreadHome::top("roadmap"),
        &[],
        crate::thread_seed::ChildSelection::Live,
        &cairn_core::internal::execution::jobs::liveness::WorkObserver::read(orch)
            .await
            .unwrap(),
    )
    .await
    .unwrap()
}

/// A thread's placement default (cairn/5920): the patch echoes the line, the
/// overview shows it, and `executor:null` takes it away again.
#[tokio::test]
async fn a_thread_placement_default_round_trips_through_patch_and_overview() {
    let orch = seeded_orch().await;
    seed_thread(&orch).await;

    apply_as_operator(
        &orch,
        &patch(serde_json::json!({ "executor": { "os": "linux" } })),
    )
    .await
    .unwrap();
    let overview = thread_overview(&orch).await;
    assert!(
        overview.contains("Placement default: os linux (set "),
        "{overview}"
    );
    assert!(overview.contains(" by operator"), "{overview}");

    // A rename leaves the default where it was: it is the thread's, by id.
    apply_as_operator(
        &orch,
        &patch(serde_json::json!({ "name": "north-star", "executor": { "os": "macos" } })),
    )
    .await
    .unwrap();
    let back = ChangeItem {
        target: "cairn://p/prj/north-star".into(),
        mode: ChangeMode::Patch,
        payload: Some(serde_json::json!({ "name": "roadmap" })),
    };
    apply(&orch, &back).await.unwrap();
    assert!(thread_overview(&orch)
        .await
        .contains("Placement default: os macos"));

    apply_as_operator(&orch, &patch(serde_json::json!({ "executor": null })))
        .await
        .unwrap();
    assert!(!thread_overview(&orch).await.contains("Placement default"));
}

/// A string naming one platform or machine sets the default its object would,
/// in a preview and an apply alike, and the reply names the conversion. A
/// string naming nothing the fleet knows is refused and leaves the default as
/// it was; `null` still clears it.
#[tokio::test]
async fn a_thread_placement_default_takes_a_string_naming_one_platform_or_machine() {
    let orch = seeded_orch().await;
    seed_thread(&orch).await;
    let operator = operator_request();
    let linux = patch(serde_json::json!({ "executor": " Linux " }));
    let converted = "Adjusted: `payload.executor` \" Linux \" \u{2192} {\"os\":\"linux\"}";

    let preview = dispatch_resource_change(&orch, &operator, 0, &linux, true)
        .await
        .unwrap()
        .summary;
    assert!(
        preview.contains("Would set the placement default to os linux"),
        "{preview}"
    );
    assert!(preview.contains(converted), "{preview}");
    assert!(!thread_overview(&orch).await.contains("Placement default"));

    let applied = apply_as_operator(&orch, &linux).await.unwrap();
    assert_eq!(applied.matches("Adjusted:").count(), 1, "{applied}");
    assert!(applied.contains(converted), "{applied}");
    let overview = thread_overview(&orch).await;
    assert!(
        overview.contains("Placement default: os linux (set "),
        "{overview}"
    );

    let refused = apply_as_operator(&orch, &patch(serde_json::json!({ "executor": "nowhere" })))
        .await
        .unwrap_err();
    assert!(
        refused.error.contains("`payload.executor` \"nowhere\"")
            && refused.error.contains("cairn://executors"),
        "{}",
        refused.error
    );
    assert_eq!(thread_overview(&orch).await, overview);

    let object = apply_as_operator(
        &orch,
        &patch(serde_json::json!({ "executor": { "os": "linux" } })),
    )
    .await
    .unwrap();
    assert!(!object.contains("Adjusted:"), "{object}");
    apply_as_operator(&orch, &patch(serde_json::json!({ "executor": null })))
        .await
        .unwrap();
    assert!(!thread_overview(&orch).await.contains("Placement default"));
}

/// Every write that takes a selector object reads a string there, and only
/// those: a fenced command's `executor` is a plain machine name and is left
/// alone.
#[test]
fn every_selector_bearing_write_reads_a_string_executor() {
    use cairn_uri::ResourceKind as K;
    for (kind, mode) in [
        (K::NodeChecks, ChangeMode::Append),
        (K::TaskChecks, ChangeMode::Append),
        (K::NodeTerminal, ChangeMode::Create),
        (K::TaskTerminal, ChangeMode::Create),
        (K::ProjectTerminal, ChangeMode::Create),
        (K::NodeRepl, ChangeMode::Create),
        (K::Node, ChangeMode::Patch),
        (K::Task, ChangeMode::Patch),
        (K::Thread, ChangeMode::Patch),
    ] {
        assert!(
            super::declares_selector(kind, mode),
            "{kind:?} {mode:?} takes a selector"
        );
    }
    assert!(!super::declares_selector(K::Requests, ChangeMode::Append));
    assert!(!super::declares_selector(K::Thread, ChangeMode::Delete));
}

/// A terminal create reads a named string as its object: both preview the
/// same machine, and only the string's reply carries one shorthand note.
#[tokio::test]
async fn a_terminal_create_reads_a_named_string_as_its_object() {
    let orch = seeded_orch().await;
    let operator = operator_request();
    let create = |executor: serde_json::Value| ChangeItem {
        target: "cairn://p/prj/terminal/probe".into(),
        mode: ChangeMode::Create,
        payload: Some(serde_json::json!({ "command": "true", "executor": executor })),
    };
    let mut previews = Vec::new();
    for executor in [
        serde_json::json!("local"),
        serde_json::json!({ "name": "local" }),
    ] {
        previews.push(
            dispatch_resource_change(&orch, &operator, 0, &create(executor), true)
                .await
                .unwrap()
                .summary,
        );
    }
    let [string, object] = previews.as_slice() else {
        unreachable!()
    };
    assert!(object.contains("on executor local"), "{object}");
    assert!(!object.contains("Adjusted:"), "{object}");
    assert_eq!(string.matches("Adjusted:").count(), 1, "{string}");
    assert!(
        string.contains("\"local\" \u{2192} {\"name\":\"local\"}"),
        "{string}"
    );
    assert_eq!(string.lines().next(), object.lines().next());
}

/// The patch takes the selector rules a per-call `executor` does, and a name
/// is refused at set time when no machine answers to it.
#[tokio::test]
async fn a_placement_default_naming_nothing_is_refused_with_the_machines_that_exist() {
    let orch = seeded_orch().await;
    seed_thread(&orch).await;
    apply_as_operator(&orch, &patch(serde_json::json!({ "executor": {} })))
        .await
        .unwrap_err();
}

/// A missing or unknown run is not the operator: a request that is neither the
/// verified desktop operator nor an authenticated run cannot set a default, and
/// the rename riding with it never happens.
#[tokio::test]
async fn only_the_desktop_operator_sets_a_placement_default_without_a_run() {
    use cairn_core::internal::fleet::placement_default::{load, DefaultOwner};
    let orch = seeded_orch().await;
    let thread_id = seed_thread(&orch).await;
    let unattributable = [
        request(),
        McpCallbackRequest {
            origin: Some(cairn_common::protocol::DispatchOrigin::UnverifiedLocal),
            ..request()
        },
        McpCallbackRequest {
            run_id: Some("run-unknown".to_string()),
            ..request()
        },
    ];
    for request in unattributable {
        let item =
            patch(serde_json::json!({ "name": "north-star", "executor": { "os": "linux" } }));
        dispatch_resource_change(&orch, &request, 0, &item, false)
            .await
            .expect_err("an unattributable writer is refused");
        dispatch_resource_change(
            &orch,
            &request,
            0,
            &patch(serde_json::json!({ "name": "north-star", "executor": null })),
            false,
        )
        .await
        .expect_err("an unattributable writer cannot clear a default either");
        let thread = cairn_core_base::threads::queries::get(&orch.db.local, &thread_id)
            .await
            .unwrap()
            .expect("the thread still exists");
        assert_eq!(thread.name, "roadmap", "the rename must not have applied");
        assert!(
            load(&orch.db.local, &DefaultOwner::Thread(thread_id.clone()))
                .await
                .unwrap()
                .is_none()
        );
    }
}

/// A thread's task has a default of its own, on its own job, and never shares
/// the thread's.
#[tokio::test]
async fn a_thread_tasks_placement_default_is_its_own() {
    let orch = seeded_orch().await;
    let thread_id = seed_thread(&orch).await;
    let session = cairn_core::threads::ensure_thread_session(&orch.db.local, &thread_id)
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO jobs (id, parent_job_id, project_id, status, node_name, uri_segment, created_at, updated_at) VALUES ('j-probe', ?1, 'p', 'running', 'probe', 'probe', 3, 3)",
            (session.as_str(),),
        )
        .await
        .unwrap();
    apply_as_operator(
        &orch,
        &patch(serde_json::json!({ "executor": { "os": "linux" } })),
    )
    .await
    .unwrap();
    let task = ChangeItem {
        target: "cairn://p/prj/roadmap/task/probe".into(),
        mode: ChangeMode::Patch,
        payload: Some(serde_json::json!({ "executor": { "os": "macos" } })),
    };
    apply_as_operator(&orch, &task).await.unwrap();
    use cairn_core::internal::fleet::placement_default::{load, DefaultOwner};
    let task_default = load(&orch.db.local, &DefaultOwner::Job("j-probe".into()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task_default.selector.os.as_deref(), Some("macos"));
    let thread_default = load(&orch.db.local, &DefaultOwner::Thread(thread_id.clone()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(thread_default.selector.os.as_deref(), Some("linux"));
    // The session job resolves to its thread's row, not a row of its own.
    assert_eq!(
        DefaultOwner::for_job(&orch.db.local, &session)
            .await
            .unwrap(),
        DefaultOwner::Thread(thread_id)
    );
}

/// An `executor` beside other keys is validated with them: a default naming
/// nothing refuses the whole patch, so the rename it rode with never happens.
#[tokio::test]
async fn a_refused_placement_default_applies_none_of_the_patch() {
    let orch = seeded_orch().await;
    let thread_id = seed_thread(&orch).await;
    for executor in [
        serde_json::json!({ "name": "ghost" }),
        serde_json::json!({ "name": "bbs", "os": "linux" }),
    ] {
        apply_as_operator(
            &orch,
            &patch(serde_json::json!({ "name": "north-star", "executor": executor })),
        )
        .await
        .expect_err("an invalid default refuses the patch");
        let thread = cairn_core_base::threads::queries::get(&orch.db.local, &thread_id)
            .await
            .unwrap()
            .expect("the thread still exists");
        assert_eq!(thread.name, "roadmap", "the rename must not have applied");
    }
}
