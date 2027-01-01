use super::*;

async fn orchestrator() -> crate::orchestrator::Orchestrator {
    let local = LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
        .await
        .unwrap();
    let search = std::sync::Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep())
            .unwrap(),
    );
    let orch = crate::orchestrator::OrchestratorBuilder::new(
        std::sync::Arc::new(cairn_core_base::db::DbState::new(
            std::sync::Arc::new(local),
            search,
        )),
        std::sync::Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::surface_testing::surface_ports(),
    )
    .build();
    std::fs::create_dir_all(orch.config_dir.join("agents")).unwrap();
    orch.db
        .local
        .execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES ('project-a', 'default', 'project-a', 'project-a', '/tmp/project-a', 1, 1);",
        )
        .await
        .unwrap();
    orch
}

fn define(orch: &crate::orchestrator::Orchestrator, id: &str, keys: &str) -> std::path::PathBuf {
    let path = orch.config_dir.join(format!("agents/{id}.md"));
    let body = format!(
        "---\nname: {id}\ndescription: Holds a topic\nmodels: [lg]\n{keys}---\nHold the topic.\n"
    );
    std::fs::write(&path, body).unwrap();
    path
}

async fn roadmap(db: &LocalDb) -> Thread {
    let input = CreateThread {
        parent_thread_id: None,
        project_id: "project-a".into(),
        name: Some("roadmap".into()),
        jurisdiction: None,
        definition: None,
        model: None,
    };
    create(db, input).await.unwrap()
}

#[tokio::test]
async fn an_agent_cannot_widen_a_confined_thread_and_a_missing_copy_stops_it() {
    use cairn_domain::{AgentReach, Fence};
    let orch = orchestrator().await;
    let db = &orch.db.local;
    define(&orch, "thread", "fence: allow\n");
    let confined = define(&orch, "confined", "fence: deny\nnetwork: relayOnly\n");
    let thread = roadmap(db).await;
    let set = |agent: Option<&str>, editor| {
        let definition = agent.map(|agent| format!(r#"{{"agent":"{agent}","triggers":[]}}"#));
        let input = UpdateThread {
            id: thread.id.clone(),
            name: None,
            jurisdiction: None,
            definition: Some(definition),
            status: None,
            model: None,
        };
        let orch = &orch;
        async move { update_with_lifecycle(orch, db, input, editor).await }
    };
    let reach = || async {
        super::super::definition::live_reach(db, &thread.id)
            .await
            .unwrap()
    };

    set(Some("workspace:confined"), ThreadEditor::Agent)
        .await
        .unwrap();
    assert_eq!(reach().await, Some(AgentReach::NARROWEST));
    let job_id = session_job_id(db, &thread.id).await.unwrap().unwrap();

    define(
        &orch,
        "listed",
        "fence: deny\nnetwork: relayOnly\nallowedMcpServers: [bugs]\n",
    );
    let error = set(Some("workspace:listed"), ThreadEditor::Agent)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(Fence::WIDENING_RULE) && error.contains("`bugs`"),
        "{error}"
    );
    assert_eq!(reach().await, Some(AgentReach::NARROWEST));

    for wider in [Some("thread"), None, Some("confined")] {
        let error = set(wider, ThreadEditor::Agent)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(Fence::WIDENING_RULE), "{wider:?}: {error}");
        assert_eq!(reach().await, Some(AgentReach::NARROWEST), "{wider:?}");
    }

    {
        use cairn_config::library::{test_support, LibraryKind};
        let copy = std::fs::read_to_string(&confined).unwrap();
        test_support::install_pack_lock(&orch.config_dir, "kit", &[]);
        test_support::write_pack_item(
            &orch.config_dir,
            "kit",
            LibraryKind::Agent,
            "confined",
            &copy,
        );
    }
    let packed = "cairn://packs/kit/agents/confined";
    let error = set(Some(packed), ThreadEditor::Agent)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("could later become a wider"), "{error}");

    std::fs::remove_file(&confined).unwrap();
    crate::execution::jobs::ensure_job_agent_snapshot(&orch, &job_id)
        .await
        .unwrap_err();
    set(Some("thread"), ThreadEditor::Agent).await.unwrap_err();
    std::fs::write(&confined, "no frontmatter").unwrap();
    crate::execution::jobs::ensure_job_agent_snapshot(&orch, &job_id)
        .await
        .unwrap_err();

    set(None, ThreadEditor::Operator).await.unwrap();
    assert_eq!(reach().await, Some(AgentReach::WIDEST));
    assert_eq!(
        session_job_id(db, &thread.id).await.unwrap(),
        Some(job_id),
        "the definition changes the live session instead of starting another"
    );
}

#[tokio::test]
async fn a_thread_model_edit_is_resolved_through_the_catalog() {
    use crate::models::{Model, ModelSelection};
    let orch = orchestrator().await;
    crate::execution::provider_change::tests::seed_edit_catalog(&orch).await;
    define(&orch, "thread", "");
    let db = &orch.db.local;
    let thread = roadmap(db).await;
    let edit = |backend: &str, model: &str| UpdateThread {
        id: thread.id.clone(),
        name: None,
        jurisdiction: None,
        definition: None,
        status: None,
        model: Some(ModelSelection::new(backend, Model::new(model))),
    };
    let session_model = || async {
        db.query_one(
            format!(
                "SELECT j.model FROM jobs j WHERE j.thread_id = ?1 AND {}",
                crate::threads::SESSION_JOB_SHAPE
            ),
            params![thread.id.clone()],
            |row| row.opt_text(0),
        )
        .await
        .unwrap()
    };

    update_with_lifecycle(&orch, db, edit("claude", "Opus"), ThreadEditor::Agent)
        .await
        .unwrap();
    assert_eq!(session_model().await.as_deref(), Some(Model::OPUS));

    update_with_lifecycle(
        &orch,
        db,
        edit("claude", "inference/Qwen/Qwen3.6-35B-A3B"),
        ThreadEditor::Agent,
    )
    .await
    .unwrap();
    resolve_thread_model(
        &orch,
        db,
        &thread.id,
        None,
        crate::execution::provider_change::tests::QWEN_SLUG,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        update_with_lifecycle(&orch, db, edit("claude", "opus-9"), ThreadEditor::Agent)
            .await
            .is_err()
    );
    assert_eq!(
        session_model().await.as_deref(),
        Some(crate::execution::provider_change::tests::QWEN_LOCAL),
        "a refused edit leaves the session job's model as it was"
    );
}
