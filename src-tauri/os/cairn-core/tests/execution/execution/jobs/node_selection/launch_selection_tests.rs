use std::sync::Arc;

use cairn_core::execution::jobs::node_selection::testing::store_launch_selection;
use cairn_core::execution::jobs::node_selection::{Choice, LaunchSelectionGuard};
use cairn_core::execution::jobs::persistence::load_job;
use cairn_core::execution::model_selection::{
    Requirement, RequirementSource, SelectionRecord, SelectionSubject,
};
use cairn_core::models::{Model, ModelSelection};
use cairn_core_base::storage::LocalDb;

#[tokio::test]
async fn launch_selection_persistence_refuses_intervening_edits() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(dir.path().join("launch-selection.db"))
            .await
            .unwrap(),
    );
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES ('p', 'default', 'P', 'p', '/repo', 1, 1);
         INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot)
            VALUES ('x', 'build', 'p', 'running', 1,
                '{\"agents\":{\"build\":{\"selection\":{\"backend\":\"ollama\",\"model\":\"shared\"}}}}');
         INSERT INTO jobs (id, project_id, execution_id, agent_config_id,
                           status, model, created_at, updated_at)
            VALUES ('j', 'p', 'x', 'build', 'pending', 'shared', 1, 1);
         INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
            VALUES ('s', 'j', 'ollama', 'open', 1, 1, 1);
         UPDATE jobs SET current_session_id = 's' WHERE id = 'j';",
    )
    .await
    .unwrap();
    let record = SelectionRecord {
        allotment: Vec::new(),
        requirement: Requirement {
            effort: None,
            source: RequirementSource::Pinned,
            note: String::new(),
        },
        band: None,
        candidates: Vec::new(),
        task: None,
        chosen: ModelSelection::new("ollama", Model::new("shared")),
        maker: None,
        account: None,
        extras: Default::default(),
        relaxations: Vec::new(),
        provenance: String::new(),
        subject: SelectionSubject::default(),
    };
    let read_guard = || async {
        db.read(|conn| Box::pin(LaunchSelectionGuard::read(conn, "j")))
            .await
            .unwrap()
            .unwrap()
    };
    let edits = [
        (
            "UPDATE executions SET snapshot = json_set(snapshot,
                '$.agents.build.selection.backend', 'claude') WHERE id = 'x'",
            "UPDATE executions SET snapshot = json_set(snapshot,
                '$.agents.build.selection.backend', 'ollama') WHERE id = 'x'",
        ),
        (
            "UPDATE sessions SET backend = 'claude' WHERE id = 's'",
            "UPDATE sessions SET backend = 'ollama' WHERE id = 's'",
        ),
        (
            "UPDATE jobs SET model = 'edited' WHERE id = 'j'",
            "UPDATE jobs SET model = 'shared' WHERE id = 'j'",
        ),
        (
            "UPDATE jobs SET current_session_id = NULL WHERE id = 'j'",
            "UPDATE jobs SET current_session_id = 's' WHERE id = 'j'",
        ),
        (
            "UPDATE jobs SET selection = '{}' WHERE id = 'j'",
            "UPDATE jobs SET selection = NULL WHERE id = 'j'",
        ),
    ];
    for (edit, restore) in edits {
        for choice in [
            Choice::Pinned(record.clone()),
            Choice::Selected(record.clone()),
        ] {
            let job = load_job(db.clone(), "j".into(), "missing fixture job")
                .await
                .unwrap();
            let guard = LaunchSelectionGuard::capture(&db, &job).unwrap();
            db.execute(edit, ()).await.unwrap();
            let edited = read_guard().await;
            assert!(
                store_launch_selection(&db, "j", guard, choice).is_err(),
                "{edit}"
            );
            assert!(read_guard().await == edited, "{edit}");
            db.execute(restore, ()).await.unwrap();
        }
    }
    let guard = read_guard().await;
    store_launch_selection(&db, "j", guard, Choice::Pinned(record.clone())).unwrap();
    let pinned = read_guard().await;
    let stored: SelectionRecord = serde_json::from_str(&pinned.selection.unwrap()).unwrap();
    assert_eq!(stored, record);
    assert_eq!(pinned.model.as_deref(), Some("shared"));
    assert_eq!(pinned.session_backend.as_deref(), Some("ollama"));

    db.execute("UPDATE jobs SET selection = NULL WHERE id = 'j'", ())
        .await
        .unwrap();
    let guard = read_guard().await;
    let mut record = record;
    record.chosen = ModelSelection::new("claude", Model::new("sonnet"));
    store_launch_selection(&db, "j", guard, Choice::Selected(record.clone())).unwrap();
    let selected = read_guard().await;
    let stored: SelectionRecord = serde_json::from_str(&selected.selection.unwrap()).unwrap();
    assert_eq!(stored, record);
    assert_eq!(selected.model.as_deref(), Some("sonnet"));
    assert_eq!(selected.session_backend.as_deref(), Some("claude"));
}
