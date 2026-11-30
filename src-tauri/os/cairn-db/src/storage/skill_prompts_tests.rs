use super::*;

async fn private_db(name: &str) -> (tempfile::TempDir, LocalDb) {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join(format!("{name}.db")))
        .await
        .unwrap();
    (temp, db)
}

fn snapshot_text(skills: &[(&str, &str)]) -> String {
    let skills: serde_json::Map<String, Json> = skills
        .iter()
        .map(|(id, prompt)| {
            (
                id.to_string(),
                serde_json::json!({
                    "id": id, "name": id, "description": "", "prompt": prompt, "allowedTools": null
                }),
            )
        })
        .collect();
    serde_json::json!({"recipe": {"id": "r", "nodes": []}, "agents": {}, "skills": skills, "createdAt": 1})
        .to_string()
}

async fn insert(db: &LocalDb, id: &str, snapshot: &str) {
    db.execute(
        "INSERT INTO executions(id, recipe_id, status, started_at, snapshot) VALUES (?1, 'r', 'complete', 1, ?2)",
        (id.to_string(), snapshot.to_string()),
    )
    .await
    .unwrap();
}

async fn stored(db: &LocalDb, id: &str) -> String {
    db.query_one(
        "SELECT snapshot FROM executions WHERE id = ?1",
        (id.to_string(),),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

/// The walk brings snapshots written with inline prompts to the shared form
/// and stores each distinct text once; it resumes from its recorded cursor,
/// leaves a snapshot with nothing to share (or that is not JSON) as it was,
/// and inlining a shared snapshot gives back the value that was stored.
#[tokio::test]
async fn the_walk_shares_every_prompt_once_and_inlining_restores_the_snapshot() {
    let (_temp, db) = private_db("walk").await;
    let testing = format!("# Testing\nrun the suite\n{}", "step\n".repeat(400));
    let ui = format!("# UI\n{}", "render it\n".repeat(400));
    let full = snapshot_text(&[("testing", &testing), ("ui", &ui)]);
    let bare = snapshot_text(&[]);
    for (id, text) in [
        ("e1", full.as_str()),
        ("e2", bare.as_str()),
        ("e3", "{broken"),
        ("e4", full.as_str()),
    ] {
        insert(&db, id, text).await;
    }

    let (first, cursor) = share_page(&db, 0).await.unwrap();
    assert_eq!(
        (first.rows_read, first.rewritten, first.contended),
        (4, 2, 0)
    );
    assert!(first.done, "{first:?}");
    assert_eq!(sharing_state(&db).await.unwrap(), (cursor, false));
    assert_eq!(first.bytes_before, 2 * full.len() as u64);
    assert!(first.bytes_after < first.bytes_before);

    let prompts: i64 = db
        .query_one("SELECT COUNT(*) FROM snapshot_skill_prompts", (), |row| {
            row.i64(0)
        })
        .await
        .unwrap();
    assert_eq!(prompts, 2, "one row per distinct text, not per copy");
    assert_eq!(stored(&db, "e2").await, bare);
    assert_eq!(stored(&db, "e3").await, "{broken");

    let shared = stored(&db, "e1").await;
    assert!(!shared.contains("run the suite"), "{shared}");
    let ui_skill: cairn_domain::SkillSnapshot = serde_json::from_value(
        serde_json::from_str::<Json>(&shared).unwrap()["skills"]["ui"].clone(),
    )
    .unwrap();
    assert_eq!(
        ui_skill.prompt,
        SkillPrompt::Shared {
            prompt_sha256: prompt_sha256(&ui)
        }
    );

    let restored = inline_snapshot_text(&db, &shared).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Json>(&restored).unwrap(),
        serde_json::from_str::<Json>(&full).unwrap(),
        "the same value at the same address"
    );

    let (again, _) = share_page(&db, cursor).await.unwrap();
    assert_eq!(
        (again.rows_read, again.done),
        (0, true),
        "resumed past the walked rows"
    );
}

/// A writer's share stores a new text once and replaces every inline prompt
/// with its reference; inlining puts the text back.
#[tokio::test]
async fn a_writer_shares_its_snapshot_and_inlining_reverses_it() {
    use cairn_domain::{RecipeSnapshot, RecipeTrigger, SkillSnapshot, TriggerContext, TriggerType};

    let (_temp, db) = private_db("writer").await;
    let skill = SkillSnapshot {
        id: "testing".into(),
        name: "Testing".into(),
        description: String::new(),
        prompt: SkillPrompt::inline("# Testing"),
        allowed_tools: None,
    };
    let mut snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "r".into(),
            name: "r".into(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: vec![],
            edges: vec![],
        },
        Default::default(),
        [("testing".to_string(), skill)].into_iter().collect(),
        TriggerContext {
            issue_id: None,
            project_id: "p".into(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    let original = snapshot.skills["testing"].prompt.clone();

    share_skill_prompts(&db, &mut snapshot).await.unwrap();
    share_skill_prompts(&db, &mut snapshot).await.unwrap();
    assert_eq!(
        snapshot.skills["testing"].prompt,
        SkillPrompt::Shared {
            prompt_sha256: prompt_sha256("# Testing")
        }
    );
    inline_skill_prompts(&db, &mut snapshot).await.unwrap();
    assert_eq!(snapshot.skills["testing"].prompt, original);
}
