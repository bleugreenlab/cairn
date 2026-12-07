use super::*;

// One store fixture covers the resource/transaction seam: serializers alone
// cannot prove that publication leaves main and the primary checkout untouched.
#[tokio::test]
#[serial_test::serial(jj)]
async fn project_recipe_writes_are_branch_transactions_and_threads_cannot_publish() {
    let repo = ChangeTestRepo::try_new()
        .await
        .expect("the integration lane provisions jj");
    let git = |path: &Path, args: &[&str]| {
        let output = std::process::Command::new("git")
            .args(args)
            .current_dir(path)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    git(repo.project.path(), &["push", "origin", "main"]);
    let main_before = git(repo.project.path(), &["rev-parse", "main"]);
    let origin_before = git(repo._origin.path(), &["rev-parse", "main"]);
    let store = jj::project_store_dir(repo.config.path(), repo.project.path());
    let env = jj::environment(&repo.jj_bin, repo.config.path());
    let store_main_before = jj::bookmark_commit(&env, &store, "main").unwrap();
    assert_eq!(store_main_before, main_before);
    assert_eq!(main_before, origin_before);
    let assert_main_untouched = || {
        assert_eq!(
            git(repo.project.path(), &["rev-parse", "main"]),
            main_before
        );
        assert_eq!(
            git(repo._origin.path(), &["rev-parse", "main"]),
            origin_before
        );
        assert_eq!(
            jj::bookmark_commit(&env, &store, "main").unwrap(),
            store_main_before
        );
        assert!(!repo
            .project
            .path()
            .join(".cairn/recipes/branch-only.yaml")
            .exists());
        assert!(!repo.config.path().join("recipes/branch-only.yaml").exists());
        assert!(git(repo.project.path(), &["status", "--porcelain"]).is_empty());
    };
    let recipe = include_str!("../../../../packs/core/recipes/report.yaml");
    let create = json!({
        "changes": [{"target":"cairn://p/chg/recipes", "mode":"create",
            "payload":{"id":"branch-only", "content":recipe}}]
    });
    let head_before = repo.branch_head();
    let created = repo.change_report(create.clone()).await;
    assert_successful_change(&created, 1);
    let created_head = repo.branch_head();
    assert_ne!(created_head, head_before, "{created}");
    assert_eq!(created["commit"]["sha"], created_head);
    assert_eq!(created["commit"]["branch"], "agent/CHG-1-builder-0");
    let path = ".cairn/recipes/branch-only.yaml";
    let branch_recipe = repo.read(path);
    assert!(
        cairn_core::models::RecipeFile::from_yaml(&branch_recipe)
            .unwrap()
            .validate()
            .valid
    );
    assert_main_untouched();

    // The new recipe exists only in the logical branch tree, not in either
    // checkout. A patch must therefore read the branch version to succeed.
    let patched = repo
        .change_report(json!({
            "changes":[
                {"target":format!("file:{path}"),"mode":"replace",
                    "payload":{"content":branch_recipe.replacen("\nname: Report\n", "\nname: Intermediate\n", 1)}},
                {"target":"cairn://p/chg/recipes/branch-only","mode":"patch",
                    "payload":{"old_string":"name: Intermediate","new_string":"name: Branch report"}}
            ],
            "commit_msg":"patch branch-only recipe"
        }))
        .await;
    assert_successful_change(&patched, 2);
    let patched_head = repo.branch_head();
    assert_ne!(patched_head, created_head);
    assert_eq!(
        cairn_core::models::RecipeFile::from_yaml(&repo.read(path))
            .unwrap()
            .name,
        "Branch report"
    );
    assert_main_untouched();

    exercise_skill_bytes(&repo).await;
    assert_main_untouched();
    let patched_head = repo.branch_head();
    let ledger_before = count_rows(
        &repo.orch.db.local,
        "SELECT COUNT(*) FROM file_changes WHERE job_id = 'job-change'",
    )
    .await;
    for (id, content, valid) in [
        ("preview-valid", recipe, true),
        ("preview-yaml", "name: [unterminated", false),
        (
            "preview-invalid",
            "cairnVersion: 1\nname: Invalid\ntrigger: manual\nnodes: []\nedges: []\n",
            false,
        ),
    ] {
        let payload = json!({
            "changes":[{"target":"cairn://p/chg/recipes","mode":"create",
                "payload":{"id":id,"content":content}}],
            "preview":true
        });
        record_branch_write_call(&repo.orch.db.local, id, &payload).await;
        let report = repo.change_report_as_tool_use(id, payload).await;
        if valid {
            assert_successful_change(&report, 1);
        } else {
            assert_eq!(failure_count(&report), 1, "{report}");
            assert!(report["applied"].as_array().unwrap().is_empty(), "{report}");
        }
        assert_eq!(repo.branch_head(), patched_head, "{report}");
        assert!(!repo.logical_exists(&format!(".cairn/recipes/{id}.yaml")));
        assert!(!repo
            .project
            .path()
            .join(format!(".cairn/recipes/{id}.yaml"))
            .exists());
        assert!(!repo
            .config
            .path()
            .join(format!("recipes/{id}.yaml"))
            .exists());
        assert_main_untouched();
    }
    assert_eq!(
        count_rows(
            &repo.orch.db.local,
            "SELECT COUNT(*) FROM file_changes WHERE job_id = 'job-change'"
        )
        .await,
        ledger_before
    );

    repo.become_a_thread().await;
    repo.orch
        .db
        .local
        .execute("UPDATE jobs SET branch = NULL WHERE id = 'job-change'", ())
        .await
        .unwrap();
    let mut refused_create = create;
    refused_create["changes"][0]["payload"]["id"] = json!("thread-only");
    let mut thread_preview = refused_create.clone();
    thread_preview["preview"] = json!(true);
    record_branch_write_call(&repo.orch.db.local, "thread-preview", &thread_preview).await;
    let previewed = repo
        .change_report_as_tool_use("thread-preview", thread_preview)
        .await;
    assert_successful_change(&previewed, 1);
    assert_eq!(repo.branch_head(), patched_head);
    let refused = repo.change_raw(refused_create).await;
    assert!(refused.contains("child issue"), "{refused}");
    assert!(refused.contains("workspace"), "{refused}");
    assert!(refused.contains("preview"), "{refused}");
    // Early policy refusals may be prose instead of a structured change report.
    if let Ok(report) = serde_json::from_str::<serde_json::Value>(&refused) {
        assert_eq!(failure_count(&report), 1, "{report}");
        assert!(report["applied"].as_array().unwrap().is_empty(), "{report}");
    }
    assert_eq!(repo.branch_head(), patched_head, "{refused}");
    assert!(!repo.logical_exists(".cairn/recipes/thread-only.yaml"));
    assert!(!repo.config.path().join("recipes/thread-only.yaml").exists());
    assert!(!repo
        .project
        .path()
        .join(".cairn/recipes/thread-only.yaml")
        .exists());
    assert_main_untouched();
}

async fn exercise_skill_bytes(repo: &ChangeTestRepo) {
    let prompts = [
        ("exact-tail", "No trailing newline"),
        ("exact-newline", "Trailing newline\n"),
    ];
    let created = repo
        .change_report(json!({"changes":prompts.iter().map(|(name,prompt)| json!({
        "target":"cairn://p/chg/skills","mode":"create",
        "payload":{"name":name,"description":"Original","prompt":prompt}
    })).collect::<Vec<_>>()}))
        .await;
    assert_successful_change(&created, 2);
    for (name, prompt) in prompts {
        let markdown = repo.read(&format!(".cairn/skills/{name}/SKILL.md"));
        let (_, body) = markdown
            .split_once("\n---\n\n")
            .expect("skill frontmatter separator");
        assert_eq!(body.as_bytes(), prompt.as_bytes());
    }
    let patched = repo
        .change_report(json!({"changes":prompts.iter().map(|(name,prompt)| json!({
        "target":format!("cairn://p/chg/skills/{name}"),"mode":"patch",
        "payload":{"description":"Updated metadata","prompt":prompt}
    })).collect::<Vec<_>>()}))
        .await;
    assert_successful_change(&patched, 2);
    for (name, prompt) in prompts {
        let markdown = repo.read(&format!(".cairn/skills/{name}/SKILL.md"));
        let (_, body) = markdown
            .split_once("\n---\n\n")
            .expect("skill frontmatter separator");
        assert_eq!(body.as_bytes(), prompt.as_bytes());
        assert!(!repo
            .project
            .path()
            .join(format!(".cairn/skills/{name}"))
            .exists());
    }

    use cairn_config::library::{test_support, LibraryKind};
    let pack = test_support::pack_root(repo.config.path(), "binary-test");
    let skill = test_support::write_item(
        &pack,
        LibraryKind::Skill,
        "binary-skill",
        "---\nname: binary-skill\ndescription: Packed skill\n---\n\nPacked prompt",
    );
    let asset = skill.parent().unwrap().join("assets/image.bin");
    std::fs::create_dir_all(asset.parent().unwrap()).unwrap();
    let binary = [0, 0xff, 0x80, b'\n', 0x42];
    std::fs::write(&asset, binary).unwrap();
    test_support::install_pack_lock(repo.config.path(), "binary-test", &[]);
    let override_payload = json!({"changes":[{
        "target":"cairn://p/chg/skills/binary-skill","mode":"patch",
        "payload":{"description":"Project override"}
    }]});
    let before = repo.branch_head();
    let mut preview_payload = override_payload.clone();
    preview_payload["preview"] = json!(true);
    record_branch_write_call(&repo.orch.db.local, "binary-preview", &preview_payload).await;
    let preview = repo
        .change_report_as_tool_use("binary-preview", preview_payload)
        .await;
    assert_successful_change(&preview, 1);
    assert_eq!(repo.branch_head(), before);
    assert!(!repo.logical_exists(".cairn/skills/binary-skill/assets/image.bin"));

    persist_preview_result(repo, "binary-preview", &preview).await;
    let apply = json!({"changes":[{"target":preview["apply_uri"],"mode":"apply"}]});
    std::fs::write(&asset, [0, 0xfe, 0x80, b'\n', 0x42]).unwrap();
    let stale = repo.change_raw(apply).await;
    assert!(stale.contains("stale"), "{stale}");
    assert_eq!(repo.branch_head(), before);
    assert!(!repo.logical_exists(".cairn/skills/binary-skill/assets/image.bin"));
    std::fs::write(&asset, binary).unwrap();
    let mut fresh_payload = override_payload;
    fresh_payload["preview"] = json!(true);
    record_branch_write_call(&repo.orch.db.local, "binary-fresh", &fresh_payload).await;
    let fresh = repo
        .change_report_as_tool_use("binary-fresh", fresh_payload)
        .await;
    assert_successful_change(&fresh, 1);
    persist_preview_result(repo, "binary-fresh", &fresh).await;
    let copied = repo
        .change_report(json!({"changes":[{
            "target":fresh["apply_uri"],"mode":"apply"
        }]}))
        .await;
    assert_successful_change(&copied, 1);

    let shorthand = json!({"preview":true,"changes":[{
        "target":"cairn:@/skills/binary-skill","mode":"patch",
        "payload":{"description":"Shorthand metadata"}
    }]});
    record_branch_write_call(&repo.orch.db.local, "shorthand-preview", &shorthand).await;
    let shorthand_preview = repo
        .change_report_as_tool_use("shorthand-preview", shorthand)
        .await;
    assert_successful_change(&shorthand_preview, 1);
    persist_preview_result(repo, "shorthand-preview", &shorthand_preview).await;
    let applied = repo
        .change_report(json!({"changes":[{
            "target":shorthand_preview["apply_uri"],"mode":"apply"
        }]}))
        .await;
    assert_successful_change(&applied, 1);
    let env = jj::environment(&repo.jj_bin, repo.config.path());
    assert_eq!(
        jj::file_show(
            &env,
            repo.dir.path(),
            "agent/CHG-1-builder-0",
            ".cairn/skills/binary-skill/assets/image.bin"
        )
        .unwrap(),
        binary
    );
    assert_eq!(std::fs::read(&asset).unwrap(), binary);
    let deleted = repo
        .change_report(json!({"changes":[{
            "target":"cairn://p/chg/skills/binary-skill","mode":"delete"
        }]}))
        .await;
    assert_successful_change(&deleted, 1);
    assert!(!repo.logical_exists(".cairn/skills/binary-skill/SKILL.md"));
    assert!(!repo.logical_exists(".cairn/skills/binary-skill/assets/image.bin"));
    assert_eq!(std::fs::read(&asset).unwrap(), binary);
    assert!(!repo
        .project
        .path()
        .join(".cairn/skills/binary-skill")
        .exists());
}

async fn persist_preview_result(repo: &ChangeTestRepo, id: &str, report: &serde_json::Value) {
    repo.orch
        .db
        .local
        .execute(
            "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at)
         VALUES (?1,'run-change','session-change',(SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = 'run-change'),1,'tool_result',?2,1)",
            params![
                format!("result-{id}"),
                json!({"toolUseId":id,"toolResult":report.to_string()}).to_string()
            ],
        )
        .await
        .unwrap();
}

async fn record_branch_write_call(db: &LocalDb, tool_use_id: &str, payload: &serde_json::Value) {
    let data = json!({
        "eventType": "assistant",
        "sessionId": "session-change",
        "toolUses": [{"id": tool_use_id, "name": "mcp__cairn__write", "input": payload}],
        "isError": false
    })
    .to_string();
    db.execute(
        "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at, turn_id)
         VALUES (?1, 'run-change', 'session-change', (SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = 'run-change'), 1, 'assistant', ?2, 1, 'turn-change')",
        params![format!("event-{tool_use_id}"), data],
    ).await.unwrap();
}
