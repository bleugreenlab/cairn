use super::*;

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
    jj::import_git_with_remote_authority(&env, &store, "main").unwrap();
    assert_eq!(
        jj::default_base_commit(&env, &store, "main")
            .unwrap()
            .as_deref(),
        Some(origin_before.as_str())
    );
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
        assert_eq!(
            jj::default_base_commit(&env, &store, "main")
                .unwrap()
                .as_deref(),
            Some(origin_before.as_str())
        );
        assert!(!repo
            .project
            .path()
            .join(".cairn/recipes/branch-only.yaml")
            .exists());
        assert!(!repo.config.path().join("recipes/branch-only.yaml").exists());
        assert!(git(repo.project.path(), &["status", "--porcelain"]).is_empty());
    };
    let recipe = include_str!("../../../cairn-domain/tests/fixtures/legacy-recipes/report.yaml");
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
    exercise_project_layer(&repo).await;
    exercise_addon_branch(&repo).await;
    exercise_route_branch(&repo).await;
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
    exercise_workspace_library_writes(&repo).await;
    assert_main_untouched();
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn workspace_held_agent_writes_cannot_widen_the_fence_they_cover() {
    use cairn_common::identity::PrincipalRef;
    use cairn_config::library::{test_support, LibraryKind};
    use cairn_core::config::operator_save;
    use cairn_core::models::{CreateAgentConfig, Fence};
    use cairn_core_base::project_config_store::ProjectConfigStore;

    let repo = ChangeTestRepo::try_new()
        .await
        .expect("the integration lane provisions jj");
    let db = &repo.orch.db.local;
    let project_id = db
        .query_opt_text("SELECT id FROM projects WHERE UPPER(key) = 'CHG'", ())
        .await
        .unwrap()
        .unwrap();
    let operator = PrincipalRef::Machine {
        device_id: "agent-fence-fixture".into(),
    };
    let store = ProjectConfigStore::initialize(repo.config.path(), &project_id, &operator).unwrap();
    db.execute(
        "UPDATE projects SET config_source = 'workspace' WHERE id = ?1",
        (project_id.clone(),),
    )
    .await
    .unwrap();
    let sha = || store.snapshot().unwrap().sha().to_string();
    let stored = |path: &str| {
        let bytes = store.snapshot().unwrap().file(path).unwrap();
        bytes.map(|bytes| String::from_utf8(bytes).unwrap())
    };
    let create = |name: &str, fence: Option<&str>| {
        let mut payload = json!({"name": name, "description": "Fixture", "prompt": "Fixture"});
        if let Some(fence) = fence {
            payload["fence"] = json!(fence);
        }
        json!({"changes":[{"target":"cairn://p/chg/agents","mode":"create","payload":payload}]})
    };
    let edit = |id: &str, payload: serde_json::Value| {
        json!({"changes":[{
            "target":format!("cairn://p/chg/agents/{id}"),"mode":"patch","payload":payload
        }]})
    };

    let pack = test_support::pack_root(repo.config.path(), "fence-test");
    test_support::install_pack_lock(repo.config.path(), "fence-test", &[]);
    let states =
        |fence: &str| format!("---\nname: Beneath\ndescription: d\nfence: {fence}\n---\n\np");
    let deny = states("deny");
    let retired_deny =
        "---\nname: Old\ndescription: d\ntier: lg\nfence: deny\n---\n\np".to_string();
    let unreadable = "---\nname: [Old\nfence: deny\n---\n\np".to_string();
    let mut wrong = Vec::new();
    for (layer, root) in [("workspace", repo.config.path()), ("pack", pack.as_path())] {
        for (case, beneath, fence, allowed) in [
            ("ask over deny", Some(&deny), Some("ask"), false),
            ("unstated over deny", Some(&deny), None, false),
            ("allow over deny", Some(&deny), Some("allow"), false),
            (
                "ask over retired deny",
                Some(&retired_deny),
                Some("ask"),
                false,
            ),
            ("ask over unreadable", Some(&unreadable), Some("ask"), false),
            ("unstated over unreadable", Some(&unreadable), None, false),
            ("allow over ask", Some(&states("ask")), Some("allow"), false),
            ("allow over nothing", None, Some("allow"), false),
            ("deny over deny", Some(&deny), Some("deny"), true),
            (
                "deny over unreadable",
                Some(&unreadable),
                Some("deny"),
                true,
            ),
            ("ask over ask", Some(&states("ask")), Some("ask"), true),
            (
                "allow over allow",
                Some(&states("allow")),
                Some("allow"),
                true,
            ),
            ("unstated over nothing", None, None, true),
        ] {
            let name = format!("{layer} {case}");
            let id = name.replace(' ', "-");
            if let Some(beneath) = beneath {
                test_support::write_item(root, LibraryKind::Agent, &id, beneath);
            }
            let before = sha();
            let report = repo.change_raw(create(&name, fence)).await;
            let created = stored(&format!("agents/{id}.md")).is_some();
            let refused = report.contains(Fence::WIDENING_REFUSAL) && sha() == before;
            if created != allowed || refused == allowed {
                wrong.push(format!("{name}: {report}"));
            }
        }
    }

    let operator_create = |id: &str, fence: Fence| {
        repo.orch.create_agent_config(
            CreateAgentConfig {
                id: id.into(),
                read_only: false,
                name: id.into(),
                description: "Fixture".into(),
                prompt: "Fixture".into(),
                models: Vec::new(),
                workspace_id: None,
                project_id: Some(project_id.clone()),
                skills: None,
                fence: Some(fence),
                sandbox: None,
                on_escape: None,
                icon: None,
            },
            Some(&operator),
        )
    };
    operator_create("Audit", Fence::Deny).unwrap();
    let before = sha();
    let beside = repo.change_raw(create("audit", Some("ask"))).await;
    if sha() != before || !beside.contains("case-aliasing") {
        wrong.push(format!("audit beside Audit: {beside}"));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    let widened = repo
        .change_raw(edit("Audit", json!({"fence": "ask"})))
        .await;
    assert!(widened.contains(Fence::WIDENING_REFUSAL), "{widened}");
    assert_eq!(sha(), before);

    test_support::write_item(repo.config.path(), LibraryKind::Agent, "Cased", &deny);
    test_support::write_item(&pack, LibraryKind::Agent, "cased", &states("ask"));
    let before = sha();
    let widened = repo
        .change_raw(edit("cased", json!({"fence": "ask"})))
        .await;
    assert!(widened.contains(Fence::WIDENING_REFUSAL), "{widened}");
    assert_eq!(sha(), before);
    let inherited = repo
        .change_report(edit("cased", json!({"description": "Edited"})))
        .await;
    assert_successful_change(&inherited, 1);
    let inherited = stored("agents/cased.md").unwrap();
    assert!(inherited.contains("fence: deny"), "{inherited}");

    let first = repo.change_report(create("Kept Ask", Some("ask"))).await;
    assert_successful_change(&first, 1);
    test_support::write_item(repo.config.path(), LibraryKind::Agent, "kept-ask", &deny);
    let unrelated = repo
        .change_report(edit("kept-ask", json!({"description": "Edited"})))
        .await;
    assert_successful_change(&unrelated, 1);
    assert!(stored("agents/kept-ask.md").unwrap().contains("Edited"));
    let before = sha();
    let widened = repo
        .change_raw(edit("kept-ask", json!({"fence": "allow"})))
        .await;
    assert!(widened.contains(Fence::WIDENING_REFUSAL), "{widened}");
    assert_eq!(sha(), before);

    test_support::write_item(repo.config.path(), LibraryKind::Agent, "verified", &deny);
    let unverified = operator_create("verified", Fence::Ask).unwrap_err();
    assert!(Fence::is_widening_refusal(&unverified), "{unverified}");
    let (_, observed) =
        operator_save::inspect_agent_fence(async { operator_create("verified", Fence::Ask) }).await;
    let widening = observed.unwrap().unwrap();
    operator_save::with_verified_agent_fence(widening, async {
        operator_create("verified", Fence::Ask)
    })
    .await
    .unwrap();
    assert!(stored("agents/verified.md").is_some());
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

async fn exercise_project_layer(repo: &ChangeTestRepo) {
    use cairn_config::library::{test_support, LibraryKind};
    let packed = "---\nname: Layered\ndescription: Packed agent\n---\n\nPacked prompt";
    let pack = test_support::pack_root(repo.config.path(), "binary-test");
    let pack_file = test_support::write_item(&pack, LibraryKind::Agent, "layered", packed);
    let path = ".cairn/agents/layered.md";
    let workspace_file = repo.config.path().join("agents/layered.md");

    let patched = repo
        .change_report(json!({"changes":[{
            "target":"cairn://agents/layered","mode":"patch",
            "payload":{"icon":"star","layer":"project"}
        }]}))
        .await;
    assert_successful_change(&patched, 1);
    let written = repo.read(path);
    assert!(written.contains("Packed prompt"), "{written}");
    assert!(written.contains("star"), "{written}");
    assert!(!workspace_file.exists());
    assert_eq!(std::fs::read_to_string(&pack_file).unwrap(), packed);

    let contradiction = json!({"preview":true,"changes":[{
        "target":"cairn://p/chg/agents/layered","mode":"patch",
        "payload":{"icon":"moon","layer":"workspace"}
    }]});
    record_branch_write_call(&repo.orch.db.local, "layer-preview", &contradiction).await;
    let refused = repo
        .change_report_as_tool_use("layer-preview", contradiction)
        .await;
    assert_eq!(failure_count(&refused), 1, "{refused}");
    assert!(
        refused.to_string().contains("contradicts this address"),
        "{refused}"
    );

    let delete = json!({"changes":[{
        "target":"cairn://agents/layered","mode":"delete","payload":{"layer":"project"}
    }]});
    assert_successful_change(&repo.change_report(delete.clone()).await, 1);
    assert!(!repo.logical_exists(path));
    let missing = repo.change_raw(delete).await;
    assert!(missing.contains("not found"), "{missing}");
    assert_eq!(std::fs::read_to_string(&pack_file).unwrap(), packed);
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

async fn exercise_workspace_library_writes(repo: &ChangeTestRepo) {
    use cairn_common::identity::PrincipalRef;
    use cairn_core_base::project_config_store::ProjectConfigStore;
    let project_id = repo
        .orch
        .db
        .local
        .query_opt_text("SELECT id FROM projects WHERE UPPER(key) = 'CHG'", ())
        .await
        .unwrap()
        .unwrap();
    let creator = PrincipalRef::Machine {
        device_id: "workspace-library-fixture".into(),
    };
    let store = ProjectConfigStore::initialize(repo.config.path(), &project_id, &creator).unwrap();
    repo.orch
        .db
        .local
        .execute(
            "UPDATE projects SET config_source = 'workspace' WHERE id = ?1",
            (project_id.clone(),),
        )
        .await
        .unwrap();
    let before = store.snapshot().unwrap().sha().to_string();
    let code_before = repo.branch_head();
    let recipe = include_str!("../../../cairn-domain/tests/fixtures/legacy-recipes/report.yaml");
    let payload = json!({"changes":[
        {"target":"cairn://p/chg/recipes", "mode":"create", "payload":{"id":"workspace-only","content":recipe}},
        {"target":"cairn://p/chg/recipes/workspace-only", "mode":"patch", "payload":{"old_string":"\nname: Report\n","new_string":"\nname: Workspace report\n"}},
        {"target":"cairn://p/chg/skills/binary-skill", "mode":"patch", "payload":{"description":"Stored inherited skill"}}
    ], "commit_msg":"Workspace library atomic group"});
    let mut preview_payload = payload.clone();
    preview_payload["preview"] = json!(true);
    record_branch_write_call(&repo.orch.db.local, "workspace-preview", &preview_payload).await;
    let preview = repo
        .change_report_as_tool_use("workspace-preview", preview_payload)
        .await;
    assert_successful_change(&preview, 3);
    assert_eq!(store.snapshot().unwrap().sha(), before);
    assert_eq!(repo.branch_head(), code_before);
    persist_preview_result(repo, "workspace-preview", &preview).await;
    let applied = repo
        .change_report(json!({"changes":[{"target":preview["apply_uri"],"mode":"apply"}]}))
        .await;
    assert_successful_change(&applied, 3);
    let snapshot = store.snapshot().unwrap();
    assert_ne!(snapshot.sha(), before);
    for item in applied["applied"].as_array().unwrap() {
        assert_eq!(item["data"]["configSource"], "workspace");
        assert_eq!(item["data"]["storeCommit"], snapshot.sha());
    }
    assert!(String::from_utf8(
        snapshot
            .file("recipes/workspace-only.yaml")
            .unwrap()
            .unwrap()
    )
    .unwrap()
    .contains("name: Workspace report"));
    assert!(snapshot
        .file("skills/binary-skill/SKILL.md")
        .unwrap()
        .is_some());
    assert!(snapshot
        .file("skills/binary-skill/.meta.json")
        .unwrap()
        .is_some());
    assert_eq!(
        snapshot
            .file("skills/binary-skill/assets/image.bin")
            .unwrap()
            .unwrap(),
        [0, 0xff, 0x80, b'\n', 0x42]
    );
    let git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(snapshot.repo_path())
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    };
    assert_eq!(git(&["rev-parse", &format!("{}^", snapshot.sha())]), before);
    let home =
        cairn_core_base::run_context::lookup_home_uri_by_run_id(&repo.orch.db.local, "run-change")
            .await
            .unwrap();
    let author = PrincipalRef::Agent {
        node: home,
        run_id: Some("run-change".into()),
    };
    let principal_trailer = format!(
        "Cairn-Principal: {}",
        serde_json::to_string(&author).unwrap()
    );
    assert!(git(&["show", "-s", "--format=%B", snapshot.sha()]).contains(&principal_trailer));
    assert_eq!(
        git(&["show", "-s", "--format=%an", snapshot.sha()]),
        "Cairn agent"
    );
    assert_eq!(repo.branch_head(), code_before);
    assert!(!repo.logical_exists(".cairn/recipes/workspace-only.yaml"));
    assert!(!repo
        .project
        .path()
        .join(".cairn/recipes/workspace-only.yaml")
        .exists());
    assert!(!repo
        .project
        .path()
        .join(".cairn/skills/binary-skill")
        .exists());

    let planted = repo.project.path().join(".cairn/recipes/global-only.yaml");
    std::fs::create_dir_all(planted.parent().unwrap()).unwrap();
    std::fs::write(&planted, "planted checkout bytes").unwrap();
    let global = repo.config.path().join("recipes/global-only.yaml");
    std::fs::create_dir_all(global.parent().unwrap()).unwrap();
    std::fs::write(&global, recipe).unwrap();
    let global_patch = repo
        .change_report(json!({"changes":[{
            "target":"cairn://recipes/global-only", "mode":"patch",
            "payload":{"old_string":"\nname: Report\n","new_string":"\nname: Global patched\n"}
        }]}))
        .await;
    assert_successful_change(&global_patch, 1);
    assert!(std::fs::read_to_string(&global)
        .unwrap()
        .contains("name: Global patched"));
    assert_eq!(
        std::fs::read_to_string(&planted).unwrap(),
        "planted checkout bytes"
    );
    assert_eq!(store.snapshot().unwrap().sha(), snapshot.sha());
    std::fs::remove_file(planted).unwrap();

    let interleaved = repo.change_report(json!({"changes":[
        {"target":"cairn://p/chg/recipes/workspace-only","mode":"patch","payload":{"old_string":"name: Workspace report","new_string":"name: A"}},
        {"target":"cairn://p/chg","mode":"patch","payload":{"name":"Must not run"}},
        {"target":"cairn://p/chg/recipes/workspace-only","mode":"patch","payload":{"old_string":"name: A","new_string":"name: B"}}
    ], "atomic":true})).await;
    assert!(
        interleaved["applied"].as_array().unwrap().is_empty(),
        "{interleaved}"
    );
    assert_eq!(failure_count(&interleaved), 3, "{interleaved}");
    assert!(
        interleaved["failures"]
            .as_array()
            .unwrap()
            .iter()
            .any(|failure| failure["index"] == 1
                && failure["error"]
                    .as_str()
                    .is_some_and(|error| error.contains("between project library items"))),
        "{interleaved}"
    );
    assert_eq!(store.snapshot().unwrap().sha(), snapshot.sha());

    let refused = json!({"preview":true,"changes":[
        {"target":"cairn://p/chg/recipes/workspace-only","mode":"patch","payload":{"old_string":"name: Workspace report","new_string":"name: Mixed"}},
        {"target":"cairn://p/chg/recipes/workspace-only","mode":"patch","payload":{"old_string":"name: Mixed","new_string":"name: Refused","zzqx":1}}
    ]});
    record_branch_write_call(&repo.orch.db.local, "refused-preview", &refused).await;
    let refused_preview = repo
        .change_report_as_tool_use("refused-preview", refused)
        .await;
    persist_preview_result(repo, "refused-preview", &refused_preview).await;
    assert!(refused_preview["apply_uri"].is_null(), "{refused_preview}");
    assert_eq!(
        refused_preview["failures"][0]["index"], 1,
        "{refused_preview}"
    );
    assert_eq!(store.snapshot().unwrap().sha(), snapshot.sha());

    let mixed = json!({"preview":true,"changes":[
        {"target":"cairn://p/chg/recipes/workspace-only","mode":"patch","payload":{"old_string":"name: Workspace report","new_string":"name: Mixed","replace_all":"true"}}
    ]});
    record_branch_write_call(&repo.orch.db.local, "mixed-preview", &mixed).await;
    let mixed_preview = repo.change_report_as_tool_use("mixed-preview", mixed).await;
    assert_successful_change(&mixed_preview, 1);
    assert_eq!(store.snapshot().unwrap().sha(), snapshot.sha());
    persist_preview_result(repo, "mixed-preview", &mixed_preview).await;
    let mixed_applied = repo
        .change_report(json!({"changes":[{"target":mixed_preview["apply_uri"],"mode":"apply"}]}))
        .await;
    assert_successful_change(&mixed_applied, 1);
    let after_mixed = store.snapshot().unwrap();
    assert_ne!(after_mixed.sha(), snapshot.sha());
    let mixed_recipe = String::from_utf8(
        after_mixed
            .file("recipes/workspace-only.yaml")
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(mixed_recipe.contains("name: Mixed"), "{mixed_recipe}");
    assert!(!mixed_recipe.contains("name: Refused"), "{mixed_recipe}");

    let deleted = repo
        .change_report(
            json!({"changes":[{"target":"cairn://p/chg/skills/binary-skill","mode":"delete"}]}),
        )
        .await;
    assert_successful_change(&deleted, 1);
    let after_delete = store.snapshot().unwrap();
    assert!(!after_delete
        .files()
        .keys()
        .any(|path| path.starts_with("skills/binary-skill/")));
    assert_eq!(repo.branch_head(), code_before);

    let created = repo
        .orch
        .create_skill_config(
            cairn_core::models::CreateSkillConfig {
                id: Some("generic-created".into()),
                name: "Generic created".into(),
                description: "Staged editor create".into(),
                prompt: "Original".into(),
                allowed_tools: None,
                workspace_id: None,
                project_id: Some(project_id.clone()),
            },
            Some(&author),
        )
        .unwrap();
    assert_eq!(created.project_id.as_deref(), Some(project_id.as_str()));
    let after_create = store.snapshot().unwrap();
    assert_ne!(after_create.sha(), after_delete.sha());
    assert!(after_create
        .file("skills/generic-created/SKILL.md")
        .unwrap()
        .is_some());
    repo.orch
        .copy_skill_config(
            "binary-skill",
            None,
            "generic-binary",
            Some(&project_id),
            None,
            Some(&author),
        )
        .unwrap();
    let after_copy = store.snapshot().unwrap();
    assert_eq!(
        after_copy
            .file("skills/generic-binary/assets/image.bin")
            .unwrap()
            .unwrap(),
        [0, 0xff, 0x80, b'\n', 0x42]
    );
    let updated = repo
        .orch
        .update_skill_config(
            "generic-binary",
            cairn_core::models::UpdateSkillConfig {
                prompt: Some("Updated through staged editor".into()),
                ..Default::default()
            },
            Some(&project_id),
            None,
            Some(&author),
        )
        .unwrap();
    assert_eq!(updated.prompt, "Updated through staged editor");
    let after_update = store.snapshot().unwrap();
    assert_ne!(after_update.sha(), after_copy.sha());
    assert_eq!(
        after_update
            .file("skills/generic-binary/assets/image.bin")
            .unwrap()
            .unwrap(),
        [0, 0xff, 0x80, b'\n', 0x42]
    );
    repo.orch
        .delete_skill_config("generic-binary", Some(&project_id), None, Some(&author))
        .unwrap();
    repo.orch
        .delete_skill_config("generic-created", Some(&project_id), None, Some(&author))
        .unwrap();
    let after_generic_delete = store.snapshot().unwrap();
    assert!(!after_generic_delete
        .files()
        .keys()
        .any(|path| path.starts_with("skills/generic-")));
    assert!(!repo
        .project
        .path()
        .join(".cairn/skills/generic-binary")
        .exists());
    assert!(!repo
        .project
        .path()
        .join(".cairn/skills/generic-created")
        .exists());
    assert_eq!(repo.branch_head(), code_before);
}

async fn exercise_route_branch(repo: &ChangeTestRepo) {
    let team = include_str!("../../../../packs/core/addons/team.md");
    let reader = "---\nname: Reader\ndescription: Reads only\nreadOnly: true\n---\n\nRead.";
    let agent = include_str!("../../../../packs/core/agents/agent.md");
    for (path, content) in [
        ("addons/team.md", team),
        ("agents/agent.md", agent),
        ("agents/reader.md", reader),
    ] {
        let path = repo.config.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    let definitions = repo
        .change_report(json!({"changes": [
            {"target": "cairn://p/chg/addons", "mode": "create",
                "payload": {"id": "team", "content": team}},
            {"target": "cairn://p/chg/addons", "mode": "create",
                "payload": {"id": "project-notes",
                    "content": "---\nname: Project notes\n---\n\nProject notes."}},
            {"target": "cairn://p/chg/agents", "mode": "create",
                "payload": {"name": "Project Builder", "description": "Builds here", "prompt": "Build."}}
        ]}))
        .await;
    assert_successful_change(&definitions, 3);
    assert!(repo.logical_exists(".cairn/agents/project-builder.md"));

    for (name, execution, refusal) in [
        (
            "project-team",
            json!({"agent": "reader", "addons": ["team"]}),
            None,
        ),
        (
            "project-only",
            json!({"agent": "project-builder", "addons": ["project-notes"]}),
            None,
        ),
        (
            "reader-alone",
            json!({"agent": "reader", "addons": []}),
            Some("read-only"),
        ),
        (
            "missing-addon",
            json!({"agent": "project-builder", "addons": ["absent"]}),
            Some("absent"),
        ),
    ] {
        let report = repo
            .change_report(json!({"changes": [{
                "target": "cairn://p/chg/routes", "mode": "create",
                "payload": {"definition": {
                    "name": name, "description": "File mentions.", "enabled": true,
                    "nodes": [
                        {"id": "mention", "type": "trigger", "when": {"fact": "github_comment"}},
                        {"id": "work", "type": "sink",
                            "sink": {"kind": "issue", "labels": ["github"], "execution": execution}}
                    ],
                    "edges": [{"from": "mention", "to": "work"}]
                }}
            }]}))
            .await;
        if let Some(expected) = refusal {
            assert!(report.to_string().contains(expected), "{name}: {report}");
        } else {
            assert_successful_change(&report, 1);
        }
        assert_eq!(
            repo.logical_exists(&format!(".cairn/routes/{name}.yaml")),
            refusal.is_none(),
            "{name}: {report}"
        );
    }
}

async fn exercise_addon_branch(repo: &ChangeTestRepo) {
    let collection = "cairn://p/chg/addons";
    let item = "cairn://p/chg/addons/branch-addon";
    let path = ".cairn/addons/Branch-Addon.md";
    let content = "---\nname: Branch package\n---\n\nBranch-only body.";
    let created = repo.change_report(json!({"changes": [{
        "target": collection, "mode": "create", "payload": {"id": "Branch-Addon", "content": content}
    }]})).await;
    assert_successful_change(&created, 1);
    assert_eq!(repo.read(path), content);
    assert!(!repo.project.path().join(path).exists());

    let patched_content = content.replace("Branch-only body.", "Patched branch body.");
    let patched = repo
        .change_report(json!({"changes": [{
            "target": item, "mode": "patch", "payload": {"content": patched_content}
        }]}))
        .await;
    assert_successful_change(&patched, 1);
    assert_eq!(repo.read(path), patched_content);

    let head = repo.branch_head();
    let rejected = repo
        .change_report(json!({"changes": [{
            "target": item, "mode": "patch",
            "payload": {"content": "---\nname: Invalid\ntools: []\n---\n\nShould not commit."}
        }]}))
        .await;
    assert!(rejected.to_string().contains("unknown field"), "{rejected}");
    assert_eq!(repo.branch_head(), head);

    let deleted = repo
        .change_report(json!({"changes": [{"target": item, "mode": "delete"}]}))
        .await;
    assert_successful_change(&deleted, 1);
    assert_ne!(repo.branch_head(), head);
    assert!(!repo.project.path().join(path).exists());
}
