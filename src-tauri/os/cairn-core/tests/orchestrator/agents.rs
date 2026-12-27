use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use std::sync::Arc;

async fn build_orch(config_dir: std::path::PathBuf) -> Orchestrator {
    let local =
        LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("orch.db"))
            .await
            .unwrap();
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let db = Arc::new(DbState::new(Arc::new(local), search));
    let services = Arc::new(TestServicesBuilder::new().build());
    OrchestratorBuilder::new(
        db,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

#[tokio::test]
async fn invalid_agent_file_surfaces_through_list_path() {
    let config_dir = tempfile::tempdir().unwrap();
    let agents_dir = config_dir.path().join("agents");
    std::fs::create_dir_all(&agents_dir).unwrap();
    std::fs::write(
        agents_dir.join("good.md"),
        "---\nname: Good\ndescription: ok\ntools: Read\n---\n\nprompt",
    )
    .unwrap();
    std::fs::write(agents_dir.join("broken.md"), "no frontmatter here").unwrap();

    let orch = build_orch(config_dir.path().to_path_buf()).await;

    let valid = orch.list_agent_configs(None, None).unwrap();
    assert_eq!(valid.len(), 1, "only the valid agent should list");
    assert_eq!(valid[0].id, "good");

    let invalid = orch.list_invalid_configs(None, None, None).unwrap();
    assert_eq!(invalid.len(), 1, "the broken agent must surface as invalid");
    assert_eq!(invalid[0].id, "broken");
    assert_eq!(invalid[0].entity_type, "agent");
    assert!(invalid[0].project_id.is_none());
    assert!(
        !invalid[0].error.is_empty(),
        "invalid entry must carry the parse error"
    );
}

#[tokio::test]
async fn the_library_deletes_definitions_that_no_longer_parse() {
    use cairn_config::library::{test_support, LibraryKind, LibraryRoots};

    let config_dir = tempfile::tempdir().unwrap();
    let root = config_dir.path();
    test_support::install_pack_lock(root, "core", &[]);
    test_support::write_pack_item(
        root,
        "core",
        LibraryKind::Agent,
        "extra",
        "---\nname: Packed\ndescription: d\n---\n\np",
    );
    let write = |kind, body| test_support::write_item(root, kind, "extra", body);
    let retired = "---\nname: Old\ndescription: d\ntier: lg\n---\n\np";
    let orch = build_orch(root.to_path_buf()).await;

    let agent = write(LibraryKind::Agent, retired);
    test_support::write_pack_item(root, "core", LibraryKind::Agent, "packed", retired);
    let origins: Vec<_> = orch
        .list_invalid_configs(None, None, Some("agent"))
        .unwrap()
        .into_iter()
        .map(|invalid| (invalid.id, invalid.origin.label()))
        .collect();
    assert_eq!(
        origins,
        [
            ("extra".to_string(), "~".to_string()),
            ("packed".to_string(), "pack:core".to_string())
        ]
    );
    orch.delete_agent_config("extra", None, None, None).unwrap();
    assert!(!agent.exists());
    let stale = orch.delete_agent_config("extra", None, None, None);
    assert!(stale.unwrap_err().contains("not found in the workspace"));
    let roots = LibraryRoots::workspace(root);
    assert_eq!(
        cairn_config::agents::resolve_agent(&roots, "extra")
            .unwrap()
            .item
            .name,
        "Packed"
    );

    let recipe = write(LibraryKind::Recipe, "name: [");
    orch.delete_recipe("extra", None, None, None).unwrap();
    assert!(!recipe.exists());

    let skill = write(LibraryKind::Skill, "no frontmatter");
    orch.delete_skill_config("extra", None, None, None).unwrap();
    assert!(!skill.exists());

    let workflow = write(LibraryKind::Workflow, "name: [");
    orch.delete_workflow_config("extra", None, None, None)
        .unwrap();
    assert!(!workflow.exists());
}

#[tokio::test]
async fn ui_created_agent_lists_without_invalid() {
    use cairn_core::models::CreateAgentConfig;

    let config_dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(config_dir.path().join("agents")).unwrap();
    let orch = build_orch(config_dir.path().to_path_buf()).await;

    orch.create_agent_config(
        CreateAgentConfig {
            id: "my-agent".to_string(),
            read_only: true,
            name: "My Agent".to_string(),
            description: "desc".to_string(),
            prompt: "prompt".to_string(),
            models: vec![cairn_config::allotment::AllotmentEntry::Pool("xl".into())],
            workspace_id: Some("default".to_string()),
            project_id: None,
            skills: None,
            fence: None,
            on_escape: None,
            sandbox: None,
            icon: None,
        },
        None,
    )
    .unwrap();

    let valid = orch.list_agent_configs(None, None).unwrap();
    assert_eq!(valid.len(), 1);
    assert_eq!(valid[0].id, "my-agent");
    assert!(valid[0].read_only);
    assert_eq!(
        valid[0].classification,
        cairn_domain::AgentClassification::Custom
    );
    let updated = orch
        .update_agent_config(
            "my-agent",
            cairn_core::models::UpdateAgentConfig {
                read_only: Some(false),
                ..Default::default()
            },
            None,
            None,
            None,
        )
        .unwrap();
    assert!(!updated.read_only);
    assert!(
        !orch
            .get_agent_config("my-agent", None)
            .unwrap()
            .unwrap()
            .read_only
    );

    let invalid = orch.list_invalid_configs(None, None, None).unwrap();
    assert!(invalid.is_empty(), "UI-created agent must not be invalid");
}

fn editor_pin_update(
    agent: &cairn_core::models::AgentConfig,
    models: &str,
    icon: Option<&str>,
) -> cairn_core::models::UpdateAgentConfig {
    cairn_core::models::UpdateAgentConfig {
        read_only: None,
        name: Some(agent.name.clone()),
        description: Some(agent.description.trim().to_string()),
        prompt: Some(agent.prompt.trim().to_string()),
        models: Some(vec![
            cairn_config::allotment::AllotmentEntry::parse(models).unwrap()
        ]),
        skills: None,
        workspace_id: Some(Some("default".to_string())),
        project_id: Some(None),
        fence: Some(Some(agent.fence.unwrap_or_default())),
        icon: Some(icon.map(str::to_string)),
    }
}

fn named(agent: &cairn_core::models::AgentConfig) -> Vec<String> {
    agent.models.iter().map(ToString::to_string).collect()
}

#[tokio::test]
async fn a_pinned_allotment_keeps_a_shipped_agent_updating_in_place() {
    use cairn_core::internal::workspace::bundle::sync_workspace_packs;
    use cairn_core_base::services::{RealFileSystem, RealGitClient};

    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("home");
    let resources = temp.path().join("resources");
    let core = resources.join("packs/core");
    let ship = |prompt: &str| {
        std::fs::create_dir_all(core.join("agents")).unwrap();
        std::fs::write(
            core.join("cairn-pack.yaml"),
            "id: core\nname: Core\nversion: 1.0.0\ndefault: true\n",
        )
        .unwrap();
        std::fs::write(
                core.join("agents/build.md"),
                format!(
                    "---\nname: Build\nbundles: [coding]\ndescription: Implements features and fixes\ntools: mcp__cairn__read, mcp__cairn__write, mcp__cairn__run\nmodels: [lg]\n---\n\n{prompt}\n"
                ),
            )
            .unwrap();
    };
    let sync = || {
        sync_workspace_packs(&RealGitClient, &RealFileSystem, &resources, &home, "1.0.0").unwrap()
    };
    let file = || std::fs::read_to_string(home.join("packs/core/agents/build.md")).unwrap();

    ship("# Implementation Mode\n\nPrompt v1.");
    sync();
    let shipped_v1 = file();
    let orch = build_orch(home.clone()).await;

    let build = orch.get_agent_config("build", None).unwrap().unwrap();
    orch.update_agent_config(
        "build",
        editor_pin_update(&build, "claude/opus", Some("hammer")),
        None,
        Some("default"),
        None,
    )
    .unwrap();

    assert_eq!(file(), shipped_v1, "a pin must not touch the pack's file");
    assert!(
        !home.join("agents/build.md").exists(),
        "nor create a definition"
    );
    let pinned = orch.get_agent_config("build", None).unwrap().unwrap();
    assert_eq!(named(&pinned), ["claude/opus"]);
    assert_eq!(pinned.icon.as_deref(), Some("hammer"));

    ship("# Implementation Mode\n\nPrompt v2.");
    sync();
    let updated = orch.get_agent_config("build", None).unwrap().unwrap();
    assert!(
        updated.prompt.contains("Prompt v2."),
        "the pack update lands"
    );
    assert_eq!(named(&updated), ["claude/opus"]);

    let mut edit = editor_pin_update(&updated, "claude/opus", Some("hammer"));
    edit.prompt = Some("My own prompt.".to_string());
    orch.update_agent_config("build", edit, None, Some("default"), None)
        .unwrap_err();
    assert!(file().contains("Prompt v2."));

    orch.update_agent_config(
        "build",
        editor_pin_update(&updated, "lg", None),
        None,
        Some("default"),
        None,
    )
    .unwrap();
    let unpinned = orch.get_agent_config("build", None).unwrap().unwrap();
    assert_eq!(named(&unpinned), ["lg"]);
    assert!(cairn_config::agent_pins::load_pins(&home)
        .get("build")
        .is_none());

    let mut edit = editor_pin_update(&unpinned, "lg", None);
    edit.prompt = Some("My own prompt.".to_string());
    let mine = orch
        .update_agent_config_in_layer(
            "build",
            edit,
            None,
            Some("default"),
            Some("workspace"),
            None,
        )
        .unwrap();
    assert!(mine.prompt.contains("My own prompt."));
    assert!(std::fs::read_to_string(home.join("agents/build.md"))
        .unwrap()
        .contains("My own prompt."));
    assert!(
        file().contains("Prompt v2."),
        "the pack's file is untouched"
    );
    let resolved = orch.get_agent_config("build", None).unwrap().unwrap();
    assert!(resolved.prompt.contains("My own prompt."));

    orch.update_agent_config_in_layer(
        "build",
        editor_pin_update(&resolved, "lg", None),
        None,
        Some("default"),
        Some("workspace"),
        None,
    )
    .unwrap_err();
}

#[tokio::test]
async fn disabled_inherited_agent_drops_from_context_and_returns_on_enable() {
    let config_dir = tempfile::tempdir().unwrap();
    let agents_dir = config_dir.path().join("agents");
    std::fs::create_dir_all(&agents_dir).unwrap();
    std::fs::write(
        agents_dir.join("planner.md"),
        "---\nname: Planner\ndescription: plans\ntools: Read\n---\n\nprompt",
    )
    .unwrap();

    let orch = build_orch(config_dir.path().to_path_buf()).await;

    let project_dir = tempfile::tempdir().unwrap();
    let repo_path = project_dir.path().to_string_lossy().to_string();
    orch.db
            .local
            .write(|conn| {
                let repo_path = repo_path.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
                         VALUES ('p1', 'default', 'Proj', 'proj', ?1, 1, 1, 0)",
                        (repo_path.as_str(),),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

    assert!(orch
        .list_agents_for_context("p1")
        .unwrap()
        .iter()
        .any(|a| a.id == "planner"));

    let package_ref = cairn_core::config::contextual_packages::ContextualPackageRef {
        kind: cairn_core::config::contextual_packages::ContextualPackageKind::Agent,
        id: "planner".to_string(),
    };
    let source = cairn_core::config::project_source::ProjectConfigSource::InTree {
        checkout: project_dir.path(),
    };
    let mut settings =
        cairn_core::config::project_settings::load_project_settings_read_only(&source);
    settings
        .contextual_packages
        .get_or_insert_default()
        .disable(package_ref.clone());
    cairn_core::config::project_settings::save_project_settings(&source, &settings).unwrap();
    assert!(!orch
        .list_agents_for_context("p1")
        .unwrap()
        .iter()
        .any(|a| a.id == "planner"));

    let mut settings =
        cairn_core::config::project_settings::load_project_settings_read_only(&source);
    settings
        .contextual_packages
        .get_or_insert_default()
        .remove_disabled(&package_ref);
    cairn_core::config::project_settings::save_project_settings(&source, &settings).unwrap();
    assert!(orch
        .list_agents_for_context("p1")
        .unwrap()
        .iter()
        .any(|a| a.id == "planner"));
}
