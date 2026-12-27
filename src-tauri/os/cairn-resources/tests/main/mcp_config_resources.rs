use crate::common;

use std::sync::Arc;

use crate::callback_fixtures::change_resource as change;
use crate::callback_fixtures::read_resource as read;
use crate::common::config_dir;
use crate::common::orchestrator;
use crate::common::project_resource_fixture;
use crate::common::register_project_library;
use crate::common::resource_orchestrator_fixture;
use crate::common::trust_project_library;
use crate::common::untrusted_refusal;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use serde_json::json;

const RECIPE_YAML: &str = "cairnVersion: 1\nname: Deploy Flow\ndescription: A deploy recipe\ntrigger: issue\ncontext: issue\n\nnodes:\n  - id: trigger-1\n    type: trigger\n    name: Trigger\n    position: 0@0\n\nedges: []\n";

const RECIPE_YAML_V2: &str = "cairnVersion: 1\nname: Deploy Flow\ndescription: An UPDATED deploy recipe\ntrigger: issue\ncontext: issue\n\nnodes:\n  - id: trigger-1\n    type: trigger\n    name: Trigger\n    position: 0@0\n\nedges: []\n";

async fn action_id_by_name(db: &LocalDb, name: &str) -> Option<String> {
    let name = name.to_string();
    db.read(|conn| {
        let name = name.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id FROM action_configs WHERE name = ?1",
                    params![name.as_str()],
                )
                .await?;
            rows.next().await?.map(|r| r.text(0)).transpose()
        })
    })
    .await
    .ok()
    .flatten()
}

#[tokio::test]
async fn recipe_workspace_create_read_patch_delete_roundtrip() {
    let (temp, db) = common::migrated_db().await;
    let orch = orchestrator(&temp, Arc::new(db));
    let cfg = config_dir(&temp);

    let created = change(
        &orch,
        json!([{ "target": "cairn://recipes", "mode": "create", "payload": { "content": RECIPE_YAML } }]),
    )
    .await;
    assert!(created.contains("\"applied\""), "create: {created}");
    let file = cfg.join("recipes/deploy-flow.yaml");
    assert!(file.exists(), "recipe file should exist: {created}");

    let item = read(&orch, "cairn://recipes/deploy-flow").await;
    assert!(item.contains("Deploy Flow"), "read: {item}");

    let patched = change(
        &orch,
        json!([{ "target": "cairn://recipes/deploy-flow", "mode": "patch", "payload": { "content": RECIPE_YAML_V2 } }]),
    )
    .await;
    assert!(patched.contains("\"applied\""), "patch: {patched}");
    let body = std::fs::read_to_string(&file).unwrap();
    assert!(body.contains("An UPDATED deploy recipe"), "body: {body}");

    let deleted = change(
        &orch,
        json!([{ "target": "cairn://recipes/deploy-flow", "mode": "delete" }]),
    )
    .await;
    assert!(deleted.contains("\"applied\""), "delete: {deleted}");
    assert!(!file.exists(), "recipe file should be gone");
}

#[tokio::test]
async fn recipe_create_rejects_malformed_yaml() {
    let (temp, db) = common::migrated_db().await;
    let orch = orchestrator(&temp, Arc::new(db));

    let bad = change(
        &orch,
        json!([{ "target": "cairn://recipes", "mode": "create", "payload": { "content": "cairnVersion: 1\nname: Broken\n" } }]),
    )
    .await;
    assert!(!bad.contains("\"applied\":[{"), "should not apply: {bad}");
}

#[tokio::test]
async fn recipe_project_scope_roundtrip_and_guard() {
    let (temp, _db, orch, repo) = project_resource_fixture("proj").await;
    trust_project_library(&orch, "project-proj").await;

    let created = change(
        &orch,
        json!([{ "target": "cairn://p/proj/recipes", "mode": "create", "payload": { "content": RECIPE_YAML } }]),
    )
    .await;
    assert!(created.contains("\"applied\""), "create: {created}");
    let file = repo.join(".cairn/recipes/deploy-flow.yaml");
    assert!(file.exists(), "project recipe file should exist");

    let item = read(&orch, "cairn://p/proj/recipes/deploy-flow").await;
    assert!(item.contains("A deploy recipe"), "read: {item}");

    change(
        &orch,
        json!([{ "target": "cairn://recipes", "mode": "create", "payload": { "content": RECIPE_YAML, "id": "ws-only" } }]),
    )
    .await;
    change(
        &orch,
        json!([{ "target": "cairn://p/proj/recipes/ws-only", "mode": "delete" }]),
    )
    .await;
    assert!(
        config_dir(&temp).join("recipes/ws-only.yaml").exists(),
        "workspace recipe untouched"
    );
}

#[tokio::test]
async fn recipe_project_scope_create_while_untrusted_says_not_in_force() {
    let (_temp, _db, orch, repo) = project_resource_fixture("proj").await;
    register_project_library(&orch).await;

    let created = change(
        &orch,
        json!([{ "target": "cairn://p/proj/recipes", "mode": "create", "payload": { "content": RECIPE_YAML } }]),
    )
    .await;
    assert!(created.contains("\"applied\""), "create: {created}");
    let file = repo.join(".cairn/recipes/deploy-flow.yaml");
    assert!(file.exists(), "the untrusted create still writes");

    let item = read(&orch, "cairn://p/proj/recipes/deploy-flow").await;
    assert!(
        item.contains(&untrusted_refusal(
            "recipe",
            "deploy-flow",
            "proj",
            ".cairn/recipes/deploy-flow.yaml"
        )),
        "read: {item}"
    );
    assert!(
        !item.contains("A deploy recipe"),
        "read shows no content: {item}"
    );

    let patched = change(
        &orch,
        json!([{ "target": "cairn://p/proj/recipes/deploy-flow", "mode": "patch", "payload": { "content": RECIPE_YAML_V2 } }]),
    )
    .await;
    assert!(patched.contains("\"applied\""), "patch: {patched}");
    let body = std::fs::read_to_string(&file).unwrap();
    assert!(body.contains("An UPDATED deploy recipe"), "body: {body}");
}

#[tokio::test]
async fn agent_workspace_create_read_patch_delete_roundtrip() {
    let (temp, db) = common::migrated_db().await;
    let orch = orchestrator(&temp, Arc::new(db));
    let cfg = config_dir(&temp);

    let created = change(
        &orch,
        json!([{
            "target": "cairn://agents",
            "mode": "create",
            "payload": {
                "name": "Deploy Helper",
                "description": "Helps with deploys",
                "prompt": "# Deploy\n\nDo the thing.",
                "models": ["md"]
            }
        }]),
    )
    .await;
    assert!(created.contains("\"applied\""), "create: {created}");
    let file = cfg.join("agents/deploy-helper.md");
    assert!(file.exists(), "agent file should exist: {created}");
    let written = std::fs::read_to_string(&file).unwrap();
    assert!(
        written.contains("models:") && written.contains("md"),
        "allotment: {written}"
    );

    let item = read(&orch, "cairn://agents/deploy-helper").await;
    assert!(item.contains("Helps with deploys"), "read: {item}");

    let patched = change(
        &orch,
        json!([{ "target": "cairn://agents/deploy-helper", "mode": "patch", "payload": { "prompt": "# Deploy\n\nDo it carefully." } }]),
    )
    .await;
    assert!(patched.contains("\"applied\""), "patch: {patched}");
    let body = std::fs::read_to_string(&file).unwrap();
    assert!(body.contains("Do it carefully."), "body: {body}");

    let deleted = change(
        &orch,
        json!([{ "target": "cairn://agents/deploy-helper", "mode": "delete" }]),
    )
    .await;
    assert!(deleted.contains("\"applied\""), "delete: {deleted}");
    assert!(!file.exists(), "agent file should be gone");
}

#[tokio::test]
async fn agent_pack_delete_records_the_removal_in_the_pack_lock() {
    use cairn_config::library::{test_support, LibraryKind};
    use cairn_config::pack::{lock::read_lock, PackItemKind};

    let (temp, db) = common::migrated_db().await;
    let orch = orchestrator(&temp, Arc::new(db));
    let cfg = config_dir(&temp);
    test_support::install_pack_lock(&cfg, "core", &[]);
    let body = "---\nname: Packed\ndescription: Shipped by a pack\n---\n\nPacked prompt.";
    let shipped = test_support::write_pack_item(&cfg, "core", LibraryKind::Agent, "packed", body);

    let item = read(&orch, "cairn://agents/packed").await;
    assert!(item.contains("Shipped by a pack"), "read: {item}");

    let deleted = change(
        &orch,
        json!([{ "target": "cairn://agents/packed", "mode": "delete" }]),
    )
    .await;
    assert!(
        deleted.contains("Removed agent 'packed' from pack core"),
        "delete: {deleted}"
    );
    let lock = read_lock(&cfg, "core").unwrap();
    assert!(lock.is_removed(PackItemKind::Agent, "packed"));
    assert!(lock.item(PackItemKind::Agent, "packed").is_none());
    assert_eq!(std::fs::read_to_string(&shipped).unwrap(), body);

    let item = read(&orch, "cairn://agents/packed").await;
    assert!(!item.contains("Shipped by a pack"), "read: {item}");
}

#[tokio::test]
async fn addon_resources_edit_layers_and_pin_packs_without_writing_the_body() {
    use cairn_config::library::{test_support, LibraryKind};

    let (temp, db) = common::migrated_db().await;
    let orch = orchestrator(&temp, Arc::new(db));
    let cfg = config_dir(&temp);
    test_support::install_pack_lock(&cfg, "core", &[]);
    let source = "---\nname: Shipped extra\nmodels: [md]\ndelegate: {agent: agent, models: [md]}\n---\n\nPacked addon body.";
    let packed = test_support::write_pack_item(&cfg, "core", LibraryKind::Addon, "extra", source);
    let item = "cairn://addons/extra";

    let collection = read(&orch, "cairn://addons").await;
    assert!(
        collection.contains("cairn://packs/core/addons/extra"),
        "{collection}"
    );
    let qualified = read(&orch, "cairn://packs/core/addons/extra").await;
    assert!(qualified.contains("Packed addon body."), "{qualified}");

    let pins = change(
        &orch,
        json!([{
            "target": item, "mode": "patch", "payload": {"models": ["sm"], "delegateModels": ["lg"]}
        }]),
    )
    .await;
    assert!(pins.contains("Updated model pins"), "{pins}");
    let reset = change(
        &orch,
        json!([{
            "target": item, "mode": "patch", "payload": {"models": null}
        }]),
    )
    .await;
    assert!(reset.contains("Updated model pins"), "{reset}");
    let after = read(&orch, item).await;
    assert!(after.contains("Model pins: delegate"), "{after}");
    assert!(after.contains("Packed addon body."), "{after}");
    assert_eq!(std::fs::read_to_string(packed).unwrap(), source);

    let created = change(&orch, json!([{
        "target": "cairn://addons", "mode": "create",
        "payload": {"id": "extra", "content": "---\nname: Workspace Extra\n---\n\nWorkspace body."}
    }])).await;
    assert!(created.contains("Created addon"), "{created}");
    let after = read(&orch, item).await;
    assert!(after.contains("Workspace body."), "{after}");
    assert!(after.contains("core"), "{after}");

    let updated = change(
        &orch,
        json!([{
            "target": item, "mode": "patch",
            "payload": {"content": "---\nname: Workspace Extra\n---\n\nEdited body."}
        }]),
    )
    .await;
    assert!(updated.contains("Updated addon"), "{updated}");
    let after = read(&orch, item).await;
    assert!(after.contains("Edited body."), "{after}");

    let deleted = change(&orch, json!([{"target": item, "mode": "delete"}])).await;
    assert!(deleted.contains("Deleted addon"), "{deleted}");
    let after = read(&orch, item).await;
    assert!(after.contains("Packed addon body."), "{after}");
    assert!(!cfg.join("addons/extra.md").exists());

    let removed = change(&orch, json!([{"target": item, "mode": "delete"}])).await;
    assert!(removed.contains("Removed addon"), "{removed}");
    let after = read(&orch, item).await;
    assert!(!after.contains("Packed addon body."), "{after}");
}

const COLON_DESCRIPTION: &str = "Owns one issue from plan to merge: plans, reviews";

#[tokio::test]
async fn agent_patch_preserves_a_description_with_colon_space() {
    use cairn_config::agent_markdown::parse_agent_markdown;
    use cairn_config::models::Fence;

    let (temp, db) = common::migrated_db().await;
    let orch = orchestrator(&temp, Arc::new(db));
    let agents = config_dir(&temp).join("agents");
    std::fs::create_dir_all(&agents).unwrap();
    let file = agents.join("owner.md");
    std::fs::write(
        &file,
        format!("---\nname: Owner\ndescription: '{COLON_DESCRIPTION}'\n---\n\nOwn it."),
    )
    .unwrap();

    let patched = change(
        &orch,
        json!([{ "target": "cairn://agents/owner", "mode": "patch", "payload": { "fence": "deny" } }]),
    )
    .await;
    assert!(patched.contains("\"applied\""), "patch: {patched}");
    let reloaded = parse_agent_markdown(&std::fs::read_to_string(&file).unwrap()).unwrap();
    assert_eq!(reloaded.description, COLON_DESCRIPTION);
    assert_eq!(reloaded.fence, Some(Fence::Deny));

    let created = change(
        &orch,
        json!([{
            "target": "cairn://agents",
            "mode": "create",
            "payload": { "name": "Co Owner", "description": COLON_DESCRIPTION, "prompt": "Share it." }
        }]),
    )
    .await;
    assert!(created.contains("\"applied\""), "create: {created}");
    let created_file = std::fs::read_to_string(agents.join("co-owner.md")).unwrap();
    let reloaded = parse_agent_markdown(&created_file).unwrap();
    assert_eq!(reloaded.description, COLON_DESCRIPTION, "{created_file}");
}

#[tokio::test]
async fn agent_project_scope_does_not_bleed_into_workspace() {
    let (temp, _db, orch, _repo) = project_resource_fixture("proj").await;
    let cfg = config_dir(&temp);

    change(
        &orch,
        json!([{
            "target": "cairn://agents",
            "mode": "create",
            "payload": { "name": "Shared", "description": "ws", "prompt": "p" }
        }]),
    )
    .await;

    change(
        &orch,
        json!([{ "target": "cairn://p/proj/agents/shared", "mode": "patch", "payload": { "description": "hijacked" } }]),
    )
    .await;
    let body = std::fs::read_to_string(cfg.join("agents/shared.md")).unwrap();
    assert!(body.contains("ws"), "workspace agent untouched: {body}");
}

#[tokio::test]
async fn agent_project_scope_create_read_roundtrip() {
    let (_temp, _db, orch, repo) = project_resource_fixture("proj").await;
    trust_project_library(&orch, "project-proj").await;

    let created = change(
        &orch,
        json!([{
            "target": "cairn://p/proj/agents",
            "mode": "create",
            "payload": { "name": "Builder Helper", "description": "proj", "prompt": "p" }
        }]),
    )
    .await;
    assert!(created.contains("\"applied\""), "create: {created}");
    assert!(
        repo.join(".cairn/agents/builder-helper.md").exists(),
        "project agent file"
    );
    assert!(!created.contains("Not in force"), "create: {created}");

    let item = read(&orch, "cairn://p/proj/agents/builder-helper").await;
    assert!(item.contains("Origin: @"), "read: {item}");

    let reworded = change(
        &orch,
        json!([{ "target": "cairn://p/proj/agents/builder-helper", "mode": "patch", "payload": { "prompt": "p, carefully" } }]),
    )
    .await;
    assert!(reworded.contains("\"applied\""), "reword: {reworded}");
    assert!(!reworded.contains("Not in force"), "reword: {reworded}");

    let widened = change(
        &orch,
        json!([{ "target": "cairn://p/proj/agents/builder-helper", "mode": "patch", "payload": { "models": ["md", "lg"] } }]),
    )
    .await;
    assert!(widened.contains("\"applied\""), "widen: {widened}");
    assert!(!widened.contains("Not in force"), "widen: {widened}");
    let item = read(&orch, "cairn://p/proj/agents/builder-helper").await;
    assert!(item.contains("- models: [md, lg]"), "read: {item}");
}

#[tokio::test]
async fn agent_project_scope_create_while_untrusted_says_not_in_force() {
    let (_temp, _db, orch, repo) = project_resource_fixture("proj").await;
    register_project_library(&orch).await;
    let refusal = untrusted_refusal(
        "agent",
        "builder-helper",
        "proj",
        ".cairn/agents/builder-helper.md",
    );

    let created = change(
        &orch,
        json!([{
            "target": "cairn://p/proj/agents",
            "mode": "create",
            "payload": { "name": "Builder Helper", "description": "proj", "prompt": "Untrusted helper prompt" }
        }]),
    )
    .await;
    assert!(created.contains("\"applied\""), "create: {created}");
    let file = repo.join(".cairn/agents/builder-helper.md");
    assert!(file.exists(), "the untrusted create still writes");

    let item = read(&orch, "cairn://p/proj/agents/builder-helper").await;
    assert!(item.contains(&refusal), "read: {item}");
    assert!(
        !item.contains("Untrusted helper prompt"),
        "read shows no content: {item}"
    );

    let patched = change(
        &orch,
        json!([{ "target": "cairn://p/proj/agents/builder-helper", "mode": "patch", "payload": { "description": "patched while untrusted" } }]),
    )
    .await;
    assert!(patched.contains("\"applied\""), "patch: {patched}");
    let body = std::fs::read_to_string(&file).unwrap();
    assert!(body.contains("patched while untrusted"), "body: {body}");
}

#[tokio::test]
async fn a_project_definition_that_no_longer_parses_can_be_deleted_at_its_address() {
    use cairn_config::library::{test_support, LibraryKind};

    let (temp, _db, orch, repo) = project_resource_fixture("proj").await;
    trust_project_library(&orch, "project-proj").await;
    let project = test_support::project_root(&repo);
    test_support::write_item(
        &config_dir(&temp),
        LibraryKind::Agent,
        "extra",
        "---\nname: Workspace extra\ndescription: beneath\n---\n\np",
    );
    for (kind, body) in [
        (
            LibraryKind::Agent,
            "---\nname: Old\ndescription: d\ntier: lg\n---\n\np",
        ),
        (LibraryKind::Recipe, "name: ["),
        (LibraryKind::Skill, "no frontmatter"),
    ] {
        let broken = test_support::write_item(&project, kind, "extra", body);
        let deleted = change(
            &orch,
            json!([{ "target": format!("cairn://p/proj/{}/extra", kind.dir()), "mode": "delete" }]),
        )
        .await;
        assert!(deleted.contains("Deleted"), "{kind}: {deleted}");
        assert!(!broken.exists(), "{kind}");
    }
    let item = read(&orch, "cairn://agents/extra").await;
    assert!(item.contains("beneath"), "{item}");
}

#[tokio::test]
async fn a_bare_delete_removes_a_definition_of_any_kind_that_no_longer_parses() {
    use cairn_config::library::{test_support, LibraryKind};
    use cairn_config::pack::{lock::read_lock, PackItemKind};

    let (temp, db) = common::migrated_db().await;
    let orch = orchestrator(&temp, Arc::new(db));
    let cfg = config_dir(&temp);
    test_support::install_pack_lock(&cfg, "core", &[]);
    for kind in [
        LibraryKind::Recipe,
        LibraryKind::Skill,
        LibraryKind::Route,
        LibraryKind::Response,
    ] {
        let broken = test_support::write_item(&cfg, kind, "extra", "name: [");
        let deleted = change(
            &orch,
            json!([{ "target": format!("cairn://{}/extra", kind.dir()), "mode": "delete" }]),
        )
        .await;
        assert!(deleted.contains("Deleted"), "{kind}: {deleted}");
        assert!(!broken.exists(), "{kind}");
    }

    test_support::write_pack_item(&cfg, "core", LibraryKind::Addon, "extra", "name: [");
    let removed = change(
        &orch,
        json!([{ "target": "cairn://addons/extra", "mode": "delete" }]),
    )
    .await;
    assert!(removed.contains("Removed addon"), "{removed}");
    assert!(read_lock(&cfg, "core")
        .unwrap()
        .is_removed(PackItemKind::Addon, "extra"));
}

#[tokio::test]
async fn action_workspace_create_read_patch_delete_roundtrip() {
    let (_temp, db, orch) = resource_orchestrator_fixture().await;

    let created = change(
        &orch,
        json!([{
            "target": "cairn://actions",
            "mode": "create",
            "payload": { "name": "Make PR", "description": "opens a PR", "commandTemplate": "gh pr create --title {{title:string}}" }
        }]),
    )
    .await;
    assert!(created.contains("\"applied\""), "create: {created}");

    let id = action_id_by_name(&db, "Make PR").await.expect("action id");
    let uri = format!("cairn://actions/{id}");

    let item = read(&orch, &uri).await;
    assert!(item.contains("opens a PR"), "read: {item}");
    assert!(item.contains("gh pr create"), "template: {item}");

    let collection = read(&orch, "cairn://actions").await;
    assert!(collection.contains("Make PR"), "collection: {collection}");

    let patched = change(
        &orch,
        json!([{ "target": &uri, "mode": "patch", "payload": { "description": "opens a pull request" } }]),
    )
    .await;
    assert!(patched.contains("\"applied\""), "patch: {patched}");
    let item2 = read(&orch, &uri).await;
    assert!(item2.contains("opens a pull request"), "read2: {item2}");

    let deleted = change(&orch, json!([{ "target": &uri, "mode": "delete" }])).await;
    assert!(deleted.contains("\"applied\""), "delete: {deleted}");
}

#[tokio::test]
async fn action_project_scope_roundtrip_and_guard() {
    let (_temp, db, orch, _repo) = project_resource_fixture("proj").await;

    let created = change(
        &orch,
        json!([{
            "target": "cairn://p/proj/actions",
            "mode": "create",
            "payload": { "name": "Proj Action", "commandTemplate": "echo {{msg:string}}" }
        }]),
    )
    .await;
    assert!(created.contains("\"applied\""), "create: {created}");
    action_id_by_name(&db, "Proj Action")
        .await
        .expect("action id");
}
