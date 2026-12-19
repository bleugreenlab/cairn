use std::path::Path;

use crate::callback_fixtures::change_resource as change;
use crate::callback_fixtures::read_resource as read;
use crate::common::config_dir;
use crate::common::project_resource_fixture;
use crate::common::register_project_library;
use crate::common::resource_orchestrator_fixture;
use crate::common::trust_project_library;
use crate::common::untrusted_refusal;
use serde_json::json;

fn write_workspace_skill(config_dir: &Path, id: &str, description: &str, body: &str) {
    let dir = config_dir.join("skills").join(id);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("SKILL.md"),
        format!("---\nname: {id}\ndescription: {description}\n---\n\n{body}\n"),
    )
    .unwrap();
}

#[tokio::test]
async fn reads_skill_collection_root_and_subpaths() {
    let (temp, _db, orch) = resource_orchestrator_fixture().await;
    let cfg = config_dir(&temp);

    write_workspace_skill(&cfg, "testing", "Test patterns", "Run the tests.");
    let refs = cfg.join("skills/testing/references");
    std::fs::create_dir_all(&refs).unwrap();
    std::fs::write(refs.join("a.md"), "reference body").unwrap();

    let collection = read(&orch, "cairn://skills").await;
    assert!(collection.contains("cairn://skills/testing"));

    let root = read(&orch, "cairn://skills/testing").await;
    assert!(root.contains("Run the tests."));
    assert!(root.contains("cairn://skills/testing/references"));

    let refs_listing = read(&orch, "cairn://skills/testing/references").await;
    assert!(refs_listing.contains("a.md"));
    let refs_file = read(&orch, "cairn://skills/testing/references/a.md").await;
    assert!(
        refs_file.starts_with("reference body"),
        "refs_file: {refs_file}"
    );
}

#[tokio::test]
async fn create_patch_delete_workspace_skill_via_change() {
    let (temp, _db, orch) = resource_orchestrator_fixture().await;
    let cfg = config_dir(&temp);

    let created = change(
        &orch,
        json!([{
            "target": "cairn://skills",
            "mode": "create",
            "payload": {
                "name": "deploy-helper",
                "description": "Helps with deploys",
                "prompt": "# Deploy\n\n## Steps\n\nDo the thing."
            }
        }]),
    )
    .await;
    assert!(created.contains("\"applied\""), "create: {created}");
    assert!(cfg.join("skills/deploy-helper/SKILL.md").exists());

    let root = read(&orch, "cairn://skills/deploy-helper").await;
    assert!(root.contains("Helps with deploys"));

    let patched = change(
        &orch,
        json!([{
            "target": "cairn://skills/deploy-helper",
            "mode": "patch",
            "payload": {
                "replaceSection": { "heading": "## Steps", "content": "Do it carefully." }
            }
        }]),
    )
    .await;
    assert!(patched.contains("\"applied\""), "patch: {patched}");
    let body = read(&orch, "cairn://skills/deploy-helper").await;
    assert!(body.contains("Do it carefully."));
    assert!(!body.contains("Do the thing."));

    let deleted = change(
        &orch,
        json!([{
            "target": "cairn://skills/deploy-helper",
            "mode": "delete",
            "payload": { "reason": "superseded" }
        }]),
    )
    .await;
    assert!(deleted.contains("\"applied\""), "delete: {deleted}");
    assert!(!cfg.join("skills/deploy-helper").exists());
}

#[tokio::test]
async fn explicit_project_mutation_does_not_bleed_into_workspace() {
    let (temp, _db, orch, _repo) = project_resource_fixture("proj").await;
    let cfg = config_dir(&temp);

    write_workspace_skill(&cfg, "shared", "Workspace shared skill", "Body.");

    change(
        &orch,
        json!([{
            "target": "cairn://p/proj/skills/shared",
            "mode": "patch",
            "payload": { "description": "hijacked" }
        }]),
    )
    .await;
    let body = std::fs::read_to_string(cfg.join("skills/shared/SKILL.md")).unwrap();
    assert!(
        body.contains("Workspace shared skill"),
        "workspace untouched: {body}"
    );

    change(
        &orch,
        json!([{
            "target": "cairn://p/proj/skills/shared",
            "mode": "delete"
        }]),
    )
    .await;
    assert!(
        cfg.join("skills/shared/SKILL.md").exists(),
        "workspace skill must still exist"
    );
}

#[tokio::test]
async fn project_scoped_skill_create_read_patch_delete_roundtrip() {
    let (_temp, _db, orch, repo) = project_resource_fixture("proj").await;
    trust_project_library(&orch, "project-proj").await;

    let skill_md = repo.join(".cairn/skills/builder-helper/SKILL.md");

    let created = change(
        &orch,
        json!([{
            "target": "cairn://p/proj/skills",
            "mode": "create",
            "payload": {
                "name": "builder-helper",
                "description": "Project helper",
                "prompt": "# Helper\n\n## Body\n\nOriginal."
            }
        }]),
    )
    .await;
    assert!(created.contains("\"applied\""), "create: {created}");
    assert!(skill_md.exists(), "project skill file should exist");

    let root = read(&orch, "cairn://p/proj/skills/builder-helper").await;
    assert!(root.contains("Project helper"), "root: {root}");
    assert!(root.contains("Original."), "root body: {root}");

    let patched = change(
        &orch,
        json!([{
            "target": "cairn://p/proj/skills/builder-helper",
            "mode": "patch",
            "payload": { "replaceSection": { "heading": "## Body", "content": "Updated." } }
        }]),
    )
    .await;
    assert!(patched.contains("\"applied\""), "patch: {patched}");
    let body = std::fs::read_to_string(&skill_md).unwrap();
    assert!(
        body.contains("Updated.") && !body.contains("Original."),
        "body: {body}"
    );

    let deleted = change(
        &orch,
        json!([{
            "target": "cairn://p/proj/skills/builder-helper",
            "mode": "delete"
        }]),
    )
    .await;
    assert!(deleted.contains("\"applied\""), "delete: {deleted}");
    assert!(!skill_md.exists(), "project skill file should be gone");
}

#[tokio::test]
async fn project_scoped_skill_create_while_untrusted_says_not_in_force() {
    let (_temp, _db, orch, repo) = project_resource_fixture("proj").await;
    register_project_library(&orch).await;
    let refusal = untrusted_refusal(
        "skill",
        "builder-helper",
        "proj",
        ".cairn/skills/builder-helper/SKILL.md",
    );
    let skill_md = repo.join(".cairn/skills/builder-helper/SKILL.md");

    let created = change(
        &orch,
        json!([{
            "target": "cairn://p/proj/skills",
            "mode": "create",
            "payload": {
                "name": "builder-helper",
                "description": "Project helper",
                "prompt": "# Helper\n\n## Body\n\nOriginal."
            }
        }]),
    )
    .await;
    assert!(created.contains("\"applied\""), "create: {created}");
    assert!(skill_md.exists(), "the untrusted create still writes");

    let item = read(&orch, "cairn://p/proj/skills/builder-helper").await;
    assert!(item.contains(&refusal), "read: {item}");
    assert!(!item.contains("Original."), "read shows no content: {item}");

    let patched = change(
        &orch,
        json!([{
            "target": "cairn://p/proj/skills/builder-helper",
            "mode": "patch",
            "payload": { "replaceSection": { "heading": "## Body", "content": "Updated." } }
        }]),
    )
    .await;
    assert!(patched.contains("\"applied\""), "patch: {patched}");
    let body = std::fs::read_to_string(&skill_md).unwrap();
    assert!(body.contains("Updated."), "body: {body}");
}

#[tokio::test]
async fn bare_parent_reads_show_live_child_descriptions_without_inlining_children() {
    let (temp, _db, orch) = resource_orchestrator_fixture().await;
    let cfg = config_dir(&temp);
    write_workspace_skill(
        &cfg,
        "guide",
        "Parent guide",
        "Authored parent instructions.",
    );
    let child = cfg.join("skills/topic/SKILL.md");
    std::fs::create_dir_all(child.parent().unwrap()).unwrap();
    let write_child = |description| {
        std::fs::write(
            &child,
            format!("---\nname: topic\ndescription: {description}\nmetadata:\n  parent: guide\n---\n\nAuthored child instructions.\n"),
        )
        .unwrap();
    };
    write_child("Original child description");
    let before = read(&orch, "cairn://skills/guide").await;
    assert!(before.contains("[topic](cairn://skills/topic): Original child description"));
    assert!(!before.contains("Authored child instructions."));
    write_child("Changed child description");
    let after = read(&orch, "cairn://skills/guide").await;
    assert!(after.contains("(cairn://skills/topic): Changed child description"));
    assert!(!after.contains("Original child description"));
    let direct = read(&orch, "cairn://skills/topic").await;
    assert!(direct.contains("Authored child instructions."));
    assert!(!direct.contains("Related skills"));
    assert!(read(&orch, "cairn://skills")
        .await
        .contains("cairn://skills/topic"));
}
