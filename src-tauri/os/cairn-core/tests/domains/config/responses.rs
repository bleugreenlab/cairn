use cairn_config::library::{LibraryKind, LibraryRoots, Origin};
use cairn_core::config::responses::{delete_response, list_responses};
use cairn_core::config::ConfigResult;
use cairn_core::responses::parse_definition;
use std::path::Path;

use cairn_config::library::test_support::*;
use tempfile::tempdir;

const VALID: &str = "---\nname: Workspace\ndescription: valid\n---\nPrompt";

fn trusted_roots(config: &Path, project_dir: &Path) -> LibraryRoots {
    LibraryRoots::workspace(config).with_project(project(
        project_dir,
        "demo",
        cairn_config::library::ProjectTrust::Trusted,
    ))
}

#[test]
fn project_definition_shadows_workspace_by_id() {
    let temp = tempdir().unwrap();
    let config = temp.path().join("config");
    let project_dir = temp.path().join("project");
    write_item(&config, LibraryKind::Response, "shared", VALID);
    write_item(
        &project_root(&project_dir),
        LibraryKind::Response,
        "shared",
        &VALID.replace("Workspace", "Project"),
    );
    let listed = list_responses(&trusted_roots(&config, &project_dir)).unwrap();
    assert_eq!(listed.len(), 1);
    let ConfigResult::Ok(response) = &listed[0] else {
        panic!("expected valid response")
    };
    assert_eq!(response.definition.name, "Project");
    assert!(response.is_project_scoped());
}

#[test]
fn malformed_definition_remains_visible_and_shadows_workspace() {
    let temp = tempdir().unwrap();
    let config = temp.path().join("config");
    let project_dir = temp.path().join("project");
    write_item(&config, LibraryKind::Response, "shared", VALID);
    write_item(
        &project_root(&project_dir),
        LibraryKind::Response,
        "shared",
        "not frontmatter",
    );
    let listed = list_responses(&trusted_roots(&config, &project_dir)).unwrap();
    assert_eq!(listed.len(), 1);
    assert!(matches!(&listed[0], ConfigResult::Err { path, .. } if path.starts_with(&project_dir)));
}

#[test]
fn explicit_workspace_delete_uses_the_stored_response_path() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("responses/stored.md");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, "malformed").unwrap();
    let roots = LibraryRoots::workspace(temp.path());
    assert_eq!(
        delete_response(&roots, "Stored", Some(&Origin::Workspace)).unwrap(),
        Some(path.clone())
    );
    assert!(!path.exists());
}

#[test]
fn bundled_conveyor_parses() {
    let parsed = parse_definition(include_str!(
        "../../../../../packs/core/responses/conveyor.md"
    ))
    .unwrap();
    assert!(parsed
        .render(&serde_json::json!({"text":"Dense prose"}))
        .unwrap()
        .contains("Dense prose"));
}
