use cairn_config::project_reference::{expand_tilde, get_references_dir};
use cairn_core::references::*;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

fn git_reference(name: &str, git: &str, description: Option<&str>) -> ProjectReference {
    ProjectReference {
        name: name.to_string(),
        git: Some(git.to_string()),
        path: None,
        description: description.map(str::to_string),
        branch: None,
    }
}

fn example_git_reference(name: &str, description: Option<&str>) -> ProjectReference {
    git_reference(
        name,
        &format!("https://example.com/{name}.git"),
        description,
    )
}

fn local_reference(
    name: &str,
    path: impl Into<String>,
    description: Option<&str>,
) -> ProjectReference {
    ProjectReference {
        name: name.to_string(),
        git: None,
        path: Some(path.into()),
        description: description.map(str::to_string),
        branch: None,
    }
}

fn invalid_reference(name: &str, description: Option<&str>) -> ProjectReference {
    ProjectReference {
        name: name.to_string(),
        git: None,
        path: None,
        description: description.map(str::to_string),
        branch: None,
    }
}

fn create_reference_clone(config_dir: &Path, name: &str) -> PathBuf {
    let clone_dir = get_references_dir(config_dir).join(name);
    std::fs::create_dir_all(&clone_dir).unwrap();
    clone_dir
}

fn create_child_dir(parent: &Path, name: &str) -> PathBuf {
    let dir = parent.join(name);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn test_resolve_git_reference_exists() {
    let temp = TempDir::new().unwrap();
    let clone_dir = create_reference_clone(temp.path(), "openpnp");

    let reference = git_reference(
        "openpnp",
        "https://github.com/openpnp/openpnp.git",
        Some("OpenPnP source"),
    );

    let result = resolve_reference_path(temp.path(), &reference);
    assert!(result.is_some());
    assert_eq!(result.unwrap(), clone_dir);
}

#[test]
fn test_resolve_local_reference() {
    let temp = TempDir::new().unwrap();
    let local_dir = create_child_dir(temp.path(), "specs");

    let reference = local_reference(
        "specs",
        local_dir.to_string_lossy().to_string(),
        Some("Specs"),
    );

    let result = resolve_reference_path(temp.path(), &reference);
    assert!(result.is_some());
    assert_eq!(result.unwrap(), local_dir);
}

#[test]
fn test_resolve_local_reference_missing() {
    let temp = TempDir::new().unwrap();
    let reference = local_reference("specs", "/nonexistent/path", Some("Specs"));

    let result = resolve_reference_path(temp.path(), &reference);
    assert!(result.is_none());
}

#[test]
fn test_resolve_reference_no_git_no_path() {
    let temp = TempDir::new().unwrap();
    let reference = invalid_reference("bad", Some("Invalid"));

    let result = resolve_reference_path(temp.path(), &reference);
    assert!(result.is_none());
}

#[test]
fn test_list_reference_status() {
    let temp = TempDir::new().unwrap();
    create_reference_clone(temp.path(), "existing");

    let references = vec![
        git_reference("existing", "https://example.com/repo.git", Some("Exists")),
        git_reference(
            "missing",
            "https://example.com/other.git",
            Some("Does not exist"),
        ),
    ];

    let statuses = list_reference_status(temp.path(), &references);
    assert_eq!(statuses.len(), 2);
    assert!(statuses[0].exists);
    assert!(statuses[0].resolved_path.is_some());
    assert!(!statuses[1].exists);
    assert!(statuses[1].resolved_path.is_none());
}

#[test]
fn test_list_global_references() {
    let temp = TempDir::new().unwrap();
    let references_dir = get_references_dir(temp.path());

    create_reference_clone(temp.path(), "alpha");
    create_reference_clone(temp.path(), "beta");
    std::fs::write(references_dir.join("not-a-dir.txt"), "").unwrap();

    let globals = list_global_references(temp.path());
    assert_eq!(globals.len(), 2);
    assert_eq!(globals[0].name, "alpha");
    assert_eq!(globals[1].name, "beta");
    assert!(globals[0].git_url.is_none());
}

#[test]
fn test_list_global_references_empty() {
    let temp = TempDir::new().unwrap();
    let globals = list_global_references(temp.path());
    assert!(globals.is_empty());
}

#[test]
fn test_build_references_prompt_with_existing() {
    let temp = TempDir::new().unwrap();
    let clone_dir = create_reference_clone(temp.path(), "docs");

    let references = vec![example_git_reference("docs", Some("Project documentation"))];

    let prompt = build_references_prompt(temp.path(), &references);
    assert!(prompt.contains("## Project References"));
    assert!(prompt.contains("**docs**"));
    assert!(prompt.contains("Project documentation"));
    assert!(prompt.contains(&clone_dir.to_string_lossy().to_string()));
}

#[test]
fn test_build_references_prompt_empty_when_none_exist() {
    let temp = TempDir::new().unwrap();
    let references = vec![example_git_reference("missing", Some("Missing reference"))];

    let prompt = build_references_prompt(temp.path(), &references);
    assert!(prompt.is_empty());
}

#[test]
fn test_remove_reference_clone() {
    let temp = TempDir::new().unwrap();
    let clone_dir = create_reference_clone(temp.path(), "repo");
    assert!(clone_dir.exists());

    remove_reference_clone(temp.path(), "repo").unwrap();
    assert!(!clone_dir.exists());
}

#[test]
fn test_remove_reference_clone_nonexistent() {
    let temp = TempDir::new().unwrap();
    remove_reference_clone(temp.path(), "nonexistent").unwrap();
}

#[test]
fn test_expand_tilde() {
    if let Some(home) = dirs::home_dir() {
        let result = expand_tilde("~/Documents/specs");
        assert_eq!(result, home.join("Documents/specs"));
    }
}

#[test]
fn test_clone_reference_errors_without_git_url() {
    let temp = TempDir::new().unwrap();
    let reference = local_reference("local-only", "/some/path", Some("No git URL"));

    let result = clone_reference(temp.path(), &reference);
    assert!(result.is_err());
}

#[test]
fn test_clone_reference_returns_existing_without_recloning() {
    let temp = TempDir::new().unwrap();
    let clone_dir = create_reference_clone(temp.path(), "repo");
    std::fs::write(clone_dir.join("marker.txt"), "exists").unwrap();

    let reference = example_git_reference("repo", Some("Already cloned"));

    let result = clone_reference(temp.path(), &reference);
    assert!(result.is_ok());
    assert_eq!(result.unwrap(), clone_dir);
    assert!(clone_dir.join("marker.txt").exists());
}

#[test]
fn test_refresh_reference_errors_for_local_reference() {
    let temp = TempDir::new().unwrap();
    let reference = local_reference("local", "/some/path", Some("Local dir"));

    let result = refresh_reference(temp.path(), &reference);
    assert!(result.is_err());
}

#[test]
fn test_refresh_reference_errors_when_not_cloned() {
    let temp = TempDir::new().unwrap();
    let reference = git_reference(
        "not-cloned",
        "https://example.com/repo.git",
        Some("Missing clone"),
    );

    let result = refresh_reference(temp.path(), &reference);
    assert!(result.is_err());
}

#[test]
fn test_build_references_prompt_filters_missing() {
    let temp = TempDir::new().unwrap();
    create_reference_clone(temp.path(), "docs");

    let references = vec![
        example_git_reference("docs", Some("Documentation")),
        example_git_reference("missing", Some("Should be filtered")),
    ];

    let prompt = build_references_prompt(temp.path(), &references);
    assert!(prompt.contains("**docs**"));
    assert!(prompt.contains("Documentation"));
    assert!(!prompt.contains("missing"));
}

#[test]
fn test_list_reference_status_fields() {
    let temp = TempDir::new().unwrap();
    create_reference_clone(temp.path(), "repo");

    let local_dir = create_child_dir(temp.path(), "local-specs");

    let references = vec![
        example_git_reference("repo", Some("A git repo")),
        local_reference(
            "local-specs",
            local_dir.to_string_lossy().to_string(),
            Some("Local specs"),
        ),
    ];

    let statuses = list_reference_status(temp.path(), &references);
    assert_eq!(statuses.len(), 2);

    assert!(matches!(statuses[0].reference_type, ReferenceType::Git));
    assert!(statuses[0].exists);

    assert!(matches!(statuses[1].reference_type, ReferenceType::Local));
    assert!(statuses[1].exists);
}

#[test]
fn test_list_reference_status_description_fallback() {
    let temp = TempDir::new().unwrap();
    create_reference_clone(temp.path(), "repo");

    save_reference_description(temp.path(), "repo", "From contents.yaml").unwrap();

    let references = vec![example_git_reference("repo", None)];

    let statuses = list_reference_status(temp.path(), &references);
    assert_eq!(statuses[0].description, "From contents.yaml");
}

#[test]
fn test_list_reference_status_description_config_takes_priority() {
    let temp = TempDir::new().unwrap();
    create_reference_clone(temp.path(), "repo");

    save_reference_description(temp.path(), "repo", "From contents.yaml").unwrap();

    let references = vec![example_git_reference("repo", Some("From config"))];

    let statuses = list_reference_status(temp.path(), &references);
    assert_eq!(statuses[0].description, "From config");
}

#[test]
fn test_build_references_prompt_falls_back_to_name_without_description() {
    let temp = TempDir::new().unwrap();
    create_reference_clone(temp.path(), "my-repo");

    let references = vec![git_reference(
        "my-repo",
        "https://example.com/repo.git",
        None,
    )];

    let prompt = build_references_prompt(temp.path(), &references);
    assert!(prompt.contains("**my-repo**"));
    assert!(prompt.contains("my-repo"));
}

#[test]
fn test_build_references_prompt_empty_list() {
    let temp = TempDir::new().unwrap();
    let prompt = build_references_prompt(temp.path(), &[]);
    assert!(prompt.is_empty());
}

#[test]
fn test_save_reference_description_empty_removes() {
    let temp = TempDir::new().unwrap();

    save_reference_description(temp.path(), "repo", "Some desc").unwrap();
    save_reference_description(temp.path(), "repo", "").unwrap();
    let contents = load_contents(temp.path());
    assert!(!contents.0.contains_key("repo"));
}

#[test]
fn test_list_global_references_includes_descriptions() {
    let temp = TempDir::new().unwrap();
    create_reference_clone(temp.path(), "myrepo");

    save_reference_description(temp.path(), "myrepo", "My repo description").unwrap();

    let globals = list_global_references(temp.path());
    assert_eq!(globals.len(), 1);
    assert_eq!(
        globals[0].description.as_deref(),
        Some("My repo description")
    );
}
