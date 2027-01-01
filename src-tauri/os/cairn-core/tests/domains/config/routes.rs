use cairn_config::library::{LibraryRoots, Origin};
use cairn_core::config::routes::{
    delete_route, get_project_route, get_route, list_project_routes, list_routes, FileRoute,
};
use cairn_core::config::{pack, ConfigResult};
use std::path::{Path, PathBuf};

use cairn_core_base::services::{RealFileSystem, RealGitClient};
use tempfile::tempdir;

const GITHUB_MENTION_ID: &str = "github-mention";
const POST_RELEVANCE_ID: &str = "post-relevance";
const SHIPPED: [&str; 2] = [GITHUB_MENTION_ID, POST_RELEVANCE_ID];

fn synced_workspace(root: &Path) -> PathBuf {
    cairn_core::security::secret_store::open_for_test();
    let src_tauri = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("cairn-core manifest is nested under src-tauri");
    let config = root.join("config");
    cairn_core::internal::workspace::bundle::sync_workspace_packs(
        &RealGitClient,
        &RealFileSystem,
        src_tauri,
        &config,
        "1.0.0",
    )
    .unwrap();
    config
}

fn ok_route<'a>(routes: &'a [ConfigResult<FileRoute>], id: &str) -> &'a FileRoute {
    routes
        .iter()
        .find_map(|route| match route {
            ConfigResult::Ok(route) if route.id == id => Some(route),
            _ => None,
        })
        .unwrap_or_else(|| panic!("valid route `{id}`"))
}

#[test]
fn shipped_routes_load_from_the_synced_workspace_and_project_shadows_them() {
    let temp = tempdir().unwrap();
    let config = synced_workspace(temp.path());
    let project = temp.path().join("project");
    std::fs::create_dir_all(project.join(".cairn/routes")).unwrap();
    let shipped =
        std::fs::read_to_string(config.join("packs/core/routes/github-mention.yaml")).unwrap();
    std::fs::write(
        project.join(".cairn/routes/github-mention.yaml"),
        shipped.replace("GitHub mentions", "Project route"),
    )
    .unwrap();

    let workspace = list_routes(&LibraryRoots::workspace(&config)).unwrap();
    for id in SHIPPED {
        let route = ok_route(&workspace, id);
        assert_eq!(route.origin, Origin::Pack { id: "core".into() });
        assert_eq!(
            route.file_path,
            config.join("packs/core/routes").join(format!("{id}.yaml")),
            "a shipped route is read where its pack installed it"
        );
    }

    let routes = list_routes(&cairn_config::library::test_support::trusted_roots(
        &config, &project,
    ))
    .unwrap();
    assert_eq!(
        routes.len(),
        SHIPPED.len(),
        "the project copy shadows, never duplicates"
    );
    let route = ok_route(&routes, GITHUB_MENTION_ID);
    assert!(route.is_project_scoped());
    assert_eq!(route.definition.name, "Project route");
    let post_relevance = ok_route(&routes, POST_RELEVANCE_ID);
    assert!(!post_relevance.is_project_scoped());
}

#[test]
fn a_project_copy_of_a_retired_route_naming_a_retired_fact_loads_as_invalid() {
    let temp = tempdir().unwrap();
    let config = synced_workspace(temp.path());
    let project = temp.path().join("project");
    std::fs::create_dir_all(project.join(".cairn/routes")).unwrap();
    std::fs::write(
        project.join(".cairn/routes/followed-thread-stream.yaml"),
        "name: Followed thread stream\ndescription: retired\nenabled: true\nnodes:\n  - { id: thread-stream, type: trigger, when: { fact: thread_stream, presence: away } }\n  - { id: phone, type: sink, sink: { kind: channel, register: notify, initiatedBy: operator_subscription } }\nedges:\n  - { from: thread-stream, to: phone }\ndedupe: 10m\n",
    )
    .unwrap();

    let routes = list_routes(&cairn_config::library::test_support::trusted_roots(
        &config, &project,
    ))
    .unwrap();
    let invalid: Vec<_> = routes
        .iter()
        .filter_map(|route| match route {
            ConfigResult::Err { path, error } => Some((path.clone(), error.clone())),
            ConfigResult::Ok(_) => None,
        })
        .collect();
    assert_eq!(invalid.len(), 1, "{invalid:?}");
    assert!(invalid[0].0.ends_with("followed-thread-stream.yaml"));
    for id in SHIPPED {
        ok_route(&routes, id);
    }
}

#[test]
fn explicit_workspace_delete_uses_the_stored_route_path() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("routes/stored.yaml");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, "malformed").unwrap();
    let roots = LibraryRoots::workspace(temp.path());
    assert_eq!(
        delete_route(&roots, "Stored", Some(&Origin::Workspace)).unwrap(),
        Some(path.clone())
    );
    assert!(!path.exists());
}

#[test]
fn deleting_a_shipped_route_survives_the_next_pack_sync() {
    let temp = tempdir().unwrap();
    let config = synced_workspace(temp.path());
    let removed = delete_route(&LibraryRoots::workspace(&config), GITHUB_MENTION_ID, None).unwrap();
    assert_eq!(
        removed,
        Some(pack::lock::lock_path(&config, "core")),
        "a pack's own route is removed by its pack's record"
    );
    assert!(pack::lock::read_lock(&config, "core")
        .unwrap()
        .is_removed(pack::PackItemKind::Route, GITHUB_MENTION_ID));

    synced_workspace(temp.path());
    assert!(
        get_route(&LibraryRoots::workspace(&config), GITHUB_MENTION_ID)
            .unwrap()
            .is_none()
    );
    assert!(
        get_route(&LibraryRoots::workspace(&config), POST_RELEVANCE_ID)
            .unwrap()
            .is_some()
    );
}

#[test]
fn a_route_file_in_the_older_linear_form_loads_as_a_graph() {
    let temp = tempdir().unwrap();
    let config = temp.path().join("config");
    std::fs::create_dir_all(config.join("routes")).unwrap();
    std::fs::write(
        config.join("routes/legacy.yaml"),
        "name: Legacy\ndescription: written before routes were graphs\nwhen:\n  - fact: attention\n    presence: away\ntransforms: []\nto:\n  kind: channel\n  register: notify\n  initiatedBy: operator_subscription\ndedupe: 10m\n",
    )
    .unwrap();

    let route = get_route(&LibraryRoots::workspace(&config), "legacy")
        .unwrap()
        .unwrap();
    assert_eq!(route.definition.triggers().count(), 1);
    assert_eq!(route.definition.sinks().count(), 1);
    assert_eq!(route.definition.edges.len(), 1);
    assert!(route.definition.dedupe.is_some());
}

#[test]
fn explicit_project_routes_exclude_the_workspace_tier() {
    let temp = tempdir().unwrap();
    let config = synced_workspace(temp.path());
    let project = temp.path().join("project");
    let shipped =
        std::fs::read_to_string(config.join("packs/core/routes/github-mention.yaml")).unwrap();
    std::fs::create_dir_all(project.join(".cairn/routes")).unwrap();
    std::fs::create_dir_all(config.join("routes")).unwrap();
    std::fs::write(config.join("routes/workspace.yaml"), &shipped).unwrap();
    std::fs::write(
        project.join(".cairn/routes/project.yaml"),
        shipped.replace("GitHub mentions", "Project only"),
    )
    .unwrap();

    let roots = cairn_config::library::test_support::trusted_roots(&config, &project);
    let routes = list_project_routes(&roots).unwrap();
    assert_eq!(routes.len(), 1);
    let ConfigResult::Ok(route) = &routes[0].entry else {
        panic!("valid route")
    };
    assert_eq!(route.id, "project");
    assert!(route.is_project_scoped());
    assert!(get_project_route(&roots, "workspace").unwrap().is_none());
    assert!(get_project_route(&roots, GITHUB_MENTION_ID)
        .unwrap()
        .is_none());
}
