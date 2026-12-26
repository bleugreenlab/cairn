use cairn_config::library::{LibraryKind, LibraryRoots, Origin};
use cairn_core::config::mcp_servers::McpServerConfigExt;
use cairn_core::config::pack;
use cairn_core::config::pack::{lock as pack_lock, PackItemKind};
use cairn_core::internal::workspace::bundle::testing::*;
use cairn_core::internal::workspace::bundle::*;
use cairn_core_base::services::{FileSystem, GitClient, RealFileSystem, RealGitClient};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

const DEFAULT_BRANCH: &str = "main";

const LEGACY_BUNDLE_SYNC_MARKER: &str = ".bundle-sync";

fn write(path: &Path, content: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

fn source_pack(resources: &Path, id: &str) -> PathBuf {
    resources.join("packs").join(id)
}

fn write_manifest(resources: &Path, id: &str, default: bool) {
    write(
        &source_pack(resources, id).join("cairn-pack.yaml"),
        &format!("id: {id}\nname: {id}\nversion: 1.0.0\ndefault: {default}\n"),
    );
}

fn agent_body(body: &str) -> String {
    format!("---\nname: Explore\ndescription: d\ntools: Read\n---\n\n{body}\n")
}

fn write_complete_resources(resources: &Path) {
    write_manifest(resources, "core", true);
    let root = source_pack(resources, "core");
    write(&root.join("agents/explore.md"), &agent_body("bundle agent"));
    write(&root.join("recipes/default.yaml"), "name: default\n");
    write(&root.join("responses/conveyor.md"), "response\n");
    write(&root.join("routes/followed.yaml"), "name: followed\n");
    write(
        &root.join("skills/example/SKILL.md"),
        "---\nname: example\ndescription: Example skill\n---\n",
    );
    write(
        &root.join("workflows/example/workflow.yaml"),
        "name: Example\n",
    );
}

fn write_optional_pack(resources: &Path, id: &str) {
    write_manifest(resources, id, false);
    let root = source_pack(resources, id);
    write(
        &root.join(format!("skills/{id}/SKILL.md")),
        &format!("---\nname: {id}\ndescription: Optional skill\n---\n"),
    );
    write(
        &root.join("mcp.yaml"),
        &format!("mcpServers:\n  {id}:\n    type: stdio\n    command: ${{{id}_BIN}}\n"),
    );
}

fn snapshot_tree(root: &Path) -> BTreeMap<String, String> {
    fn walk(root: &Path, dir: &Path, into: &mut BTreeMap<String, String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.file_name().and_then(|n| n.to_str()) == Some(".git") {
                continue;
            }
            if path.is_dir() {
                walk(root, &path, into);
            } else {
                let rel = path
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .to_string();
                let body = std::fs::read_to_string(&path).unwrap_or_default();
                into.insert(rel, body);
            }
        }
    }
    let mut map = BTreeMap::new();
    walk(root, root, &mut map);
    map
}

fn seed_legacy_workspace(repo: &Path, resources: &Path, pack_ids: &[&str]) {
    std::fs::create_dir_all(repo).unwrap();
    for id in pack_ids {
        let root = source_pack(resources, id);
        for dir_name in pack::CONTENT_DIRS {
            let source = root.join(dir_name);
            if source.exists() {
                RealFileSystem
                    .copy_dir_recursive(&source, &repo.join(dir_name))
                    .unwrap();
            }
        }
    }
    std::fs::write(repo.join(LEGACY_BUNDLE_SYNC_MARKER), "legacy-hash\n").unwrap();
    let git = RealGitClient;
    git.init_repo(repo, DEFAULT_BRANCH).unwrap();
    git.add_all(repo).unwrap();
    git.commit(repo, "Initialize Cairn workspace config")
        .unwrap();
}

#[test]
fn every_shipped_connector_reaches_the_catalog_and_states_its_readiness() {
    use cairn_core::config::mcp_servers::NotReady;

    cairn_core::config::secrets::mock_keychain::install();
    let src_tauri = shipped_resources();
    let packs_dir = src_tauri.join(pack::PACKS_SOURCE_DIR);

    let mut shipped: Vec<String> = std::fs::read_dir(&packs_dir)
        .expect("read src-tauri/packs")
        .map(|entry| entry.expect("readable pack entry").path())
        .filter(|path| path.is_dir())
        .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    shipped.sort();

    let discovered: Vec<String> = pack::discover_available_packs(src_tauri)
        .into_iter()
        .map(|manifest| manifest.id)
        .collect();
    assert_eq!(
        discovered, shipped,
        "every shipped pack directory must resolve to a manifest whose id is its \
             directory name; a pack missing from this list failed to parse and was skipped"
    );

    let mut declared_by: BTreeMap<String, String> = BTreeMap::new();
    for id in &shipped {
        let mcp_file = packs_dir.join(id).join(pack::manifest::PACK_MCP_FILE);
        if !mcp_file.is_file() {
            continue;
        }
        let file = pack::mcp::parse_pack_mcp_file(&mcp_file)
            .unwrap_or_else(|e| panic!("pack `{id}` ships an unparseable mcp.yaml: {e}"));
        assert!(
            !file.servers.is_empty(),
            "pack `{id}` ships an mcp.yaml declaring no servers"
        );
        for (name, config) in &file.servers {
            for var in config.referenced_vars() {
                let described = file
                    .setup
                    .get(&var)
                    .is_some_and(|entry| entry.label.is_some() || entry.description.is_some());
                assert!(
                    described,
                    "pack `{id}` server `{name}` gates on ${{{var}}} with no `setup` entry \
                         describing it; the settings row would have nothing to ask for"
                );
            }
        }
        for (name, config) in file.servers {
            if let Some(other) = declared_by.insert(name.clone(), id.clone()) {
                panic!(
                    "packs `{other}` and `{id}` both declare MCP server `{name}`; the \
                         install path refuses that collision, so one of them could never \
                         be installed alongside the other"
                );
            }
            if matches!(config.transport.as_str(), "http" | "sse") {
                let url = config.url.as_deref().unwrap_or_default();
                assert!(
                    url.starts_with("https://"),
                    "remote connector `{name}` must reach its server over https, got {url:?}"
                );
            }
            let readiness = config.readiness(&name);
            if config.oauth.is_some() {
                assert_eq!(
                    readiness,
                    Some(NotReady::NeedsAuth),
                    "OAuth connector `{name}` must sit needs-auth until the user authorizes"
                );
            } else if config.referenced_vars().is_empty() {
                assert_eq!(
                    readiness, None,
                    "connector `{name}` asks for no credential and no variable, so it \
                         must be usable the moment its pack installs"
                );
            }
        }
    }
}

#[test]
fn fresh_install_installs_only_default_packs() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    let resources = temp.path().join("resources");
    write_complete_resources(&resources);
    write_optional_pack(&resources, "matlab");

    let result =
        sync_workspace_packs(&RealGitClient, &RealFileSystem, &resources, &repo, "1.0.0").unwrap();
    assert!(result.updated);
    assert!(
        !repo.join(".git").exists(),
        "fresh pack sync does not initialize Git"
    );
    assert!(repo.join("packs/core/agents/explore.md").exists());
    assert!(repo.join("packs/core/responses/conveyor.md").exists());
    let core = pack_lock::read_lock(&repo, "core").expect("core lock");
    assert_eq!(core.source.kind, pack::PackSourceKind::Bundled);
    assert!(core.items.iter().any(|item| item.id == "explore"));
    assert!(pack_lock::read_lock(&repo, "matlab").is_none());
    assert!(!repo.join("packs/matlab").exists());
}

#[test]
fn a_shipped_route_updates_in_place_under_the_users_own() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    let resources = temp.path().join("resources");
    write_complete_resources(&resources);
    let git = RealGitClient;
    let fs = RealFileSystem;
    sync_workspace_packs(&git, &fs, &resources, &repo, "1.0.0").unwrap();
    write(&repo.join("routes/followed.yaml"), "name: mine\n");

    write(
        &source_pack(&resources, "core").join("routes/followed.yaml"),
        "name: followed v2\n",
    );
    sync_workspace_packs(&git, &fs, &resources, &repo, "2.0.0").unwrap();
    assert_eq!(
        std::fs::read_to_string(repo.join("routes/followed.yaml")).unwrap(),
        "name: mine\n"
    );
    assert_eq!(
        std::fs::read_to_string(repo.join("packs/core/routes/followed.yaml")).unwrap(),
        "name: followed v2\n"
    );
}

#[test]
fn a_pre_pack_workspace_migrates_its_copies_into_the_packs() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    let resources = temp.path().join("resources");
    write_complete_resources(&resources);
    write_optional_pack(&resources, "matlab");
    seed_legacy_workspace(&repo, &resources, &["core", "matlab"]);
    write(&repo.join("agents/explore.md"), &agent_body("my edit"));

    sync_workspace_packs(&RealGitClient, &RealFileSystem, &resources, &repo, "1.0.0").unwrap();

    assert!(!repo.join("recipes/default.yaml").exists());
    assert!(!repo.join("skills/matlab").exists());
    assert!(repo.join("packs/core/recipes/default.yaml").exists());
    assert!(
        pack_lock::read_lock(&repo, "matlab").is_some(),
        "a pack whose content the user already has is recorded as installed"
    );
    let roots = LibraryRoots::workspace(&repo);
    let explore = cairn_core::config::agents::resolve_agent(&roots, "explore").unwrap();
    assert_eq!(explore.origin, Origin::Workspace, "the edited copy is kept");
    assert_eq!(explore.shadows, vec![Origin::Pack { id: "core".into() }]);
    assert!(!repo.join(LEGACY_BUNDLE_SYNC_MARKER).exists());
    let subject = RealGitClient
        .run(&repo, vec!["log".into(), "-1".into(), "--format=%s".into()])
        .unwrap()
        .stdout;
    assert_eq!(subject.trim(), pack::migrate_v3::MIGRATION_COMMIT);

    let after = snapshot_tree(&repo);
    let again =
        sync_workspace_packs(&RealGitClient, &RealFileSystem, &resources, &repo, "1.0.0").unwrap();
    assert!(!again.updated, "{again:?}");
    assert_eq!(snapshot_tree(&repo), after);
}

#[test]
fn an_uninstall_holds_across_a_restart_and_keeps_your_definitions() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    let resources = temp.path().join("resources");
    write_complete_resources(&resources);
    write_optional_pack(&resources, "matlab");
    let git = RealGitClient;
    let fs = RealFileSystem;

    sync_workspace_packs(&git, &fs, &resources, &repo, "1.0.0").unwrap();
    sync_one_pack(&git, &fs, &resources, &repo, "matlab").unwrap();
    write(
        &repo.join("skills/matlab/SKILL.md"),
        "---\nname: matlab\ndescription: mine\n---\n",
    );

    uninstall_pack(&git, &fs, &repo, "matlab").unwrap();
    assert!(pack_lock::read_lock(&repo, "matlab").is_none());
    sync_workspace_packs(&git, &fs, &resources, &repo, "1.0.0").unwrap();
    assert!(
        pack_lock::read_lock(&repo, "matlab").is_none(),
        "an uninstall must not be undone by the next sync"
    );
    assert!(!pack::mcp::load_pack_mcp_servers(&repo).contains_key("matlab"));
    assert!(repo.join("skills/matlab/SKILL.md").exists());

    sync_one_pack(&git, &fs, &resources, &repo, "matlab").unwrap();
    assert!(pack_lock::read_lock(&repo, "matlab").is_some());
    sync_workspace_packs(&git, &fs, &resources, &repo, "1.0.0").unwrap();
    assert!(pack_lock::read_lock(&repo, "matlab").is_some());
}

#[test]
fn a_removed_item_stays_removed_while_its_pack_keeps_updating() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    let resources = temp.path().join("resources");
    write_complete_resources(&resources);
    write_optional_pack(&resources, "matlab");
    write_manifest(&resources, "matlab", true);
    let git = RealGitClient;
    let fs = RealFileSystem;

    sync_workspace_packs(&git, &fs, &resources, &repo, "1.0.0").unwrap();
    cairn_core::config::mcp_servers::delete_workspace_mcp_server(&repo, "matlab").unwrap();
    assert!(!pack::mcp::load_pack_mcp_servers(&repo).contains_key("matlab"));
    cairn_core::config::skills::delete_skill(&LibraryRoots::workspace(&repo), "example", None)
        .unwrap();

    write(
        &source_pack(&resources, "core").join("agents/explore.md"),
        &agent_body("updated agent"),
    );
    sync_workspace_packs(&git, &fs, &resources, &repo, "2.0.0").unwrap();

    let roots = LibraryRoots::workspace(&repo);
    assert!(cairn_core::config::agents::get_agent(&roots, "explore")
        .unwrap()
        .unwrap()
        .prompt
        .contains("updated agent"));
    assert!(!pack::mcp::load_pack_mcp_servers(&repo).contains_key("matlab"));
    assert!(cairn_core::config::skills::get_skill(&roots, "example")
        .unwrap()
        .is_none());
    assert!(
        repo.join("packs/core/skills/example/SKILL.md").exists(),
        "a removed item stays staged so restoring it is only the record"
    );
    assert!(cairn_core::config::skills::get_skill(&roots, "matlab")
        .unwrap()
        .is_some());

    pack_lock::restore_removed_items(&fs, &repo, "core").unwrap();
    pack_lock::restore_removed_items(&fs, &repo, "matlab").unwrap();
    sync_one_pack(&git, &fs, &resources, &repo, "matlab").unwrap();
    let roots = LibraryRoots::workspace(&repo);
    assert!(cairn_core::config::skills::get_skill(&roots, "example")
        .unwrap()
        .is_some());
    assert!(pack::mcp::load_pack_mcp_servers(&repo).contains_key("matlab"));
}

#[test]
fn uninstalling_a_default_pack_also_holds() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    let resources = temp.path().join("resources");
    write_complete_resources(&resources);
    let git = RealGitClient;
    let fs = RealFileSystem;
    sync_workspace_packs(&git, &fs, &resources, &repo, "1.0.0").unwrap();
    uninstall_pack(&git, &fs, &repo, "core").unwrap();
    sync_workspace_packs(&git, &fs, &resources, &repo, "1.0.0").unwrap();
    assert!(pack_lock::read_lock(&repo, "core").is_none());
    assert!(!repo.join("packs/core/agents/explore.md").exists());
}

#[test]
fn migration_leaves_a_pack_whose_content_was_deleted_available() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    let resources = temp.path().join("resources");
    write_complete_resources(&resources);
    write_optional_pack(&resources, "matlab");
    seed_legacy_workspace(&repo, &resources, &["core"]);
    sync_workspace_packs(&RealGitClient, &RealFileSystem, &resources, &repo, "1.0.0").unwrap();
    assert!(pack_lock::read_lock(&repo, "core").is_some());
    assert!(pack_lock::read_lock(&repo, "matlab").is_none());
}

#[test]
fn a_route_deleted_from_its_pack_is_removed_from_an_installed_workspace() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    let resources = temp.path().join("resources");
    write_complete_resources(&resources);
    let git = RealGitClient;
    let fs = RealFileSystem;
    sync_workspace_packs(&git, &fs, &resources, &repo, "1.0.0").unwrap();
    let installed = repo.join("packs/core/routes/followed.yaml");
    assert!(installed.exists());

    std::fs::remove_file(source_pack(&resources, "core").join("routes/followed.yaml")).unwrap();
    write(
        &source_pack(&resources, "core").join("cairn-pack.yaml"),
        "id: core\nname: core\nversion: 1.0.0\ndefault: true\nretired:\n  - routes/followed.yaml\n",
    );
    sync_workspace_packs(&git, &fs, &resources, &repo, "1.0.0").unwrap();

    assert!(!installed.exists(), "the installed copy is removed");
    let core = pack_lock::read_lock(&repo, "core").expect("core lock");
    assert!(core.item(PackItemKind::Route, "followed").is_none());
    assert!(
        cairn_core::config::routes::get_route(&LibraryRoots::workspace(&repo), "followed")
            .unwrap()
            .is_none()
    );
}

#[test]
fn a_retired_resource_is_no_longer_shipped() {
    let packs = pack::discover_available_packs(shipped_resources());
    assert!(
        !packs.is_empty(),
        "the repo ships packs under src-tauri/packs"
    );
    for manifest in packs {
        for rel_path in &manifest.retired {
            let shipped = manifest.root.join(rel_path);
            assert!(
                !shipped.exists(),
                "{rel_path} is retired by pack `{}` but is still shipped at {shipped:?}; \
                     delete it from the pack or drop it from `retired:`",
                manifest.id
            );
        }
    }
}

#[test]
fn provision_runtime_syncs_then_short_circuits_then_resyncs_on_change() {
    let temp = TempDir::new().unwrap();
    let resource_dir = temp.path().join("resources");
    let cairn_home = temp.path().join("home");
    let harness = resource_dir.join("runtime/node_modules/@cairn/harness");
    write(
        &harness.join("package.json"),
        "{\"name\":\"@cairn/harness\"}",
    );
    write(&harness.join("src/index.ts"), "export const v = 1;\n");

    let fs = RealFileSystem;
    assert!(provision_workflow_runtime(&fs, &resource_dir, &cairn_home).unwrap());
    let dest_harness = cairn_home.join("runtime/node_modules/@cairn/harness/src/index.ts");
    assert!(dest_harness.exists());
    assert!(cairn_home.join("runtime/.runtime-version").exists());
    assert!(!provision_workflow_runtime(&fs, &resource_dir, &cairn_home).unwrap());
    std::fs::write(harness.join("src/index.ts"), "export const v = 2;\n").unwrap();
    assert!(provision_workflow_runtime(&fs, &resource_dir, &cairn_home).unwrap());
    assert_eq!(
        std::fs::read_to_string(&dest_harness).unwrap(),
        "export const v = 2;\n"
    );
}

#[test]
fn provision_runtime_is_noop_without_a_bundled_runtime() {
    let temp = TempDir::new().unwrap();
    let resource_dir = temp.path().join("resources");
    std::fs::create_dir_all(&resource_dir).unwrap();
    let cairn_home = temp.path().join("home");
    assert!(!provision_workflow_runtime(&RealFileSystem, &resource_dir, &cairn_home).unwrap());
    assert!(!cairn_home.join("runtime").exists());
}

#[test]
fn a_packed_service_is_inventoried_and_never_mirrored() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    let resources = temp.path().join("resources");
    write_complete_resources(&resources);
    write_manifest(&resources, "kit", true);
    let root = source_pack(&resources, "kit");
    write(&root.join("services/probe/service.yaml"), "name: Probe\n");
    write(
        &root.join("mcp.yaml"),
        "mcpServers:\n  probe:\n    type: machine-service\n    service: probe\n",
    );
    sync_workspace_packs(&RealGitClient, &RealFileSystem, &resources, &repo, "1.0.0").unwrap();
    let lock = pack_lock::read_lock(&repo, "kit").unwrap();
    assert!(lock.item(PackItemKind::Service, "probe").is_some());
    assert!(lock.item(PackItemKind::Mcp, "probe").is_some());
    assert!(!repo.join("services/probe").exists());
    assert!(!repo.join("packs/kit/services").exists());
    let entry = &pack::mcp::load_pack_mcp_servers(&repo)["probe"];
    assert_eq!(entry.config.service.as_deref(), Some("probe"));
}

#[test]
fn a_packed_workflow_lists_updates_in_place_and_yields_to_yours() {
    fn write_workflow(resources: &Path, body: &str) {
        let root = source_pack(resources, "core").join("workflows/fan-out");
        write(
            &root.join("workflow.yaml"),
            "name: Fan Out\ndescription: Zero-authoring ad-hoc agent batch.\n",
        );
        write(&root.join("main.ts"), body);
    }
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    let resources = temp.path().join("resources");
    write_complete_resources(&resources);
    write_workflow(&resources, "// v1\n");
    let git = RealGitClient;
    let fs = RealFileSystem;

    sync_workspace_packs(&git, &fs, &resources, &repo, "1.0.0").unwrap();
    let roots = LibraryRoots::workspace(&repo);
    let listed = cairn_core::config::workflows::list_workflow_rows(&roots).unwrap();
    assert!(listed
        .iter()
        .any(|row| row.name == "fan-out" && row.origin == Origin::Pack { id: "core".into() }));

    write_workflow(&resources, "// v2\n");
    sync_workspace_packs(&git, &fs, &resources, &repo, "2.0.0").unwrap();
    assert_eq!(
        std::fs::read_to_string(repo.join("packs/core/workflows/fan-out/main.ts")).unwrap(),
        "// v2\n"
    );

    write(
        &repo.join("workflows/fan-out/workflow.yaml"),
        "name: Mine\ndescription: d\n",
    );
    write(&repo.join("workflows/fan-out/main.ts"), "// mine\n");
    write_workflow(&resources, "// v3\n");
    sync_workspace_packs(&git, &fs, &resources, &repo, "3.0.0").unwrap();
    assert_eq!(
        std::fs::read_to_string(repo.join("workflows/fan-out/main.ts")).unwrap(),
        "// mine\n"
    );
    let resolved =
        cairn_core::config::workflows::resolve_workflow(&LibraryRoots::workspace(&repo), "fan-out")
            .unwrap();
    assert_eq!(resolved.origin, Origin::Workspace);
    let _ = LibraryKind::Workflow;
}
