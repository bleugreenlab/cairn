use cairn_core::config::pack::{lock as pack_lock, PackItemKind};
use cairn_core::internal::workspace::bundle::testing::{
    migrate_desktop_automation, shipped_resources,
};
use cairn_core::internal::workspace::bundle::{sync_one_pack, sync_workspace_packs};
use std::path::Path;

use cairn_core_base::services::{RealFileSystem, RealGitClient};

use std::collections::BTreeMap;

use tempfile::TempDir;
fn write(path: &Path, content: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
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

fn ships_service(repo: &Path, pack_id: &str, service: &str) -> bool {
    pack_lock::read_lock(repo, pack_id)
        .is_some_and(|lock| lock.item(PackItemKind::Service, service).is_some())
}
#[test]
fn desktop_automation_upgrade_installs_axon_only_for_selected_machines() {
    use cairn_config::fleet::MachineServiceKey;

    for enabled in [true, false] {
        let temp = TempDir::new().unwrap();
        let repo = temp.path().join("home");
        write(
                &repo.join("settings.yaml"),
                &format!("buildSlots:\n  desktopAutomation:\n    enabled: {enabled}\n    machines:\n      local: {{}}\n"),
            );
        sync_workspace_packs(
            &RealGitClient,
            &RealFileSystem,
            shipped_resources(),
            &repo,
            "1.0.0",
        )
        .unwrap();
        assert!(pack_lock::read_lock(&repo, "axon").is_none());
        migrate_desktop_automation(&RealGitClient, &RealFileSystem, &repo).unwrap();

        let key: MachineServiceKey = "axon/axon".parse().unwrap();
        let fleet = cairn_core::config::settings::load_fleet(&repo);
        let selection = fleet.machine_services.selection(&key, "local");
        assert_eq!(selection.is_some(), enabled);
        assert!(selection.is_none_or(|selected| selected.override_command().is_none()));
        assert_eq!(pack_lock::read_lock(&repo, "axon").is_some(), enabled);
        assert_eq!(ships_service(&repo, "axon", "axon"), enabled);
        assert!(
            !repo.join("services/axon").exists(),
            "a service is never mirrored into the workspace"
        );
        assert_eq!(repo.join("packs/axon/mcp.yaml").exists(), enabled);
        let before = snapshot_tree(&repo);
        assert!(
            migrate_desktop_automation(&RealGitClient, &RealFileSystem, &repo)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            snapshot_tree(&repo),
            before,
            "repeat migration writes nothing"
        );
    }
}
#[test]
fn an_already_migrated_axon_selection_installs_the_offered_pack() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    write(
        &repo.join("settings.yaml"),
        "buildSlots:\n  machineServices:\n    axon/axon:\n      machines:\n        local: {}\n",
    );
    sync_workspace_packs(
        &RealGitClient,
        &RealFileSystem,
        shipped_resources(),
        &repo,
        "1.0.0",
    )
    .unwrap();
    let settings = std::fs::read(repo.join("settings.yaml")).unwrap();
    migrate_desktop_automation(&RealGitClient, &RealFileSystem, &repo).unwrap();
    assert!(pack_lock::read_lock(&repo, "axon").is_some());
    assert!(ships_service(&repo, "axon", "axon"));
    assert_eq!(std::fs::read(repo.join("settings.yaml")).unwrap(), settings);
}
#[test]
fn an_installed_axon_pack_is_untouched_by_the_opt_in_migration() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    sync_one_pack(
        &RealGitClient,
        &RealFileSystem,
        shipped_resources(),
        &repo,
        "axon",
    )
    .unwrap();
    write(
        &repo.join("settings.yaml"),
        "buildSlots:\n  machineServices:\n    axon/axon:\n      machines:\n        local: {}\n",
    );
    let before = snapshot_tree(&repo);
    migrate_desktop_automation(&RealGitClient, &RealFileSystem, &repo).unwrap();
    assert_eq!(snapshot_tree(&repo), before);
}
