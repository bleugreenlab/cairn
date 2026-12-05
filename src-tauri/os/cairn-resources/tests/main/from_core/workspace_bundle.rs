//! Moved from cairn-core `workspace/bundle.rs` (`tests`).

use cairn_config::library::{LibraryRoots, Origin};
use cairn_core::config::pack;
use cairn_core::config::pack::lock as pack_lock;
use cairn_core::config::pack::PackItemKind;
use cairn_core::internal::services::{RealFileSystem, RealGitClient};
use cairn_core::internal::workspace::bundle::testing::*;
use cairn_core::internal::workspace::bundle::*;
use tempfile::TempDir;

/// The acceptance path, exercised against the packs this repository actually
/// ships rather than a fixture: a fresh workspace installs `core` only, read
/// in place under `packs/core/`, while `axon`, `matlab`, and `linear` wait
/// in the catalog. Fixtures can drift from the shipped tree; this cannot.
#[test]
fn the_shipped_packs_install_the_default_set_and_offer_the_rest() {
    cairn_core::config::secrets::mock_keychain::install();
    let src_tauri = shipped_resources();
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    let git = RealGitClient;
    let fs = RealFileSystem;

    sync_workspace_packs(&git, &fs, src_tauri, &repo, "1.0.0").unwrap();

    for path in [
        "agents/build.md",
        "recipes/build.yaml",
        "responses/conveyor.md",
        "routes/ambient-channel.yaml",
        "routes/github-mention.yaml",
        "routes/post-relevance.yaml",
        "skills/browser/SKILL.md",
        "workflows/fan-out/workflow.yaml",
    ] {
        assert!(
            repo.join("packs/core").join(path).exists(),
            "core must ship {path}"
        );
        assert!(!repo.join(path).exists(), "{path} is not copied out");
    }
    let core = pack_lock::read_lock(&repo, "core").expect("core lock");
    for id in ["ambient-channel", "github-mention", "post-relevance"] {
        assert!(
            core.item(PackItemKind::Route, id).is_some(),
            "core must record shipped route `{id}` as a pack item"
        );
    }
    assert!(
        !repo
            .join("packs/core/routes/followed-thread-stream.yaml")
            .exists(),
        "the retired route is not installed"
    );
    let roots = LibraryRoots::workspace(&repo);
    assert_eq!(
        cairn_core::config::agents::resolve_agent(&roots, "build")
            .unwrap()
            .origin,
        Origin::Pack { id: "core".into() }
    );

    // The optional packs are offered, not installed.
    assert!(pack_lock::read_lock(&repo, "matlab").is_none());
    assert!(pack_lock::read_lock(&repo, "linear").is_none());
    assert!(pack_lock::read_lock(&repo, "axon").is_none());
    let library = cairn_core::internal::library::LibraryContext::configured();
    let catalog = cairn_resources::testing::packs::read_packs(
        &repo,
        &library,
        &cairn_core::config::machine_services::MachineServiceSnapshot::empty(),
        None,
    );
    assert!(catalog.contains("`matlab`"), "{catalog}");
    assert!(catalog.contains("`linear`"), "{catalog}");
    let installed: std::collections::BTreeSet<_> = pack_lock::installed_packs(&repo)
        .into_iter()
        .map(|pack| pack.id)
        .collect();
    assert_eq!(
        installed,
        std::collections::BTreeSet::from(["core".to_string()]),
        "only core is installed on a fresh workspace"
    );

    // Installing matlab lands its skill AND its MCP definition.
    sync_one_pack(&git, &fs, src_tauri, &repo, "matlab").unwrap();
    assert!(repo.join("packs/matlab/skills/matlab/SKILL.md").exists());
    assert!(repo
        .join("packs/matlab/skills/matlab/scripts/inspect-mat.py")
        .exists());
    assert!(repo.join("packs/matlab/mcp.yaml").exists());

    // Installing linear lands nothing but a connector and its OAuth config.
    sync_one_pack(&git, &fs, src_tauri, &repo, "linear").unwrap();
    let layer = pack::mcp::load_pack_mcp_servers(&repo);
    let linear = &layer["linear"];
    assert_eq!(linear.pack_id, "linear");
    assert_eq!(linear.config.transport, "http");
    assert!(linear.config.oauth.is_some());

    let entries = cairn_core::config::mcp_servers::workspace_mcp_entries(
        &repo,
        &cairn_core::config::machine_services::MachineServiceSnapshot::empty(),
    );
    assert_eq!(entries["linear"].origin, "pack:linear");
    assert_eq!(entries["matlab"].origin, "pack:matlab");
    assert!(entries["linear"].not_ready.is_some());

    // Uninstalling gives the workspace back exactly what it had.
    uninstall_pack(&git, &fs, &repo, "matlab").unwrap();
    assert!(!repo.join("packs/matlab/skills").exists());
    assert!(pack_lock::read_lock(&repo, "matlab").is_none());
    assert!(!cairn_core::config::mcp_servers::workspace_mcp_entries(
        &repo,
        &cairn_core::config::machine_services::MachineServiceSnapshot::empty()
    )
    .contains_key("matlab"));
}
