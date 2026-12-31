use cairn_config::library::{LibraryRoots, Origin};
use cairn_core::config::pack;
use cairn_core::config::pack::lock as pack_lock;
use cairn_core::config::pack::PackItemKind;
use cairn_core::internal::workspace::bundle::testing::*;
use cairn_core::internal::workspace::bundle::*;
use cairn_core_base::services::{RealFileSystem, RealGitClient};
use tempfile::TempDir;

#[test]
fn the_shipped_packs_install_the_default_set_and_offer_the_rest() {
    cairn_core::security::secret_store::open_for_test();
    let src_tauri = shipped_resources();
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("home");
    let git = RealGitClient;
    let fs = RealFileSystem;

    sync_workspace_packs(&git, &fs, src_tauri, &repo, "1.0.0").unwrap();

    for path in [
        "agents/agent.md",
        "agents/review.md",
        "responses/conveyor.md",
        "routes/github-mention.yaml",
        "routes/post-relevance.yaml",
        "skills/browser/SKILL.md",
        "skills/delegation/SKILL.md",
        "workflows/fan-out/workflow.yaml",
    ] {
        assert!(
            repo.join("packs/core").join(path).exists(),
            "core must ship {path}"
        );
        assert!(!repo.join(path).exists(), "{path} is not copied out");
    }
    let core = pack_lock::read_lock(&repo, "core").expect("core lock");
    for id in ["github-mention", "post-relevance"] {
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
    assert!(core.item(PackItemKind::Route, "ambient-channel").is_none());
    assert!(!repo.join("packs/core/routes/ambient-channel.yaml").exists());
    let roots = LibraryRoots::workspace(&repo);
    assert_eq!(
        cairn_core::config::agents::resolve_agent(&roots, "agent")
            .unwrap()
            .origin,
        Origin::Pack { id: "core".into() }
    );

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

    sync_one_pack(&git, &fs, src_tauri, &repo, "matlab").unwrap();
    assert!(repo.join("packs/matlab/skills/matlab/SKILL.md").exists());
    assert!(repo
        .join("packs/matlab/skills/matlab/scripts/inspect-mat.py")
        .exists());
    assert!(repo.join("packs/matlab/mcp.yaml").exists());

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

    uninstall_pack(&git, &fs, &repo, "matlab").unwrap();
    assert!(!repo.join("packs/matlab/skills").exists());
    assert!(pack_lock::read_lock(&repo, "matlab").is_none());
    assert!(!cairn_core::config::mcp_servers::workspace_mcp_entries(
        &repo,
        &cairn_core::config::machine_services::MachineServiceSnapshot::empty()
    )
    .contains_key("matlab"));
}

#[tokio::test]
async fn a_project_without_the_coding_bundle_reads_the_merged_skills() {
    use crate::callback_fixtures::read_resource_as_run;
    use crate::common;

    const RUN: &str = "run-knowledge-only";
    let (temp, db, orch, repo) = common::project_resource_fixture("proj").await;
    sync_one_pack(
        &RealGitClient,
        &RealFileSystem,
        shipped_resources(),
        &common::config_dir(&temp),
        "core",
    )
    .unwrap();
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::write(
        repo.join(".cairn/config.yaml"),
        "contextualPackages:\n  bundles: [knowledge]\n",
    )
    .unwrap();
    common::seed_authenticated_thread_run(&db, "project-proj", "reader", RUN).await;

    let coding = read_resource_as_run(&orch, "cairn://skills/git-workflow", Some(RUN)).await;
    assert!(coding.contains("Skill not found"), "{coding}");
    for (uri, expected) in [
        (
            "cairn://skills/diagram-authoring/references/native-reports.md",
            "## Rules for a cairn-view",
        ),
        ("cairn://skills/delegation", "## Writing the brief"),
    ] {
        let body = read_resource_as_run(&orch, uri, Some(RUN)).await;
        assert!(body.contains(expected), "{uri}: {body}");
    }
}
