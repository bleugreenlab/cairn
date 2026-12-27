use cairn_core::internal::orchestrator::base_advance::*;
use cairn_core::internal::orchestrator::conflict_session::MarkerState;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

struct Fixture {
    _home: TempDir,
    _repo: TempDir,
    workspaces: TempDir,
    jj: cairn_core_base::jj::JjEnv,
    store: PathBuf,
}

fn fixture(bin: &str) -> Fixture {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    let workspaces = tempfile::tempdir().unwrap();
    let registry = repo
        .path()
        .join("src-tauri/os/cairn-db/src/storage/migrations.rs");
    std::fs::create_dir_all(registry.parent().unwrap()).unwrap();
    std::fs::create_dir_all(repo.path().join("src-tauri/turso_migrations")).unwrap();
    std::fs::create_dir_all(repo.path().join(".cairn")).unwrap();
    std::fs::write(
        repo.path().join(".cairn/config.yaml"),
        "landing:\n  merge:\n    - paths: [src-tauri/os/cairn-db/src/storage/migrations.rs, src-tauri/**/mod.rs]\n      kind: ordered-set\n",
    )
    .unwrap();
    std::fs::write(
        registry,
        "fn migrations() {\n    vec![\n        migration!(\"0227_before\"),\n        migration!(\"0229_after\"),\n    ];\n}\n",
    ).unwrap();
    for stem in ["0227_before", "0229_after"] {
        std::fs::write(
            repo.path()
                .join(format!("src-tauri/turso_migrations/{stem}.sql")),
            format!("-- {stem}\n"),
        )
        .unwrap();
    }
    let git = |args: &[&str]| {
        let out = cairn_core::internal::env::git()
            .args(args)
            .current_dir(repo.path())
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["config", "user.email", "tests@cairn.local"]);
    git(&["config", "user.name", "Cairn tests"]);
    git(&["add", "-A"]);
    git(&["commit", "-q", "-m", "base"]);

    let jj = cairn_core_base::jj::environment(bin, home.path());
    let store = cairn_core_base::jj::project_store_dir(home.path(), repo.path());
    cairn_core_base::jj::ensure_project_store(&jj, &store, repo.path()).unwrap();
    Fixture {
        _home: home,
        _repo: repo,
        workspaces,
        jj,
        store,
    }
}

fn add_migration(workspace: &Path, stem: &str) {
    std::fs::write(
        workspace.join(format!("src-tauri/turso_migrations/{stem}.sql")),
        format!("-- {stem}\n"),
    )
    .unwrap();
    let path = workspace.join("src-tauri/os/cairn-db/src/storage/migrations.rs");
    let registry = std::fs::read_to_string(&path).unwrap();
    std::fs::write(
        path,
        registry.replace(
            "        migration!(\"0229_after\"),",
            &format!("        migration!(\"{stem}\"),\n        migration!(\"0229_after\"),"),
        ),
    )
    .unwrap();
}

fn text_at(fx: &Fixture, revision: &str, path: &str) -> String {
    String::from_utf8(cairn_core_base::jj::file_show(&fx.jj, &fx.store, revision, path).unwrap())
        .unwrap()
}

fn set_main(fx: &Fixture, revision: &str) {
    fx.jj
        .run(
            &fx.store,
            &[
                "bookmark",
                "set",
                "main",
                "-r",
                revision,
                "--ignore-working-copy",
            ],
            "advance main",
        )
        .unwrap();
}

#[test]
#[serial_test::serial(jj)]
fn sibling_insertions_into_one_registry_list_prove_a_clean_structural_merge() {
    let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
        return;
    };
    let fx = fixture(&bin);
    let registry = "src-tauri/os/cairn-db/src/storage/migrations.rs";
    let workspace = |name: &str, bookmark: &str| {
        let path = fx.workspaces.path().join(name);
        cairn_core_base::jj::add_workspace(&fx.jj, &fx.store, &path, bookmark, "main", None)
            .unwrap();
        path
    };
    let land = |name: &str, stem: &str| {
        let bookmark = format!("agent/registry-{name}");
        let path = workspace(name, &bookmark);
        add_migration(&path, stem);
        cairn_core_base::jj::seal(&fx.jj, &path, name, None).unwrap();
        set_main(
            &fx,
            &cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &bookmark).unwrap(),
        );
    };
    let replay = |branch: &str| {
        let snapshot =
            cairn_core_base::jj::capture_branch_advance(&fx.store, branch, "main").unwrap();
        let Err(cairn_core_base::jj::AdvanceComputeError::Conflict(diagnostic)) =
            cairn_core_base::jj::compute_branch_advance(
                &fx.jj,
                snapshot,
                None,
                std::time::Duration::from_secs(60),
            )
        else {
            panic!("insertions at one place in one list must conflict line-wise")
        };
        let plan = prepare_structural_merge(
            &fx.jj,
            &fx.store,
            &diagnostic,
            &ReplayBaseline::fork_only(diagnostic.base.as_deref().unwrap()),
            &cairn_core::internal::orchestrator::landing::merge_rules_at(
                &cairn_config::project_source::ProjectConfigSource::InTree {
                    checkout: &fx.store,
                },
                &fx.jj,
                &fx.store,
                "main",
            ),
            &|_| false,
        )
        .unwrap()
        .expect("the declared list merge settles it");
        assert_eq!(plan.paths, vec![registry.to_string()]);
        let [cairn_core::internal::orchestrator::landing::bind::FileEdit::Rewrite {
            content, ..
        }] = plan.edits.as_slice()
        else {
            panic!("one proven rewrite of the registry")
        };
        content.clone()
    };
    let entries = |text: &str| -> Vec<String> {
        text.lines()
            .filter_map(|line| line.trim().strip_prefix("migration!(\""))
            .filter_map(|rest| rest.strip_suffix("\"),"))
            .map(ToOwned::to_owned)
            .collect()
    };

    let branch = "agent/registry-branch";
    let branch_ws = workspace("branch", branch);
    add_migration(&branch_ws, "0230_branch");
    cairn_core_base::jj::seal(&fx.jj, &branch_ws, "branch migration", None).unwrap();

    land("first", "0228_first");
    let once = replay(branch);
    assert!(
        cairn_vcs::parse_gate::parse_failure(registry, &once).is_none(),
        "{once}"
    );
    assert_eq!(
        entries(&once),
        ["0227_before", "0228_first", "0230_branch", "0229_after"]
    );
}

#[test]
#[serial_test::serial(jj)]
fn unregistered_real_store_conflict_is_declined_unchanged() {
    let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
        return;
    };
    let fx = fixture(&bin);
    let destination_branch = "agent/outside-destination";
    let branch = "agent/outside-branch";
    let destination_ws = fx.workspaces.path().join("outside-destination");
    let branch_ws = fx.workspaces.path().join("outside-branch");
    cairn_core_base::jj::add_workspace(
        &fx.jj,
        &fx.store,
        &destination_ws,
        destination_branch,
        "main",
        None,
    )
    .unwrap();
    cairn_core_base::jj::add_workspace(&fx.jj, &fx.store, &branch_ws, branch, "main", None)
        .unwrap();
    std::fs::write(destination_ws.join("outside.txt"), "destination\n").unwrap();
    cairn_core_base::jj::seal(&fx.jj, &destination_ws, "destination outside edit", None).unwrap();
    std::fs::write(branch_ws.join("outside.txt"), "branch\n").unwrap();
    cairn_core_base::jj::seal(&fx.jj, &branch_ws, "branch outside edit", None).unwrap();
    let pre_tip = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, branch).unwrap();
    let destination =
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, destination_branch).unwrap();
    set_main(&fx, &destination);

    let snapshot = cairn_core_base::jj::capture_branch_advance(&fx.store, branch, "main").unwrap();
    let Err(cairn_core_base::jj::AdvanceComputeError::Conflict(diagnostic)) =
        cairn_core_base::jj::compute_branch_advance(
            &fx.jj,
            snapshot,
            None,
            std::time::Duration::from_secs(60),
        )
    else {
        panic!("outside path must conflict")
    };
    assert_eq!(diagnostic.conflicting_paths(), vec!["outside.txt"]);
    assert!(prepare_structural_merge(
        &fx.jj,
        &fx.store,
        &diagnostic,
        &ReplayBaseline::fork_only(diagnostic.base.as_deref().unwrap()),
        &cairn_core::internal::orchestrator::landing::merge_rules_at(
            &cairn_config::project_source::ProjectConfigSource::InTree {
                checkout: &fx.store,
            },
            &fx.jj,
            &fx.store,
            "main",
        ),
        &|_| false,
    )
    .unwrap()
    .is_none());
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, branch).as_deref(),
        Some(pre_tip.as_str())
    );
    assert_eq!(text_at(&fx, branch, "outside.txt"), "branch\n");
}

#[test]
#[serial_test::serial(jj)]
fn a_module_both_sides_added_is_placed_by_a_statement_and_never_aborts_the_carry() {
    use cairn_core::internal::orchestrator::conflict_session::{
        assess_session_tip_exhaustively, decide_replay, ReplayDecision, ReplayScope, RestoreProof,
    };
    let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
        return;
    };
    let fx = fixture(&bin);
    let added = "src-tauri/os/search/mod.rs";
    let edited = "src-tauri/turso_migrations/0227_before.sql";
    let main_module = "pub mod resource;\npub mod sql;\n\npub fn limit() -> usize {\n    10\n}\n";
    let branch_module = main_module.replace("    10", "    limits.read");
    let write = |workspace: &Path, path: &str, content: &str| {
        let file = workspace.join(path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, content).unwrap();
    };
    let fork = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let (branch, incoming) = ("agent/added-branch", "agent/added-main");
    let branch_ws = fx.workspaces.path().join("added-branch");
    let main_ws = fx.workspaces.path().join("added-main");
    cairn_core_base::jj::add_workspace(&fx.jj, &fx.store, &branch_ws, branch, "main", None)
        .unwrap();
    cairn_core_base::jj::add_workspace(&fx.jj, &fx.store, &main_ws, incoming, "main", None)
        .unwrap();
    write(&main_ws, added, main_module);
    write(&main_ws, edited, "-- 0227_before\n-- main\n");
    cairn_core_base::jj::seal(&fx.jj, &main_ws, "main adds the module", None).unwrap();
    let theirs = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, incoming).unwrap();
    set_main(&fx, &theirs);
    write(&branch_ws, added, &branch_module);
    write(&branch_ws, edited, "-- 0227_before\n-- main\n-- branch\n");
    cairn_core_base::jj::seal(&fx.jj, &branch_ws, "resolve against main", None).unwrap();
    let tip = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, branch).unwrap();

    let mut session = cairn_core::internal::orchestrator::conflict_session::ConflictSession {
        intent_id: "intent".to_string(),
        bookmark: branch.to_string(),
        project_id: "project".to_string(),
        store_path: fx.store.to_string_lossy().into_owned(),
        target_branch: "main".to_string(),
        destination_commit: theirs.clone(),
        diagnostic_version:
            cairn_core::internal::orchestrator::conflict_session::CONFLICT_DIAGNOSTIC_VERSION,
        condition: cairn_core_base::jj::ConflictCondition::ContentConflict
            .as_str()
            .to_string(),
        base: Some(fork),
        ours: Some(tip.clone()),
        theirs: Some(theirs.clone()),
        conflicted_tip: None,
        incoming: Default::default(),
        marker_state: MarkerState::NotMaterialized,
        marker_diagnostic: None,
        resolution_state: Some("open".to_string()),
        updated_at: 0,
        replay_requested_at: None,
        files: [added, edited]
            .into_iter()
            .map(
                |path| cairn_core::internal::orchestrator::conflict_session::SessionFile {
                    path: path.to_string(),
                    status: "M".to_string(),
                    classification: cairn_core_base::jj::IncomingClassification::Conflicting
                        .as_str()
                        .to_string(),
                    marker_disposition: None,
                },
            )
            .collect(),
        resolution_basis: Default::default(),
        replay_requested_tip: Some(tip.clone()),
        replay_requested_destination: Some(theirs.clone()),
        heal_refusal: None,
    };

    let RestoreProof::Assessed(unstated) =
        assess_session_tip_exhaustively(&fx.jj, &fx.store, &session, None, ReplayScope::Carry)
    else {
        panic!("the tip is assessable")
    };
    assert_eq!(unstated.unresolved, vec![added.to_string()]);
    let route = unstated.what_resolves("cairn:~/rebase");
    assert!(
        route.contains("both added this file") && route.contains("drop_incoming_reason"),
        "{route}"
    );
    assert!(
        !route.contains(&format!("view=merged&file={added}")),
        "{route}"
    );
    let in_tree = cairn_config::project_source::ProjectConfigSource::InTree {
        checkout: &fx.store,
    };
    let plan = plan_resolution_carry(&fx.jj, &fx.store, &session, &theirs, &tip, &in_tree)
        .expect("one path's missing fork version never aborts the plan");
    assert_eq!(
        plan.refused
            .iter()
            .map(|(path, _)| path.as_str())
            .collect::<Vec<_>>(),
        vec![added]
    );
    assert!(
        plan.refused[0].1.contains("drop_incoming_reason"),
        "{}",
        plan.refused[0].1
    );
    assert_eq!(
        plan.carry.paths,
        vec![(
            edited.to_string(),
            cairn_core_base::jj::CarriedContent::FromTip
        )]
    );

    let reason = "search/mod.rs is main's module with ReadLimits threaded through";
    let proof = assess_session_tip_exhaustively(
        &fx.jj,
        &fx.store,
        &session,
        Some(reason),
        ReplayScope::Carry,
    );
    assert_eq!(decide_replay(&proof, Some(reason)), ReplayDecision::Proceed);
    let RestoreProof::Assessed(stated) = proof else {
        panic!("the tip is assessable")
    };
    assert_eq!(stated.newly_attested, vec![added.to_string()]);
    session.resolution_basis.extend(stated.attested);
    let plan = plan_resolution_carry(&fx.jj, &fx.store, &session, &theirs, &tip, &in_tree).unwrap();
    assert!(plan.refused.is_empty(), "{}", plan.describe_refusals());
    let snapshot = cairn_core_base::jj::capture_branch_advance(&fx.store, branch, "main").unwrap();
    let candidate = cairn_core_base::jj::compute_branch_advance(
        &fx.jj,
        snapshot,
        Some(&plan.carry),
        std::time::Duration::from_secs(60),
    )
    .unwrap();
    cairn_core_base::jj::install_branch_advance_exported(&fx.jj, candidate)
        .unwrap()
        .export
        .unwrap();
    assert_eq!(text_at(&fx, branch, added), branch_module);
    assert_eq!(text_at(&fx, branch, edited), text_at(&fx, &tip, edited));
    assert!(cairn_core_base::jj::commits_contained_in(
        &fx.jj,
        &fx.store,
        std::slice::from_ref(&theirs),
        &cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, branch).unwrap()
    )
    .unwrap()
    .contains(&theirs));
}
