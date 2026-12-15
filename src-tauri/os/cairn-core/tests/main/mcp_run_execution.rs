use crate::mcp_run_execution_fixtures::*;

use std::process::Command;

use tempfile::TempDir;

/// Whether an interpreter binary resolves on the test PATH, so a minimal CI
/// image without bun / python3 self-skips these code-item tests rather than
/// failing (mirroring the `jj_bin` skip pattern).
fn binary_available(bin: &str) -> bool {
    Command::new(bin)
        .arg("--version")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

/// The other half of the resolution story, and the one the runner-owned SDK
/// depends on: a checkout with NO `node_modules` of its own resolves a bare
/// `@cairn/sdk` from the Cairn-owned tree installed ABOVE it. That upward walk
/// is bun's, not ours -- which is exactly why it is worth a test. A bun release
/// that stopped walking would not fail loudly here; it would silently return
/// this promise to the broken state the field reported it in.
///
/// The same fixture pins the precedence rule, because precedence is the reason
/// placement was chosen over a resolver hook: a project that genuinely depends
/// on the SDK has its own copy NEARER the importer, so it wins by the resolution
/// algorithm rather than by code of ours that could get it wrong.
#[test]
fn a_runner_installed_ancestor_tree_resolves_a_bare_specifier() {
    if !binary_available("bun") {
        eprintln!(
            "skipping a_runner_installed_ancestor_tree_resolves_a_bare_specifier: bun not resolvable"
        );
        return;
    }
    let temp = TempDir::new().unwrap();
    // Mirror a real cell coordinate: `<root>/build-slots/<project>/slot-N`.
    let checkout = temp.path().join("build-slots/demo/slot-1");
    std::fs::create_dir_all(&checkout).unwrap();

    let package = |marker: &str| {
        vec![
            cairn_common::wire_vocabulary::ResidentRuntimeAsset {
                path: "@cairn/sdk/package.json".into(),
                data: br#"{"name":"@cairn/sdk","type":"module","exports":{".":"./index.ts"}}"#
                    .to_vec(),
            },
            cairn_common::wire_vocabulary::ResidentRuntimeAsset {
                path: "@cairn/sdk/index.ts".into(),
                data: format!("export const marker = \"{marker}\";\n").into_bytes(),
            },
        ]
    };

    let parent = cairn_common::runtime::shared_runtime_parent(&checkout)
        .expect("a build-slot checkout has a Cairn-owned parent");
    let assets = package("ANCESTOR_SDK");
    let version = cairn_common::runtime::assets_version(&assets);
    let root = cairn_common::runtime::install_shared_runtime(&parent, &assets, &version).unwrap();
    assert_eq!(root, temp.path().join("build-slots/demo/node_modules"));

    let resolve = || {
        let output = Command::new("bun")
            .args([
                "-e",
                "import { marker } from \"@cairn/sdk\"; console.log(marker)",
            ])
            .current_dir(&checkout)
            .output()
            .unwrap();
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    };

    let from_ancestor = resolve();
    assert!(
        from_ancestor.contains("ANCESTOR_SDK"),
        "a checkout with no node_modules of its own must resolve the runner tree above it: {from_ancestor}"
    );

    // Now give the checkout its own copy, as a project that really depends on
    // the SDK would have after installing its dependencies.
    let local = checkout.join("node_modules/@cairn/sdk");
    std::fs::create_dir_all(&local).unwrap();
    for asset in package("PROJECT_SDK") {
        let name = asset.path.rsplit('/').next().unwrap();
        std::fs::write(local.join(name), &asset.data).unwrap();
    }

    let from_project = resolve();
    assert!(
        from_project.contains("PROJECT_SDK"),
        "a project's own node_modules is nearer the importer and must win: {from_project}"
    );
}

// A namespace snapshot from a superseded generation must not be painted onto the
// live one. A send can receive its response and then be delayed before
// `set_bindings`; a close-plus-resume in that window installs the next generation
// with bindings cleared, and an unfenced write would make the fresh interpreter
// report variables it does not have — confidently wrong, which is worse than
// reporting nothing. Deterministic: it drives the ordering directly.
#[tokio::test]
async fn a_stale_binding_snapshot_cannot_land_on_a_resumed_generation() {
    use cairn_core::internal::callback::repl_lang::ReplLang;
    use cairn_core::internal::execution::repl::store::{self, ReplExitReason};
    use cairn_core::internal::execution::repl::ReplBinding;

    let run_id = "run-repl-stale-bindings";
    let (_temp, _db, orch, cwd) = setup_without_executor(run_id).await;
    let ctx = repl_ctx(run_id, &cwd);
    let db = &orch.db.local;

    let first = store::begin(db, &ctx.job_id, None, "lex", ReplLang::Python, &[])
        .await
        .expect("create");
    let bindings = vec![ReplBinding {
        name: "df".into(),
        kind: "DataFrame".into(),
        info: Some("len 1000".into()),
    }];
    store::set_bindings(db, &first.id, first.generation, &bindings)
        .await
        .expect("gen 1 bindings");
    assert_eq!(
        store::load(db, &ctx.job_id, "lex")
            .await
            .expect("load")
            .expect("row")
            .bindings
            .len(),
        1
    );

    // Generation 1 ends and generation 2 resumes, which clears the namespace.
    store::mark_exited(db, &first.id, first.generation, ReplExitReason::Closed)
        .await
        .expect("stop gen 1");
    let second = store::begin(db, &ctx.job_id, None, "lex", ReplLang::Python, &[])
        .await
        .expect("resume");
    assert_eq!(second.generation, 2);
    assert!(
        second.bindings.is_empty(),
        "a resumed generation starts with an empty namespace"
    );

    // The delayed send from generation 1 finally writes its snapshot.
    let updated = store::set_bindings(db, &first.id, first.generation, &bindings)
        .await
        .expect("stale snapshot");
    assert_eq!(updated, 0, "a stale generation must update no rows");
    assert!(
        store::load(db, &ctx.job_id, "lex")
            .await
            .expect("load")
            .expect("row")
            .bindings
            .is_empty(),
        "the resumed generation must not inherit a dead generation's namespace"
    );

    // The owning generation still records its own namespace.
    let updated = store::set_bindings(db, &second.id, second.generation, &bindings)
        .await
        .expect("gen 2 bindings");
    assert_eq!(updated, 1);
}

// A teardown that resolves after a resume must not declare the LIVE generation
// dead. This is the invariant behind the `generation` guard on `mark_exited`:
// stopping a child yields, and a resume can install the next generation in that
// window, so an update keyed only by `repl_id` would mark the replacement exited.
// Fully deterministic — it drives the two orderings directly rather than racing.
#[tokio::test]
async fn a_stale_teardown_cannot_mark_a_resumed_generation_exited() {
    use cairn_core::internal::callback::repl_lang::ReplLang;
    use cairn_core::internal::execution::repl::store::{self, ReplExitReason, ReplRowStatus};

    let run_id = "run-repl-stale-exit";
    let (_temp, _db, orch, cwd) = setup_without_executor(run_id).await;
    let ctx = repl_ctx(run_id, &cwd);
    let db = &orch.db.local;

    let first = store::begin(db, &ctx.job_id, None, "lex", ReplLang::Python, &[])
        .await
        .expect("create");
    assert_eq!(first.generation, 1);

    // Generation 1 stops, and generation 2 is resumed while its teardown is still
    // in flight (the `stop_and_release` await window).
    store::mark_exited(db, &first.id, first.generation, ReplExitReason::Closed)
        .await
        .expect("stop gen 1");
    let second = store::begin(db, &ctx.job_id, None, "lex", ReplLang::Python, &[])
        .await
        .expect("resume");
    assert_eq!(second.generation, 2);

    // The stale teardown finally lands, still carrying generation 1.
    let updated = store::mark_exited(db, &first.id, first.generation, ReplExitReason::Closed)
        .await
        .expect("stale teardown");
    assert_eq!(updated, 0, "a stale generation must update no rows");

    let row = store::load(db, &ctx.job_id, "lex")
        .await
        .expect("load")
        .expect("row");
    assert_eq!(
        row.status,
        ReplRowStatus::Running,
        "the resumed generation must still be live"
    );
    assert_eq!(row.generation, 2);
    assert_eq!(row.exit_reason, None);

    // The owning generation still closes it correctly.
    let updated = store::mark_exited(db, &second.id, second.generation, ReplExitReason::Closed)
        .await
        .expect("close gen 2");
    assert_eq!(updated, 1);
}
