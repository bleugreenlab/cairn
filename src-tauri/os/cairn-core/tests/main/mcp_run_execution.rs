use crate::mcp_run_execution_fixtures::*;

use std::process::Command;

use tempfile::TempDir;

fn binary_available(bin: &str) -> bool {
    Command::new(bin)
        .arg("--version")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

#[test]
fn a_runner_installed_ancestor_tree_resolves_a_bare_specifier() {
    if !binary_available("bun") {
        eprintln!(
            "skipping a_runner_installed_ancestor_tree_resolves_a_bare_specifier: bun not resolvable"
        );
        return;
    }
    let temp = TempDir::new().unwrap();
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

    let updated = store::set_bindings(db, &second.id, second.generation, &bindings)
        .await
        .expect("gen 2 bindings");
    assert_eq!(updated, 1);
}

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

    store::mark_exited(db, &first.id, first.generation, ReplExitReason::Closed)
        .await
        .expect("stop gen 1");
    let second = store::begin(db, &ctx.job_id, None, "lex", ReplLang::Python, &[])
        .await
        .expect("resume");
    assert_eq!(second.generation, 2);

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

    let updated = store::mark_exited(db, &second.id, second.generation, ReplExitReason::Closed)
        .await
        .expect("close gen 2");
    assert_eq!(updated, 1);
}
