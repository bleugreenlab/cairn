//! Which of an agent's ad hoc Rust compiles are provably the narrow memory
//! class.
//!
//! An agent's batch item is learned under its own command identity
//! (`resource_profiles::ad_hoc_identity`), and until that identity has measured
//! itself it is priced on its command class's suite, whose stand-in is the
//! largest compile the class has run: a cairn-core build (cairn/8490). A
//! compile that selects only crates whose test build provably reaches none of
//! the heavy crates is placed and learned under the narrow class suite instead
//! (`class:<class>:narrow`), which stands on what narrow compiles measured.
//! The proof is the one a configured check's related run gets
//! (`narrowMemoryClass` in docs/checks.md): the project's declaration, judged
//! against the crate graph of the commit the batch runs at. Anything not
//! provable keeps the heavy class.

use std::collections::BTreeSet;
use std::path::Path;

use cairn_common::executor_protocol::{ProcessBatchExecution, ProcessBatchItem};

use crate::config::project_settings::NarrowMemoryClass;
use crate::execution::inputs::{TreeBlobs, TreeSnapshot};
use cairn_fleet::check_declaration::CompileClosure;

use cairn_fleet::check_declaration::item_command;

/// Flags of a selecting compile that take a value and do not change which
/// workspace crates it builds.
const VALUED_FLAGS: &[&str] = &[
    "--test",
    "--bin",
    "--example",
    "--bench",
    "--features",
    "-F",
    "--jobs",
    "-j",
    "--target",
    "--target-dir",
    "--message-format",
    "--color",
    // nextest's, which `bun run test:rust` hands its arguments to.
    "-E",
    "--filterset",
    "--filter-expr",
    "--status-level",
    "--final-status-level",
    "--no-tests",
    "--partition",
    "--test-threads",
    "--retries",
    "--run-ignored",
];

/// Flags of a selecting compile that take no value and do not change which
/// workspace crates it builds.
const SWITCHES: &[&str] = &[
    "--lib",
    "--bins",
    "--tests",
    "--examples",
    "--benches",
    "--all-targets",
    "--doc",
    "--no-run",
    "--no-fail-fast",
    "--all-features",
    "--no-default-features",
    "--locked",
    "--frozen",
    "--offline",
    "--quiet",
    "-q",
    "--verbose",
    "-v",
    "-vv",
    "--keep-going",
    "--no-capture",
    "--nocapture",
    "--ignore-default-filter",
];

/// The manifests a selecting compile may name: the workspace's, from the
/// repository root or from the workspace root.
const WORKSPACE_MANIFESTS: &[&str] = &[
    "src-tauri/Cargo.toml",
    "./src-tauri/Cargo.toml",
    "Cargo.toml",
];

#[derive(Debug, PartialEq, Eq)]
enum Selection {
    Packages(BTreeSet<String>),
    Workspace,
}

/// The workspace packages a Rust compile selects, when the command
/// is provably that one compile of exactly them: `cargo build`, `cargo test`,
/// `cargo check`, `cargo clippy`, or `bun run test:rust` (its targeted form, which builds what
/// it selects and prepares the app's prerequisites only for a build that
/// reaches the app crate).
///
/// `None` for anything else: a line that is not one literal command (a second
/// command after `&&`, `;` or a pipe, a substitution, a variable, an
/// environment assignment other than a literal build-jobs count), no package or workspace selection,
/// `--exclude`, a release or other profile, a toolchain override, a manifest
/// that is not the workspace's, a package spec that is not a plain name, or
/// any flag this does not know to leave the build's crates alone. Everything
/// after a bare `--` belongs to the test binary (or clippy's lints) and is not
/// read.
fn selection(command: &str) -> Option<Selection> {
    let command = command.trim();
    let workspace_command = command.strip_prefix("cd src-tauri &&");
    let command = workspace_command.unwrap_or(command).trim_start();
    let command = match command.strip_prefix("CARGO_BUILD_JOBS=") {
        Some(assignment) => {
            let (count, rest) = assignment.split_once([' ', '\t'])?;
            if !count.bytes().all(|byte| byte.is_ascii_digit()) || count.parse::<u32>().ok()? == 0 {
                return None;
            }
            rest.trim_start()
        }
        None => command,
    };
    let argv = cairn_common::shell_words::literal_argv(command)?;
    if workspace_command.is_some() && argv.first()?.as_str() != "cargo" {
        return None;
    }
    let words: Vec<&str> = argv.iter().map(String::as_str).collect();
    let build = words.starts_with(&["cargo", "build"]);
    let flags: &[&str] = match words.as_slice() {
        ["cargo", "build" | "test" | "check" | "clippy", rest @ ..] => rest,
        ["bun", "run", "test:rust", "suite", rest @ ..] => rest,
        ["bun", "run", "test:rust" | "test:rust:full", rest @ ..] => rest,
        _ => return None,
    };
    let mut packages = BTreeSet::new();
    let mut workspace = false;
    let mut words = flags.iter().copied();
    while let Some(word) = words.next() {
        if build && !word.starts_with('-') {
            return None;
        }
        if word == "--" {
            if build {
                return None;
            }
            break;
        }
        if !word.starts_with('-') {
            // A test-name filter.
            continue;
        }
        let (flag, attached) = match word.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => (flag, Some(value)),
            _ => match word {
                short if short.len() > 2 && !short.starts_with("--") && short != "-vv" => {
                    (&short[..2], Some(&short[2..]))
                }
                _ => (word, None),
            },
        };
        let mut value = || attached.or_else(|| words.next());
        match flag {
            "-p" | "--package" => {
                let name = value()?;
                let plain = !name.is_empty()
                    && name
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
                if !plain {
                    return None;
                }
                packages.insert(name.to_string());
            }
            "--workspace" | "--all" if attached.is_none() => workspace = true,
            "--manifest-path" => {
                if !WORKSPACE_MANIFESTS.contains(&value()?) {
                    return None;
                }
            }
            _ if VALUED_FLAGS.contains(&flag) => {
                value()?;
            }
            _ if SWITCHES.contains(&flag) && attached.is_none() => {}
            _ => return None,
        }
    }
    if workspace {
        Some(Selection::Workspace)
    } else {
        (!packages.is_empty()).then_some(Selection::Packages(packages))
    }
}

/// The packages each item selects, index-aligned with `items`: `None` for an
/// item whose identity its submitter set (a configured check carries its own
/// split), whose command is not one plain selecting compile, or that is a
/// shell item with positional arguments its text does not show.
fn selections(items: &[ProcessBatchItem]) -> Vec<Option<Selection>> {
    items
        .iter()
        .map(|item| {
            let shown = !matches!(item.execution, ProcessBatchExecution::NativeShell)
                || item.args.len() == 1;
            if item.command_resource_identity.is_some() || !shown {
                return None;
            }
            selection(&item_command(item))
        })
        .collect()
}

/// Each item's compile closure verdict at the tree of `snapshot`, index-aligned with
/// `items`.
pub(super) fn classify(
    items: &[ProcessBatchItem],
    declaration: &NarrowMemoryClass,
    snapshot: &TreeSnapshot<'_>,
) -> Vec<CompileClosure> {
    selections(items)
        .into_iter()
        .map(|selection| match selection {
            Some(Selection::Packages(packages)) => {
                crate::execution::inputs::selection_closure(snapshot, declaration, Some(&packages))
            }
            Some(Selection::Workspace) => {
                crate::execution::inputs::selection_closure(snapshot, declaration, None)
            }
            None => CompileClosure::Unprovable,
        })
        .collect()
}

/// Each item's memory class, index-aligned with `items`, for a batch that runs
/// at `commit`, read from the project's store at `store`. Every item is unprovable
/// when none selects packages or the workspace (and then nothing is read), when there is no
/// store, or when the commit's tree cannot be read.
pub(super) async fn batch_compile_closures(
    jj: cairn_core_base::jj::JjEnv,
    store: Option<&Path>,
    commit: &str,
    items: &[ProcessBatchItem],
    declaration: &NarrowMemoryClass,
) -> Vec<CompileClosure> {
    let unprovable = || vec![CompileClosure::Unprovable; items.len()];
    let Some(store) = store else {
        return unprovable();
    };
    if selections(items).iter().all(Option::is_none) {
        return unprovable();
    }
    let (store, commit) = (store.to_path_buf(), commit.to_string());
    let (items, declaration) = (items.to_vec(), declaration.clone());
    let classified = tokio::task::spawn_blocking(move || {
        let jj = crate::execution::checks::immutable_read_jj(&jj, &store, &[commit.as_str()])?;
        let entries = cairn_core_base::jj::tree_entries(&jj, &store, &commit)?;
        let blobs = TreeBlobs {
            jj: &jj,
            repository: &store,
        };
        Ok::<_, String>(classify(
            &items,
            &declaration,
            &TreeSnapshot::new(Some(&entries), &blobs),
        ))
    })
    .await;
    match classified {
        Ok(Ok(classes)) => classes,
        Ok(Err(error)) => {
            log::debug!("ad hoc compiles keep the heavy memory class: {error}");
            unprovable()
        }
        Err(error) => {
            log::warn!("classifying ad hoc compiles did not finish: {error}");
            unprovable()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packages(command: &str) -> Option<Vec<String>> {
        match selection(command) {
            Some(Selection::Packages(set)) => Some(set.into_iter().collect()),
            _ => None,
        }
    }

    #[test]
    fn only_a_plain_selecting_compile_names_its_packages() {
        for (command, selected) in [
            (
                "bun run test:rust -p cairn-config --test dependencies",
                &["cairn-config"][..],
            ),
            ("cargo test -p cairn-common", &["cairn-common"]),
            ("cd src-tauri && cargo test -p a", &["a"]),
            (
                "CARGO_BUILD_JOBS=4 bun run test:rust -p a -E 'test(foo)'",
                &["a"],
            ),
            (
                " cargo  test -p cairn-common --lib -- a::b --exact",
                &["cairn-common"],
            ),
            (
                "cargo check -p a --package b -pc --package=d",
                &["a", "b", "c", "d"],
            ),
            ("cargo clippy -p a --all-targets -- -D warnings", &["a"]),
            (
                "cargo test --manifest-path src-tauri/Cargo.toml -p a --features a/test-utils",
                &["a"],
            ),
            ("bun run test:rust suite -p a --lib managed::", &["a"]),
            (
                "bun run test:rust -p a -E 'test(foo)' --no-fail-fast",
                &["a"],
            ),
            ("cargo test -p a some_test_name -j8", &["a"]),
        ] {
            assert_eq!(
                packages(command).as_deref(),
                Some(&selected.iter().map(|s| s.to_string()).collect::<Vec<_>>()[..]),
                "{command}"
            );
        }
        for command in [
            "cargo test --workspace",
            "cargo test -p a --workspace",
            "cargo test --all -p a",
        ] {
            assert_eq!(selection(command), Some(Selection::Workspace), "{command}");
        }
        for command in [
            "cargo test",
            "cargo test --workspace --exclude x",
            "cargo test -p a --exclude b",
            "cargo test -p a --release",
            "cargo test -p a --profile release",
            "cargo +nightly test -p a",
            "cargo test -p a --config profile.dev.opt-level=3",
            "cargo test -p a -Zbuild-std",
            "cargo test -p 'cairn-*'",
            "cargo test -p a@1.0.0",
            "cargo test -p",
            "cargo test -p a --manifest-path elsewhere/Cargo.toml",
            "cargo build -p a --unknown-flag",
            "cargo +nightly build -p a",
            "cargo build -p a --manifest-path elsewhere/Cargo.toml",
            "cargo run -p a",
            "cargo bench -p a",
            "cargo nextest run -p a",
            "cargo test -p a && cargo test -p cairn-core",
            "cargo test -p a -- x && cargo test -p cairn-core",
            "cargo test -p a; cargo test -p cairn-core",
            "cargo test -p a | tail",
            "cd elsewhere && cargo test -p a",
            "cd src-tauri && cargo test -p a && cargo test --workspace",
            "CARGO_BUILD_JOBS=$JOBS cargo test -p a",
            "CARGO_TARGET_DIR=/tmp/t cargo test -p a",
            "cargo test -p $CRATE",
            "bun run test:rust",
            "bun run test:rust src-tauri/os/cairn-common/src/lib.rs",
            "bun run check:rust -p a",
            "bun run test:rust -p a --unknown-flag",
        ] {
            assert_eq!(selection(command), None, "{command}");
        }
    }

    fn item(command: &str) -> ProcessBatchItem {
        ProcessBatchItem {
            files: Vec::new(),
            stop_grace_ms: None,
            stated_admission: None,
            header: "item".into(),
            stream_id: "s:0".into(),
            execution: ProcessBatchExecution::NativeShell,
            program: String::new(),
            args: vec![command.into()],
            env: Vec::new(),
            stdin: None,
            timeout_ms: 0,
            silence_bound_ms: 0,
            command_resource_identity: None,
            verdict_environment_names: Vec::new(),
            sandbox_mode: None,
            environment: Default::default(),
        }
    }

    /// rust-tests' declaration, as `.cairn/config.yaml` states it.
    fn declaration() -> NarrowMemoryClass {
        NarrowMemoryClass {
            excludes_crates: vec!["cairn-core".into(), "cairn".into()],
            excludes_selected: vec!["cairn-sandbox".into(), "cairn-vcs".into()],
        }
    }

    /// cairn/8582 (report #902): `bun run test:rust -p cairn-config` waited on
    /// bbs for cairn-core's prior although its build never compiles
    /// cairn-core. Against the real workspace's graph, a selection is narrow
    /// only when its test build avoids the heavy crates and selects no crate
    /// whose own tests need the app's prerequisites.
    #[test]
    fn an_ad_hoc_compile_is_narrow_only_when_its_selection_avoids_the_heavy_crates() {
        let fixture = crate::execution::inputs::fixtures::real_workspace();
        let entries = fixture.entries();
        let snapshot = TreeSnapshot::new(Some(&entries), &fixture);
        let class_of =
            |command: &str| classify(&[item(command)], &declaration(), &snapshot).remove(0);
        for narrow in [
            "bun run test:rust -p cairn-config --lib",
            "cargo test -p cairn-common",
            "cargo check -p cairn-common -p cairn-uri",
            "cargo build -p cairn-common",
        ] {
            assert_eq!(class_of(narrow), CompileClosure::Narrow, "{narrow}");
        }
        for heavy in [
            "cargo test -p cairn-core --lib",
            // Downstream of cairn-core.
            "bun run test:rust -p cairn-resources --lib",
            // A narrow crate beside a heavy one.
            "cargo test -p cairn-common -p cairn-core",
            "cargo test --workspace",
            "cargo build -p cairn-core",
            "cargo build -p cairn-common -p cairn-core",
        ] {
            assert_eq!(
                class_of(heavy),
                CompileClosure::Reaches("cairn-core".into()),
                "{heavy}"
            );
        }
        for unknown in [
            // Its own tests need the app's prerequisites.
            "cargo test -p cairn-vcs",
            "cargo test -p cairn-workspace-hack",
            "cargo test -p no-such-crate",
            "cargo test -p cairn-common && cargo test -p cairn-core",
            "cargo build -p cairn-common --release",
            "cargo build -p cairn-common --profile custom",
            "cargo build -p cairn-common && bun run build",
        ] {
            assert_eq!(class_of(unknown), CompileClosure::Unprovable, "{unknown}");
        }

        // An item whose submitter named its identity is a configured check,
        // whose own declaration splits it.
        let configured = ProcessBatchItem {
            stop_grace_ms: None,
            command_resource_identity: Some(
                cairn_common::executor_protocol::CommandResourceIdentity {
                    version: 1,
                    key: "rust-tests".into(),
                    suite: Some("rust-tests".into()),
                },
            ),
            ..item("cargo test -p cairn-common")
        };
        // A shell item whose positional arguments the text does not show.
        let positional = ProcessBatchItem {
            stop_grace_ms: None,
            args: vec![
                "cargo test -p cairn-common".into(),
                "-p".into(),
                "cairn-core".into(),
            ],
            ..item("")
        };
        assert_eq!(
            classify(
                &[configured, positional, item("cargo test -p cairn-common")],
                &declaration(),
                &snapshot
            ),
            [
                CompileClosure::Unprovable,
                CompileClosure::Unprovable,
                CompileClosure::Narrow
            ]
        );

        // No graph, no proof.
        let treeless = TreeSnapshot::empty();
        assert_eq!(
            classify(
                &[item("cargo test -p cairn-common")],
                &declaration(),
                &treeless
            ),
            [CompileClosure::Unprovable]
        );
    }
}
