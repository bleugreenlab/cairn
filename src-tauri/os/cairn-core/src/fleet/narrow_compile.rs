use std::collections::BTreeSet;
use std::path::Path;

use cairn_common::executor_protocol::{ProcessBatchExecution, ProcessBatchItem};

use crate::config::project_settings::NarrowMemoryClass;
use crate::execution::inputs::{TreeBlobs, TreeSnapshot};
use cairn_fleet::check_declaration::CompileClosure;

use cairn_fleet::check_declaration::item_command;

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

fn select_argv(words: &[&str]) -> Option<Selection> {
    if words == ["bun", "run", "check:rust"] {
        return Some(Selection::Workspace);
    }
    let build = words.starts_with(&["cargo", "build"]);
    let flags: &[&str] = match words {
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
            continue;
        }
        let (flag, attached) = match word.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => (flag, Some(value)),
            _ => match word {
                short
                    if short.len() > 2
                        && short.is_char_boundary(2)
                        && !short.starts_with("--")
                        && short != "-vv" =>
                {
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

#[derive(Default)]
struct CommandSelections {
    compiles: Vec<Selection>,
    unknown: bool,
}

fn selection(command: &str) -> CommandSelections {
    use cairn_common::shell_words::{
        command_line_without_redirects, is_assignment, Element, Operator, Piece,
    };

    let Some(elements) = command_line_without_redirects(command) else {
        return CommandSelections {
            unknown: true,
            ..Default::default()
        };
    };
    let mut result = CommandSelections::default();
    let mut in_workspace_dir = false;
    for (index, element) in elements.iter().enumerate() {
        let Element::Piece(Piece::Command(words)) = element else {
            result.unknown |= !matches!(
                element,
                Element::Operator(Operator::And | Operator::Or | Operator::Sequence)
            );
            continue;
        };
        let assignments = words.iter().take_while(|word| is_assignment(word)).count();
        let argv = &words[assignments..];
        let args: Vec<_> = argv.iter().map(|word| word.text.as_str()).collect();
        if words.iter().any(|word| word.substituted) {
            result.unknown = true;
            continue;
        }
        if let ["cd", "src-tauri"] = args.as_slice() {
            if assignments == 0
                && !in_workspace_dir
                && matches!(
                    elements.get(index + 1),
                    Some(Element::Operator(Operator::And))
                )
            {
                in_workspace_dir = true;
                continue;
            }
        }
        result.unknown |= words[..assignments].iter().any(|word| {
            !(word.literal
                && (word.text == "CAIRN_CHECK_RAW=1"
                    || word
                        .text
                        .strip_prefix("CARGO_BUILD_JOBS=")
                        .is_some_and(|count| count.parse::<u32>().is_ok_and(|count| count > 0))))
        });
        if assignments == 0
            && matches!(argv, [program, format, ..] if program.literal && program.text == "printf"
                && format.literal && matches!(format.text.as_str(), "%s" | r"%s\n"))
        {
            continue;
        }
        if in_workspace_dir && args.first() != Some(&"cargo") {
            result.unknown = true;
        }
        match argv
            .iter()
            .all(|word| word.literal)
            .then(|| select_argv(&args))
            .flatten()
        {
            Some(selection) => result.compiles.push(selection),
            None => result.unknown = true,
        }
    }
    result
}

fn selections(items: &[ProcessBatchItem]) -> Vec<CommandSelections> {
    items
        .iter()
        .map(|item| {
            if item.command_resource_identity.is_some() {
                return CommandSelections::default();
            }
            match item.execution {
                ProcessBatchExecution::NativeShell if item.args.len() == 1 => {
                    selection(&item_command(item))
                }
                ProcessBatchExecution::NativeShell => CommandSelections::default(),
                ProcessBatchExecution::Direct => {
                    let argv: Vec<_> = std::iter::once(item.program.as_str())
                        .chain(item.args.iter().map(String::as_str))
                        .collect();
                    CommandSelections {
                        compiles: select_argv(&argv).into_iter().collect(),
                        unknown: false,
                    }
                }
            }
        })
        .collect()
}

pub(super) fn classify(
    items: &[ProcessBatchItem],
    declaration: &NarrowMemoryClass,
    snapshot: &TreeSnapshot<'_>,
) -> Vec<CompileClosure> {
    selections(items)
        .into_iter()
        .map(|selections| {
            let mut narrow = !selections.unknown && !selections.compiles.is_empty();
            for selection in selections.compiles {
                let packages = match &selection {
                    Selection::Packages(packages) => Some(packages),
                    Selection::Workspace => None,
                };
                match crate::execution::inputs::selection_closure(snapshot, declaration, packages) {
                    reaches @ CompileClosure::Reaches(_) => return reaches,
                    CompileClosure::Narrow => {}
                    CompileClosure::Unprovable => narrow = false,
                }
            }
            if narrow {
                CompileClosure::Narrow
            } else {
                CompileClosure::Unprovable
            }
        })
        .collect()
}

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
    if selections(items)
        .iter()
        .all(|selection| selection.compiles.is_empty())
    {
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

    fn sole_selection(command: &str) -> Option<Selection> {
        let result = selection(command);
        (!result.unknown && result.compiles.len() == 1)
            .then(|| result.compiles.into_iter().next())
            .flatten()
    }

    fn packages(command: &str) -> Option<Vec<String>> {
        match sole_selection(command) {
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
            assert_eq!(
                sole_selection(command),
                Some(Selection::Workspace),
                "{command}"
            );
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
            assert_eq!(sole_selection(command), None, "{command}");
        }
    }

    fn item(command: &str) -> ProcessBatchItem {
        ProcessBatchItem {
            verdict_target: None,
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

    fn declaration() -> NarrowMemoryClass {
        NarrowMemoryClass {
            excludes_crates: vec!["cairn-core".into(), "cairn".into()],
            excludes_selected: vec!["cairn-sandbox".into(), "cairn-vcs".into()],
        }
    }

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
            r#"printf '%s' 'compiling; && ||' > "$CAIRN_BATCH_PROGRESS"; cargo test -p cairn-common"#,
            "cargo check -p cairn-common\ncargo test -p cairn-common",
        ] {
            assert_eq!(class_of(narrow), CompileClosure::Narrow, "{narrow}");
        }
        for heavy in [
            "cargo test -p cairn-core --lib",
            "bun run test:rust -p cairn-resources --lib",
            "cargo test -p cairn-common -p cairn-core",
            "cargo test --workspace",
            "cargo build -p cairn-core",
            "cargo build -p cairn-common -p cairn-core",
            r#"printf '%s\n' compiling > "$CAIRN_BATCH_PROGRESS"; cargo test -p cairn-core"#,
            r#"cargo test -p cairn-core > "$TMPDIR/out.log" 2>&1; code=$?; grep failure "$TMPDIR/out.log"; exit "$code""#,
            r#"bun run check:rust > "$TMPDIR/out.log""#,
            "CAIRN_CHECK_RAW=1 bun run check:rust",
            "cargo clippy -p cairn-common && cargo clippy -p cairn-core",
            "cargo test -p no-such-crate || cargo test -p cairn-core",
            "bun run fmt:check && bun run test:rust -p cairn-core",
        ] {
            assert_eq!(
                class_of(heavy),
                CompileClosure::Reaches("cairn-core".into()),
                "{heavy}"
            );
        }
        for unknown in [
            "cargo test -p cairn-vcs",
            "cargo test -p cairn-workspace-hack",
            "cargo test -p no-such-crate",
            "cargo test -p cairn-common || cargo nextest run -p cairn-core",
            "printf '%s' \"$(cargo test -p cairn-core)\"; cargo test -p cairn-common",
            "cargo test -p cairn-common > \"$(cargo test -p cairn-core)\"",
            "cargo build -p cairn-common --release",
            "cargo build -p cairn-common --profile custom",
            "cargo build -p cairn-common && bun run build",
        ] {
            assert_eq!(class_of(unknown), CompileClosure::Unprovable, "{unknown}");
        }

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
