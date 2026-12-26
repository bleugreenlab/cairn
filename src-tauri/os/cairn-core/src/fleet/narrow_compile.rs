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
#[doc(hidden)]
pub enum Selection {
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
#[doc(hidden)]
pub struct CommandSelections {
    pub compiles: Vec<Selection>,
    pub unknown: bool,
}

#[doc(hidden)]
pub fn selection(command: &str) -> CommandSelections {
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

#[doc(hidden)]
pub fn classify(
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
