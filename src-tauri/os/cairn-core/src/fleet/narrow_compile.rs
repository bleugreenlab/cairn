use std::path::Path;

use cairn_common::executor_protocol::{ProcessBatchExecution, ProcessBatchItem};

use crate::config::project_settings::NarrowMemoryClass;
use crate::execution::inputs::{TreeBlobs, TreeSnapshot};
pub use cairn_fleet::check_declaration::Selection;
use cairn_fleet::check_declaration::{item_command, select_argv, CommandScript, CompileClosure};

#[derive(Default)]
#[doc(hidden)]
pub struct CommandSelections {
    pub compiles: Vec<Selection>,
    pub unknown: bool,
}

#[doc(hidden)]
pub fn selection(command: &str) -> CommandSelections {
    let script = CommandScript::read(command);
    let mut result = CommandSelections {
        unknown: script.unknown,
        ..Default::default()
    };
    for command in script.commands {
        result.unknown |= !command.assignments.iter().all(|assignment| {
            assignment.as_deref().is_some_and(|text| {
                text == "CAIRN_CHECK_RAW=1"
                    || text
                        .strip_prefix("CARGO_BUILD_JOBS=")
                        .is_some_and(|count| count.parse::<u32>().is_ok_and(|count| count > 0))
            })
        });
        let selected = command
            .argv
            .as_deref()
            .and_then(|argv| select_argv(&argv.iter().map(String::as_str).collect::<Vec<_>>()));
        match selected {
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
        let jj = cairn_checks::run::content::immutable_read_jj(&jj, &store, &[commit.as_str()])?;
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
