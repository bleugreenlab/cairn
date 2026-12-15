//! The check-semantics identity hashes a named set of sources
//! (`cairn_checkenv::source_identity::CHECK_SEMANTICS_ROOTS`). Verdict reuse
//! trusts that set to cover everything that decides what a verdict means, so
//! these tests hold it to the real tree: every runtime submodule of an included
//! file is included, the test-name rule hides nothing that compiles outside
//! tests, and every check-shaped module beside the runner is classified.
use cairn_checkenv::source_identity::{
    check_semantics_inputs, is_check_semantics_test_file, CHECK_SEMANTICS_ROOTS,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// Check-shaped modules that deliberately stay outside the set, and why.
const NOT_CHECK_SEMANTICS: &[(&str, &str)] = &[
    (
        "os/cairn-core/src/execution/cache.rs",
        "read-time admission SQL applies uniformly to every stored row; it does not change what a recorded verdict meant",
    ),
    (
        "os/cairn-core/src/execution/checks_status.rs",
        "projection and display of recorded verdicts",
    ),
    (
        "os/cairn-core/src/execution/checks_main.rs",
        "main-health scheduling and incidents, not verdict production",
    ),
    (
        "os/cairn-core/src/execution/checks_base.rs",
        "base attribution of failures already recorded",
    ),
    (
        "os/cairn-core/src/execution/checks_base_compile.rs",
        "compile holds and base attribution over recorded compiler evidence",
    ),
    (
        "os/cairn-core/src/execution/checks_settlement.rs",
        "settlement of lanes already judged",
    ),
    (
        "os/cairn-core/src/execution/check_placement.rs",
        "narrows where a lane runs and who may answer; never the check's identity",
    ),
    (
        "os/cairn-core/src/execution/check_pass_backlog.rs",
        "one-time storage drain of legacy pass rows",
    ),
    (
        "os/cairn-core/src/execution/checkpoints.rs",
        "recipe DAG checkpoints, unrelated to checks",
    ),
    (
        "os/cairn-core/src/execution/checkpoint_runs.rs",
        "recipe DAG checkpoints, unrelated to checks",
    ),
    (
        "os/cairn-core/src/config/check_exemption.rs",
        "decides whether an agent's run command skips the worktree fence; never plans, keys, transports or parses a verdict",
    ),
    (
        "os/cairn-core/src/config/checkout_fs.rs",
        "checkout filesystem access, unrelated to verdicts",
    ),
];

fn workspace() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .unwrap()
        .to_path_buf()
}

fn relative(workspace: &Path, path: &Path) -> String {
    path.strip_prefix(workspace)
        .unwrap()
        .components()
        .map(|part| part.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

/// One `mod name;` declaration: the file it resolves to and whether it is
/// compiled only for tests.
struct Declaration {
    child: PathBuf,
    test_only: bool,
}

/// `path` with `.` and `..` components resolved lexically, so a `#[path]`
/// that climbs out of its directory compares equal to the walked file.
fn normalized(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                out.pop();
            }
            other => out.push(other),
        }
    }
    out
}

/// The out-of-line module declarations in `file`, resolved as rustc resolves
/// them. Line-based: rustfmt puts each attribute and declaration on its own
/// line. An indented declaration (inside an inline module) resolves against
/// that module's path, which this does not model: `strict` refuses one, and
/// otherwise it is skipped.
fn declarations(file: &Path, strict: bool) -> Vec<Declaration> {
    let source = std::fs::read_to_string(file).unwrap();
    let lines: Vec<&str> = source.lines().collect();
    let directory = file.parent().unwrap();
    let owns_directory = matches!(
        file.file_name().and_then(|name| name.to_str()),
        Some("mod.rs" | "lib.rs" | "main.rs")
    );
    let mut found = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        let trimmed = line.trim_start();
        let declaration = trimmed
            .strip_prefix("pub(crate) ")
            .or_else(|| trimmed.strip_prefix("pub(super) "))
            .or_else(|| trimmed.strip_prefix("pub "))
            .unwrap_or(trimmed);
        let Some(name) = declaration
            .strip_prefix("mod ")
            .and_then(|rest| rest.strip_suffix(';'))
            .map(str::trim)
        else {
            continue;
        };
        if line.starts_with(char::is_whitespace) {
            assert!(
                !strict,
                "{}:{}: an out-of-line module inside an inline module; teach this guard its path",
                file.display(),
                index + 1
            );
            continue;
        }
        let mut attributes = Vec::new();
        for previous in lines[..index].iter().rev() {
            let previous = previous.trim();
            if previous.starts_with("#[") {
                attributes.push(previous);
            } else if !previous.starts_with("//") {
                break;
            }
        }
        let test_only = attributes
            .iter()
            .any(|attribute| attribute.starts_with("#[cfg(test)]"));
        let explicit = attributes.iter().find_map(|attribute| {
            attribute
                .strip_prefix("#[path = \"")
                .and_then(|rest| rest.strip_suffix("\"]"))
        });
        let child = match explicit {
            Some(path) => directory.join(path),
            None => {
                let base = if owns_directory {
                    directory.to_path_buf()
                } else {
                    directory.join(file.file_stem().unwrap())
                };
                let flat = base.join(format!("{name}.rs"));
                if flat.is_file() {
                    flat
                } else {
                    base.join(name).join("mod.rs")
                }
            }
        };
        found.push(Declaration {
            child: normalized(&child),
            test_only,
        });
    }
    found
}

fn rust_files(directory: &Path, files: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, files);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
}

/// Every `.rs` file of each crate that owns a root (its `src/` tree), where
/// any declaration of a file inside the roots must come from.
fn every_file_of_the_owning_crates(workspace: &Path) -> Vec<PathBuf> {
    let crates: BTreeSet<String> = CHECK_SEMANTICS_ROOTS
        .iter()
        .map(|root| {
            let end = root
                .find("/src/")
                .expect("every root lies in a crate's src");
            root[..end + "/src".len()].to_string()
        })
        .collect();
    let mut files = Vec::new();
    for source in crates {
        rust_files(&workspace.join(source), &mut files);
    }
    files
}

/// Each file in `test_named` (left out of the hash by name) that some file in
/// `sources` declares outside `#[cfg(test)]`, other than a test-named file
/// declaring it (which is itself held to this rule).
fn test_named_files_compiled_at_runtime(
    workspace: &Path,
    test_named: &[PathBuf],
    sources: &[PathBuf],
) -> Vec<String> {
    let mut declared: BTreeMap<PathBuf, Vec<(PathBuf, bool)>> = BTreeMap::new();
    for file in sources {
        for declaration in declarations(file, false) {
            declared
                .entry(declaration.child)
                .or_default()
                .push((file.clone(), declaration.test_only));
        }
    }
    let mut runtime = Vec::new();
    for file in test_named {
        let name = relative(workspace, file);
        for (declarer, test_only) in declared.get(file).into_iter().flatten() {
            let declarer_is_test =
                is_check_semantics_test_file(Path::new(&relative(workspace, declarer)));
            if !test_only && !declarer_is_test {
                runtime.push(format!(
                    "{name} (declared by {})",
                    relative(workspace, declarer)
                ));
            }
        }
    }
    runtime
}

/// Every `.rs` file beneath the directory roots and every file root, test
/// files included.
fn every_file_under_the_roots(workspace: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for root in CHECK_SEMANTICS_ROOTS {
        let path = workspace.join(root.trim_end_matches('/'));
        if root.ends_with('/') {
            rust_files(&path, &mut files);
        } else {
            files.push(path);
        }
    }
    files
}

#[test]
fn every_root_exists() {
    let workspace = workspace();
    let missing: Vec<_> = CHECK_SEMANTICS_ROOTS
        .iter()
        .filter(|root| {
            let path = workspace.join(root.trim_end_matches('/'));
            if root.ends_with('/') {
                !path.is_dir()
            } else {
                !path.is_file()
            }
        })
        .collect();
    assert!(
        missing.is_empty(),
        "missing check-semantics roots: {missing:?}"
    );
}

/// A runtime submodule of an included file is included, so a new module split
/// out of the runner cannot fall outside the identity.
#[test]
fn the_set_is_closed_under_runtime_submodules() {
    let workspace = workspace();
    let included: BTreeSet<PathBuf> = check_semantics_inputs(&workspace)
        .unwrap()
        .into_iter()
        .collect();
    let mut escaped = Vec::new();
    for file in &included {
        for declaration in declarations(file, true) {
            if !declaration.test_only && !included.contains(&declaration.child) {
                escaped.push(format!(
                    "{} declares {}",
                    relative(&workspace, file),
                    relative(&workspace, &declaration.child)
                ));
            }
        }
    }
    assert!(
        escaped.is_empty(),
        "runtime modules of check-semantics sources fall outside CHECK_SEMANTICS_ROOTS \
         (add them, or gate them on #[cfg(test)]): {escaped:#?}"
    );
}

/// The test-name rule only ever leaves out code compiled for tests alone,
/// wherever in its crate the declaration lives.
#[test]
fn files_left_out_as_tests_compile_only_for_tests() {
    let workspace = workspace();
    let test_named: Vec<PathBuf> = every_file_under_the_roots(&workspace)
        .into_iter()
        .filter(|file| is_check_semantics_test_file(Path::new(&relative(&workspace, file))))
        .collect();
    let runtime = test_named_files_compiled_at_runtime(
        &workspace,
        &test_named,
        &every_file_of_the_owning_crates(&workspace),
    );
    assert!(
        runtime.is_empty(),
        "files named as tests are compiled outside #[cfg(test)], so the check-semantics \
         identity would miss runtime code: {runtime:#?}"
    );
}

/// A runtime module declared from outside the roots, by `#[path]`, at a file
/// the test-name rule leaves out is caught; the same declaration under
/// `#[cfg(test)]` is not.
#[test]
fn a_runtime_path_declaration_from_outside_the_roots_is_caught() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let execution = root.join("os/cairn-core/src/execution");
    std::fs::create_dir_all(execution.join("checks")).unwrap();
    let sneaky = execution.join("checks/sneaky_tests.rs");
    std::fs::write(&sneaky, "pub fn runtime() {}\n").unwrap();
    let module = execution.join("mod.rs");
    let sources = [module.clone(), sneaky.clone()];

    std::fs::write(
        &module,
        "pub mod checks;\n#[path = \"checks/sneaky_tests.rs\"]\npub mod sneaky;\n",
    )
    .unwrap();
    assert_eq!(
        test_named_files_compiled_at_runtime(root, std::slice::from_ref(&sneaky), &sources),
        ["os/cairn-core/src/execution/checks/sneaky_tests.rs \
          (declared by os/cairn-core/src/execution/mod.rs)"]
    );

    std::fs::write(
        &module,
        "#[cfg(test)]\n#[path = \"checks/sneaky_tests.rs\"]\nmod sneaky;\n",
    )
    .unwrap();
    assert!(
        test_named_files_compiled_at_runtime(root, std::slice::from_ref(&sneaky), &sources)
            .is_empty()
    );
}

/// Every check-shaped module beside the runner is either in the set or listed
/// in [`NOT_CHECK_SEMANTICS`] with its reason, so a new `checks_*.rs` sibling
/// fails here until someone decides which it is.
#[test]
fn every_check_shaped_module_is_classified() {
    let workspace = workspace();
    let excluded: BTreeSet<&str> = NOT_CHECK_SEMANTICS.iter().map(|(path, _)| *path).collect();
    let mut candidates = Vec::new();
    for (directory, prefixes, named) in [
        (
            "os/cairn-core/src/execution",
            &["check", "lint_"][..],
            &["cache.rs", "selection.rs", "inputs.rs", "wire.rs"][..],
        ),
        ("os/cairn-core/src/config", &["check"][..], &[][..]),
    ] {
        for entry in std::fs::read_dir(workspace.join(directory)).unwrap() {
            let path = entry.unwrap().path();
            let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if !path.is_file() || !file_name.ends_with(".rs") {
                continue;
            }
            let relative = format!("{directory}/{file_name}");
            if is_check_semantics_test_file(Path::new(&relative)) {
                continue;
            }
            if prefixes.iter().any(|prefix| file_name.starts_with(prefix))
                || named.contains(&file_name)
            {
                candidates.push(relative);
            }
        }
    }
    let unclassified: Vec<_> = candidates
        .iter()
        .filter(|path| {
            !CHECK_SEMANTICS_ROOTS.contains(&path.as_str()) && !excluded.contains(path.as_str())
        })
        .collect();
    assert!(
        unclassified.is_empty(),
        "classify each as check semantics (CHECK_SEMANTICS_ROOTS in \
         cairn-checkenv/src/source_identity.rs) or not (NOT_CHECK_SEMANTICS here, with \
         the reason): {unclassified:?}"
    );
    let stale: Vec<_> = excluded
        .iter()
        .filter(|path| !workspace.join(path).is_file())
        .collect();
    assert!(
        stale.is_empty(),
        "NOT_CHECK_SEMANTICS names missing files: {stale:?}"
    );
}
