//! Exercise Cargo's actual directory-watching behavior, not a mock of it.
use cairn_checkenv::source_identity::CHECK_SEMANTICS_ROOTS;
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::Command;

struct Workspace {
    _temp: tempfile::TempDir,
    root: PathBuf,
}

struct Build {
    identity: String,
    semantics: String,
    fresh: bool,
}

impl Workspace {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("src-tauri");
        write(
            &root.join("Cargo.toml"),
            "[workspace]\nmembers = [\"os/probe\"]\nresolver = \"2\"\n",
        );
        write(
            &root.join("os/probe/Cargo.toml"),
            "[package]\nname = \"probe\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        );
        write(
            &root.join("os/probe/src/lib.rs"),
            "pub const ID: &str = env!(\"CAIRN_CHECK_IMPLEMENTATION_ID\");\n\
             pub const SEMANTICS: &str = env!(\"CAIRN_CHECK_SEMANTICS_ID\");\n",
        );
        write(&root.join("os/probe/build.rs"), include_str!("../build.rs"));
        // Every check-semantics root must exist, or the build refuses.
        for check_root in CHECK_SEMANTICS_ROOTS {
            match check_root.strip_suffix('/') {
                Some(directory) => write(&root.join(directory).join("stub.rs"), "// stub\n"),
                None => write(&root.join(check_root), "// root\n"),
            }
        }
        write(
            &root.join("os/cairn-checkenv/src/source_identity.rs"),
            include_str!("../../cairn-checkenv/src/source_identity.rs"),
        );
        write(&root.join("os/subject/src/lib.rs"), "// implementation\n");
        Self { _temp: temp, root }
    }

    fn try_build(&self) -> Result<Build, String> {
        let output = Command::new(env!("CARGO"))
            .args(["build", "--offline", "--message-format=json"])
            .current_dir(&self.root)
            // The fixture is a standalone, dependency-free workspace. It must
            // not borrow the enclosing build's target directory or wrapper.
            .env_remove("CARGO_TARGET_DIR")
            .env_remove("RUSTC_WRAPPER")
            .env_remove("RUSTC_WORKSPACE_WRAPPER")
            .output()
            .unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        if !output.status.success() {
            return Err(format!(
                "{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        let messages: Vec<Value> = stdout
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        let env = messages
            .iter()
            .find(|message| message["reason"] == "build-script-executed")
            .unwrap()["env"]
            .as_array()
            .unwrap()
            .clone();
        let variable = |name: &str| {
            env.iter().find(|pair| pair[0] == name).unwrap()[1]
                .as_str()
                .unwrap()
                .to_string()
        };
        let fresh = messages
            .iter()
            .find(|message| {
                message["reason"] == "compiler-artifact" && message["target"]["kind"][0] == "lib"
            })
            .unwrap()["fresh"]
            .as_bool()
            .unwrap();
        Ok(Build {
            identity: variable("CAIRN_CHECK_IMPLEMENTATION_ID"),
            semantics: variable("CAIRN_CHECK_SEMANTICS_ID"),
            fresh,
        })
    }

    fn build(&self) -> Build {
        self.try_build().unwrap_or_else(|error| panic!("{error}"))
    }

    fn edit(&self, relative: &str, content: &str) {
        write(&self.root.join(relative), content);
    }
}

fn write(path: &Path, content: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

#[test]
fn cargo_outputs_cannot_invalidate_an_unchanged_implementation() {
    let workspace = Workspace::new();
    let first = workspace.build();
    let second = workspace.build();
    assert_eq!(first.identity, second.identity);
    assert!(
        second.fresh,
        "an unchanged build recompiled the identity crate"
    );

    for output in ["target/generated.rs", "binaries/generated.rs"] {
        write(&workspace.root.join(output), "// generated build output\n");
    }
    let third = workspace.build();
    assert_eq!(first.identity, third.identity);
    assert!(third.fresh, "build outputs triggered a source rebuild");
}

#[test]
fn source_edits_additions_and_removals_change_the_identity() {
    let workspace = Workspace::new();
    let initial = workspace.build().identity;
    let source = workspace.root.join("os/subject/src/lib.rs");
    write(&source, "// changed implementation\n");
    let edited = workspace.build().identity;
    assert_ne!(initial, edited);

    let added = workspace.root.join("os/subject/src/new/module.rs");
    write(&added, "// new module\n");
    let extended = workspace.build().identity;
    assert_ne!(edited, extended);
    std::fs::remove_file(added).unwrap();
    assert_eq!(edited, workspace.build().identity);

    write(&source, "// implementation\n");
    assert_eq!(initial, workspace.build().identity);
}

#[test]
fn identical_checkouts_share_identity_but_manifest_changes_do_not() {
    let first = Workspace::new();
    let second = Workspace::new();
    let identity = first.build().identity;
    assert_eq!(identity, second.build().identity);
    let manifest = second.root.join("os/probe/Cargo.toml");
    let original = std::fs::read_to_string(&manifest).unwrap();
    write(&manifest, &format!("{original}\n# changed manifest\n"));
    assert_ne!(identity, second.build().identity);
}

/// A version bump, an unrelated crate and a test-only file inside the runner
/// modules each rebuild with a new implementation identity and the same
/// check-semantics identity, so stored verdicts stay reusable across them.
#[test]
fn edits_outside_check_semantics_move_only_the_implementation_identity() {
    let workspace = Workspace::new();
    let mut before = workspace.build();
    assert!(
        before.semantics.starts_with("semantics-v1:"),
        "{}",
        before.semantics
    );
    for (relative, content) in [
        (
            "os/probe/Cargo.toml",
            "[package]\nname = \"probe\"\nversion = \"0.2.0\"\nedition = \"2021\"\n",
        ),
        ("os/subject/src/lib.rs", "// changed implementation\n"),
        (
            "os/cairn-core/src/execution/checks/foo_tests.rs",
            "// test\n",
        ),
        (
            "os/cairn-core/src/execution/impact_slice/tests.rs",
            "// test\n",
        ),
    ] {
        workspace.edit(relative, content);
        let after = workspace.build();
        assert_ne!(
            before.identity, after.identity,
            "{relative} moved the build"
        );
        assert_eq!(
            before.semantics, after.semantics,
            "{relative} must not move the check-semantics identity"
        );
        before = after;
    }
}

/// An edit to any check-semantics root, or a new runtime file beneath a
/// directory root, moves both identities.
#[test]
fn edits_to_check_semantics_move_both_identities() {
    let workspace = Workspace::new();
    let mut before = workspace.build();
    for relative in [
        "os/cairn-core/src/execution/selection.rs",
        "os/cairn-core/src/execution/check_parsers.rs",
        "os/cairn-core/src/execution/lint_baseline.rs",
        "os/cairn-core/src/execution/checks_turn_end.rs",
        "os/cairn-core/src/execution/checks/planning.rs",
        "os/cairn-checkenv/src/lib.rs",
        "os/cairn-db/src/storage/check_transports.rs",
        "os/cairn-core/src/execution/checks/new_runtime_module.rs",
    ] {
        workspace.edit(relative, &format!("// edited {relative}\n"));
        let after = workspace.build();
        assert_ne!(before.identity, after.identity, "{relative}");
        assert_ne!(
            before.semantics, after.semantics,
            "{relative} must move the check-semantics identity"
        );
        before = after;
    }
}

#[test]
fn a_missing_check_semantics_root_fails_the_build_naming_it() {
    let workspace = Workspace::new();
    std::fs::remove_file(
        workspace
            .root
            .join("os/cairn-core/src/execution/check_parsers.rs"),
    )
    .unwrap();
    let error = workspace
        .try_build()
        .err()
        .expect("a missing root must fail the build");
    assert!(
        error.contains("check-semantics root os/cairn-core/src/execution/check_parsers.rs"),
        "{error}"
    );
}
