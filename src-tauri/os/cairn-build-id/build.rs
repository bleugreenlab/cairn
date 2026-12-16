use std::path::PathBuf;

// The walk and hash, shared with `cairn_checkenv::install_checkout_identity`
// so a program run from a checkout computes the identity this script bakes in.
#[path = "../cairn-checkenv/src/source_identity.rs"]
mod source_identity;

fn main() {
    // Read at run time, not baked in with `env!`: a shared target directory can
    // reuse this compiled script from a checkout at another path, and the baked
    // path would then walk a tree that no longer exists.
    let manifest = PathBuf::from(
        std::env::var_os("CARGO_MANIFEST_DIR").expect("cargo sets CARGO_MANIFEST_DIR"),
    );
    let workspace = manifest
        .ancestors()
        .nth(2)
        .expect("cairn-build-id must remain beneath src-tauri/os")
        .to_path_buf();
    let inputs =
        source_identity::source_inputs(&workspace).unwrap_or_else(|error| panic!("{error}"));

    // Cargo watches directories recursively. Watching the workspace itself
    // also watches target/, even though the input walk excludes it: each build
    // then invalidates the next one. Watch only top-level trees containing
    // source inputs, plus the individual files below. This retains discovery
    // of new modules and their removal without watching generated-only trees
    // such as gen/ or runtime/. A new top-level crate or source tree is wired
    // in through Cargo.toml, build.rs, or an existing module, all watched inputs.
    // Because a tree's directories count too, a test that creates anything
    // beneath one rebuilds this crate; the Rust test runner names such writes
    // (scripts/lib/source-tree-writes.ts mirrors this tree selection).
    let source_trees: std::collections::BTreeSet<_> = inputs
        .iter()
        .filter_map(|path| {
            let relative = path.strip_prefix(&workspace).unwrap();
            (relative.components().count() > 1)
                .then(|| workspace.join(relative.components().next().unwrap()))
        })
        .collect();
    for directory in source_trees {
        println!("cargo:rerun-if-changed={}", directory.display());
    }
    for path in &inputs {
        println!("cargo:rerun-if-changed={}", path.display());
    }

    let identity = source_identity::source_identity(&workspace, &inputs)
        .unwrap_or_else(|error| panic!("{error}"));
    println!("cargo:rustc-env=CAIRN_CHECK_IMPLEMENTATION_ID={identity}");

    // A subset of `inputs`, so the watches above already cover it.
    let semantics = source_identity::check_semantics_inputs(&workspace)
        .and_then(|inputs| source_identity::check_semantics_identity(&workspace, &inputs))
        .unwrap_or_else(|error| panic!("{error}"));
    println!("cargo:rustc-env=CAIRN_CHECK_SEMANTICS_ID={semantics}");
}
