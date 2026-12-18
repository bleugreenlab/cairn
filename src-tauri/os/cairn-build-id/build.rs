use std::path::PathBuf;

#[path = "../cairn-checkenv/src/source_identity.rs"]
mod source_identity;

fn main() {
    // WHY: A shared target can reuse this compiled build script from another checkout.
    // Resolve the current manifest at runtime rather than baking in that checkout's path.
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

    // WHY: A recursive watch on the workspace also sees target/ and invalidates the next build.
    // Keep this tree selection in sync with scripts/lib/source-tree-writes.ts.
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

    let semantics = source_identity::check_semantics_inputs(&workspace)
        .and_then(|inputs| source_identity::check_semantics_identity(&workspace, &inputs))
        .unwrap_or_else(|error| panic!("{error}"));
    println!("cargo:rustc-env=CAIRN_CHECK_SEMANTICS_ID={semantics}");
}
