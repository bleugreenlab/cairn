use cairn_core::internal::orchestrator::landing::batch_facts::{area, package_roots};

#[test]
fn a_path_belongs_to_its_nearest_package_or_its_top_directories() {
    let packages = package_roots(
        [
            "Cargo.toml",
            "os/a/Cargo.toml",
            "os/a/ui/package.json",
            "os/a/src/lib.rs",
        ]
        .into_iter(),
    );
    for (path, expected) in [
        ("os/a/src/deep/lib.rs", "os/a"),
        ("os/a/ui/src/x.ts", "os/a/ui"),
        ("docs/guide/a/b.md", "docs/guide"),
        ("docs/x.md", "docs"),
        ("README.md", "."),
    ] {
        assert_eq!(area(&packages, path), expected, "{path}");
    }
}
