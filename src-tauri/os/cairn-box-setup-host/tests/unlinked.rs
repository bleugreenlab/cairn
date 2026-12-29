#[path = "../../cairn-models/tests/support/workspace_metadata.rs"]
mod workspace_metadata;

#[test]
fn no_package_links_the_box_setup_host() {
    let graph = workspace_metadata::metadata(std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../Cargo.toml"
    )))
    .unwrap_or_else(|error| panic!("{error}"));
    let packages = graph["packages"].as_array().unwrap();
    for shipped in ["cairn", "cairn-orch", "cairn-server"] {
        assert!(packages.iter().any(|package| package["name"] == shipped));
    }
    for package in packages {
        for dependency in package["dependencies"].as_array().unwrap() {
            assert!(
                dependency["name"] != "cairn-box-setup-host" || dependency["kind"] == "dev",
                "{} links box setup, which stays unreachable: its pairing exchange has had no independent cryptographic review",
                package["name"]
            );
        }
    }
}
