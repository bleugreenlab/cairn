use super::*;

fn changed(path: &str) -> GraphFileChange {
    GraphFileChange {
        path: path.to_string(),
        previous_path: None,
        status: "modified".to_string(),
        additions: 1,
        deletions: 1,
    }
}

#[test]
fn base_bundle_selects_protocol_and_changed_rust_wire_paths() {
    let paths = executor_base_content_paths(
        &test_wire_policy(),
        &[
            changed("src-tauri/cairn-exec/src/main.rs"),
            changed("src-tauri/cairn-exec/Cargo.toml"),
            changed("src/unrelated.rs"),
        ],
    );
    assert!(paths.contains(EXECUTOR_PROTOCOL_SOURCE));
    assert!(paths.contains("src-tauri/cairn-exec/src/main.rs"));
    assert!(paths.contains("src-tauri/cairn-executor/src/main.rs"));
    assert!(!paths.contains("src-tauri/cairn-exec/Cargo.toml"));
    assert!(!paths.contains("src/unrelated.rs"));
}

#[test]
fn base_bundle_covers_the_source_of_a_rename_out_of_a_wire_path() {
    let paths = executor_base_content_paths(
        &test_wire_policy(),
        &[GraphFileChange {
            path: "src/elsewhere.rs".into(),
            previous_path: Some("src-tauri/cairn-exec/src/moved.rs".into()),
            status: "renamed".into(),
            ..changed("src/elsewhere.rs")
        }],
    );
    assert!(paths.contains("src-tauri/cairn-exec/src/moved.rs"));
    assert!(!paths.contains("src/elsewhere.rs"));
}
