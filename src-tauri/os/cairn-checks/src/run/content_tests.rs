use super::*;

#[test]
fn write_transport_carries_changed_paths_and_base_content_together() {
    let transport = check_transport(
        &[GraphFileChange {
            path: "src-tauri/cairn-exec/src/new_wire.rs".to_string(),
            previous_path: None,
            status: "added".to_string(),
            additions: 1,
            deletions: 0,
        }],
        Some("{\"src-tauri/cairn-exec/src/new_wire.rs\":null}".to_string()),
    );
    assert_eq!(
        transport.entries(),
        [
            (
                CHANGED_FILES_CONTENT_ENV,
                "src-tauri/cairn-exec/src/new_wire.rs"
            ),
            (
                BASE_CONTENT_CONTENT_ENV,
                "{\"src-tauri/cairn-exec/src/new_wire.rs\":null}"
            ),
        ]
    );
}
