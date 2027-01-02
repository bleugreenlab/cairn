use cairn_backup::teardown::export::layout::ThreadLayout;
use std::path::Path;

#[test]
fn thread_paths_preserve_portable_ids_without_aliasing_or_traversal() {
    let mut layout = ThreadLayout::default();
    assert_eq!(
        layout.allocate(Some("Cairn"), Some("thread-123")),
        Path::new("sqlite/threads/Cairn/thread-123.db")
    );
    assert_eq!(
        layout.allocate(Some("cairn"), Some("another-thread")),
        Path::new("sqlite/unmatched-threads/by-order/1.db")
    );
    assert_eq!(
        layout.allocate(Some("../outside"), Some("thread-123")),
        Path::new("sqlite/unmatched-threads/by-order/2.db")
    );
    assert_eq!(
        layout.allocate(None, Some("thread-123")),
        Path::new("sqlite/unmatched-threads/by-id/thread-123.db")
    );
    assert_eq!(
        layout.allocate(None, Some("CON")),
        Path::new("sqlite/unmatched-threads/by-order/3.db")
    );
}
