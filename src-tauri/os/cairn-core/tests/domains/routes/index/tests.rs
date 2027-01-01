use cairn_core::routes::index_testing::{invalidate, INDEX_TTL_SECS};
use cairn_core::routes::FactLogHandle;

#[test]
fn a_cached_route_set_expires_on_the_given_clock_not_the_wall_clock() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(temp.path().join("routes")).unwrap();
    let index = FactLogHandle::default().index;
    let reads = || cairn_core::config::routes::ROUTE_DIR_READS.with(std::cell::Cell::get);
    let before = reads();
    let read_at = |now: i64| {
        index.routes(temp.path(), None, now).unwrap();
        reads() - before
    };

    assert_eq!(read_at(1_000), 1, "the first lookup reads the directory");
    assert_eq!(
        read_at(1_000 + INDEX_TTL_SECS - 1),
        1,
        "inside the TTL the cached set is reused"
    );
    assert_eq!(
        read_at(1_000 + INDEX_TTL_SECS),
        2,
        "at the TTL the set is read again"
    );
    assert_eq!(
        read_at(1_000),
        3,
        "a clock that stepped backwards reloads rather than trusting the entry"
    );
    invalidate(&index);
    assert_eq!(read_at(1_000), 4, "an invalidation reloads at once");
}
