use cairn_core_base::backup::destination::check_live_roots_for_test as check_live_roots;

#[test]
fn protected_paths_refuse_overlap_in_both_directions() {
    let temp = tempfile::tempdir().unwrap();
    let parent = temp.path().canonicalize().unwrap();
    let protected = parent.join("checkout");
    let inside = protected.join("backup");
    let sibling = parent.join("other");
    std::fs::create_dir_all(&inside).unwrap();
    std::fs::create_dir(&sibling).unwrap();
    let live = [protected];
    assert!(check_live_roots(&inside, &live).is_err());
    assert!(check_live_roots(&parent, &live).is_err());
    assert!(check_live_roots(&sibling, &live).is_ok());
}
