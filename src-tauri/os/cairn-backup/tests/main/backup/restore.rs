use cairn_backup::backup::restore_refusal_for_test as refusal;
use std::path::Path;

#[test]
fn a_restore_refuses_live_paths_and_non_empty_targets() {
    let temp = tempfile::tempdir().unwrap();
    let live_db = temp.path().join("home");
    let stores = live_db.join("jj-stores");
    let repo = temp.path().join("repo");
    for dir in [&stores, &repo] {
        std::fs::create_dir_all(dir).unwrap();
    }
    let live = vec![live_db.clone(), stores.clone(), repo.clone()];
    assert!(refusal(Path::new("relative/dir"), &live).is_some());
    for bad in [
        live_db.clone(),
        live_db.join("restore"),
        stores.join("x"),
        repo.join(".git"),
        temp.path().to_path_buf(),
        repo.join("..").join("repo").join("sub"),
    ] {
        assert!(refusal(&bad, &live).is_some(), "{}", bad.display());
    }
    let full = temp.path().join("full");
    std::fs::create_dir_all(&full).unwrap();
    std::fs::write(full.join("x"), b"x").unwrap();
    assert!(refusal(&full, &live).unwrap().contains("not empty"));
    let fresh = temp.path().join("fresh").join("restore");
    assert_eq!(refusal(&fresh, &live), None);
    let empty = temp.path().join("empty");
    std::fs::create_dir_all(&empty).unwrap();
    assert_eq!(refusal(&empty, &live), None);
}
