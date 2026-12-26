use super::delta_paths_outside;

#[test]
fn a_delta_names_every_changed_path_its_restriction_refuses() {
    let repo = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(repo.path())
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    };
    let write = |path: &str, text: &str| {
        let path = repo.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["config", "user.email", "tests@cairn.local"]);
    git(&["config", "user.name", "Cairn tests"]);
    write("gen/out", "old\n");
    write("src/a", "a\n");
    write("src/gone", "gone\n");
    git(&["add", "-A"]);
    git(&["commit", "-qm", "base"]);
    let base = git(&["rev-parse", "HEAD"]);
    write("gen/out", "new\n");
    write("gen/added", "added\n");
    write("src/a", "a changed\n");
    std::fs::remove_file(repo.path().join("src/gone")).unwrap();
    git(&["add", "-A"]);
    git(&["commit", "-qm", "regenerated"]);
    let delta = cairn_common::executor_protocol::MutationDelta {
        base_commit: base,
        delta_commit: git(&["rev-parse", "HEAD"]),
        upload_receipt: None,
    };
    let admits = |path: &str| path.starts_with("gen/");
    assert_eq!(
        delta_paths_outside(repo.path(), &delta, &admits).unwrap(),
        ["src/a", "src/gone"]
    );
    let everything = |_: &str| true;
    assert!(delta_paths_outside(repo.path(), &delta, &everything)
        .unwrap()
        .is_empty());
}
