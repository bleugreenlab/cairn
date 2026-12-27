use super::testing::*;
use super::*;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tempfile::TempDir;

#[test]
#[serial_test::serial(jj)]
fn seal_amend_converts_when_branch_has_no_owned_commit() {
    let Some(bin) = jj_bin() else { return };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    let branch = "agent/cairn-1-builder-0";
    let ws = wts.path().join("job");
    provisioned_project(
        &bin,
        proj.path(),
        &store,
        &[(std::path::Path::new(&ws), branch)],
    );
    let base = bookmark_commit(&jj, &ws, "main").unwrap();
    write_base_marker(&ws, "main", &base).unwrap();

    std::fs::write(ws.join("first.rs"), "one\n").unwrap();
    seal(&jj, &ws, "^", None).unwrap();
    let child = bookmark_commit(&jj, &ws, branch).unwrap();
    assert_ne!(child, base, "the integration base was not rewritten");
    let parent = jj
        .run(
            &ws,
            &["log", "-r", "@--", "--no-graph", "-T", "commit_id"],
            "first amend child parent",
        )
        .unwrap();
    assert_eq!(
        parent, base,
        "the first commit descends from the integration base"
    );
}

#[test]
#[serial_test::serial(jj)]
fn logical_tree_hash_uses_jj_backend_for_agent_only_revision() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = TempDir::new().unwrap();
    let runner = TempDir::new().unwrap();
    init_project(runner.path());
    let backing = TempDir::new().unwrap();
    init_project(backing.path());
    let jj = JjEnv::resolve(&bin, home.path());
    let store = runner
        .path()
        .join("config")
        .join("jj-stores")
        .join("project");
    ensure_project_store(&jj, &store, backing.path()).unwrap();
    let workspaces = TempDir::new().unwrap();
    let workspace = workspaces.path().join("builder");
    add_workspace(
        &jj,
        &store,
        &workspace,
        "agent/CAIRN-3604-builder-0",
        "main",
        None,
    )
    .unwrap();
    std::fs::write(workspace.join("agent-only.rs"), "agent branch\n").unwrap();
    seal(&jj, &workspace, "agent-only revision", None).unwrap();
    let commit = head_commit(&jj, &workspace).unwrap();
    assert!(
        !cairn_platform::env::git()
            .args(["cat-file", "-e", &format!("{commit}^{{commit}}")])
            .current_dir(runner.path())
            .status()
            .unwrap()
            .success(),
        "fixture requires the revision to be absent from the runner checkout"
    );
    assert_eq!(
        logical_tree_hash(&jj, &store, &commit).unwrap(),
        sealed_tree_hash(&jj, &workspace).unwrap()
    );
}

fn is_visible(jj: &JjEnv, store: &Path, commit: &str) -> bool {
    count_commits(jj, store, &format!("{commit} & ::visible_heads()")) == 1
}

struct SweepFixture {
    _home: TempDir,
    _proj: TempDir,
    wts: TempDir,
    jj: JjEnv,
    store: PathBuf,
}

fn sweep_fixture(bin: &str) -> SweepFixture {
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(bin, proj.path(), &store, &[]);
    SweepFixture {
        _home: home,
        _proj: proj,
        wts,
        jj,
        store,
    }
}

impl SweepFixture {
    fn seal_branch(&self, branch: &str, base: &str, file: &str) -> String {
        let ws = self.wts.path().join(branch.replace('/', "-"));
        add_workspace(&self.jj, &self.store, &ws, branch, base, None).unwrap();
        std::fs::write(ws.join(file), format!("{file}\n")).unwrap();
        seal(&self.jj, &ws, &format!("add {file}"), None).unwrap();
        forget_workspace(&self.jj, &self.store, branch).unwrap();
        bookmark_commit(&self.jj, &self.store, branch).unwrap()
    }

    fn stray(&self, parent: &str, message: &str) -> String {
        self.jj
            .run(
                &self.store,
                &[
                    "new",
                    "--no-edit",
                    "-r",
                    parent,
                    "-m",
                    message,
                    "--ignore-working-copy",
                ],
                "stray commit",
            )
            .unwrap();
        self.jj
            .run(
                &self.store,
                &[
                    "log",
                    "-r",
                    &format!("children({parent}) & description(substring:{message:?})"),
                    "--no-graph",
                    "-T",
                    "commit_id",
                    "--ignore-working-copy",
                ],
                "stray commit id",
            )
            .unwrap()
    }
}

#[test]
#[serial_test::serial(jj)]
fn the_store_sweep_hides_only_what_nothing_references() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping the_store_sweep_hides_only_what_nothing_references: jj not resolvable");
        return;
    };
    let fx = sweep_fixture(&bin);
    let branch = "agent/cairn-7001-builder-0";
    let tip = fx.seal_branch(branch, "main", "kept.rs");
    let main = bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let stray_root = fx.stray(&main, "stray root");
    let stray_tip = fx.stray(&stray_root, "stray tip");
    let off_branch = fx.stray(&tip, "stray off the branch");
    let bases = vec!["main".to_string()];

    let recent = sweep_store_view(&fx.jj, &fx.store, &bases, Duration::from_secs(3600)).unwrap();
    assert_eq!(
        (recent.heads_hidden, recent.commits_hidden),
        (0, 0),
        "a commit younger than the grace window is spared"
    );

    let sweep = sweep_store_view(&fx.jj, &fx.store, &bases, Duration::ZERO).unwrap();
    assert_eq!((sweep.heads_hidden, sweep.commits_hidden), (2, 3));
    for hidden in [&stray_root, &stray_tip, &off_branch] {
        assert!(
            !is_visible(&fx.jj, &fx.store, hidden),
            "{hidden} is still visible"
        );
    }
    assert_eq!(bookmark_commit(&fx.jj, &fx.store, branch).unwrap(), tip);
    assert_eq!(bookmark_commit(&fx.jj, &fx.store, "main").unwrap(), main);
    assert!(is_visible(&fx.jj, &fx.store, &tip));
    assert!(!sweep.operation_before.is_empty());

    let again = sweep_store_view(&fx.jj, &fx.store, &bases, Duration::ZERO).unwrap();
    assert_eq!((again.heads_hidden, again.commits_hidden), (0, 0));
}

#[test]
#[serial_test::serial(jj)]
#[cfg(unix)]
fn malformed_post_commit_probe_restores_the_pre_seal_graph_and_bytes() {
    use std::os::unix::fs::PermissionsExt;

    let Some(bin) = jj_bin() else {
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    init_project(proj.path());
    let real_jj = JjEnv::with_binary(bin.clone(), home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&real_jj, &store, proj.path()).unwrap();
    let ws = wts.path().join("w");
    let branch = "agent/CAIRN-2968-builder-0";
    add_workspace(&real_jj, &store, &ws, branch, "main", None).unwrap();
    let parent_before = head_commit(&real_jj, &ws).unwrap();
    let bookmark_before = bookmark_commit(&real_jj, &store, branch).unwrap();
    let bytes = b"probe failure must preserve these bytes\n\0binary\n";
    std::fs::write(ws.join("preserved.bin"), bytes).unwrap();

    let shim = home.path().join("malformed-probe-jj");
    let escaped_bin = bin.replace('\'', "'\\''");
    std::fs::write(
        &shim,
        format!(
            "#!/bin/sh\ncase \"$*\" in\n  *'commit_id.short() ++ \"|\" ++ if(empty'*) printf 'malformed-probe-output'; exit 0;;\nesac\nexec '{escaped_bin}' \"$@\"\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();
    let injected = JjEnv::with_binary(shim.to_string_lossy(), home.path());

    seal(&injected, &ws, "must roll back", None).unwrap_err();
    assert_eq!(std::fs::read(ws.join("preserved.bin")).unwrap(), bytes);
    assert_eq!(head_commit(&real_jj, &ws).unwrap(), parent_before);
    assert_eq!(
        bookmark_commit(&real_jj, &store, branch).unwrap(),
        bookmark_before
    );
    assert!(is_working_copy_dirty(&real_jj, &ws).unwrap());
}

#[test]
fn base_marker_round_trips() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir_all(dir.path().join(".jj")).unwrap();

    assert_eq!(read_base_marker(dir.path()), None);

    write_base_marker(dir.path(), "agent/CAIRN-2091-coordinator-0", "e4555f70").unwrap();
    assert_eq!(
        read_base_marker(dir.path()),
        Some((
            "agent/CAIRN-2091-coordinator-0".to_string(),
            "e4555f70".to_string()
        ))
    );
    assert!(dir.path().join(".jj").join("cairn-base").exists());

    write_base_marker(dir.path(), "main", "").unwrap();
    assert_eq!(
        read_base_marker(dir.path()),
        Some(("main".to_string(), String::new()))
    );
}

#[test]
#[serial_test::serial(jj)]
fn base_marker_provisions_and_survives_a_seal() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping base_marker_provisions_and_survives_a_seal: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    init_project(proj.path());
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&jj, &store, proj.path()).unwrap();

    let ws = wts.path().join("job");
    add_workspace(&jj, &store, &ws, "agent/CAIRN-1-builder-0", "main", None).unwrap();
    write_base_marker(&ws, "main", "deadbeef").unwrap();
    assert_eq!(
        read_base_marker(&ws),
        Some(("main".to_string(), "deadbeef".to_string()))
    );

    std::fs::write(ws.join("f.rs"), "code\n").unwrap();
    seal(&jj, &ws, "work", None).unwrap();
    assert_eq!(
        read_base_marker(&ws),
        Some(("main".to_string(), "deadbeef".to_string()))
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_seal_whose_export_is_refused_rolls_back_and_reports_the_unpublished_commit() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping seal_whose_export_is_refused_rolls_back: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let branch = "agent/CAIRN-3280-builder-0";
    let ws = wts.path().join("job");
    add_workspace(&jj, &store, &ws, branch, "main", None).unwrap();
    // WHY: git cannot write a ref whose path is a directory, so the export stays
    // refused however often it is retried.
    let main_commit = git_stdout(proj.path(), &["rev-parse", "refs/heads/main"]);
    git(
        proj.path(),
        &["update-ref", "-d", &format!("refs/heads/{branch}")],
    );
    git(
        proj.path(),
        &[
            "update-ref",
            &format!("refs/heads/{branch}/inner"),
            &main_commit,
        ],
    );

    let pre_seal_head = head_commit(&jj, &ws).unwrap();
    std::fs::write(ws.join("work.rs"), "agent work\n").unwrap();

    seal(&jj, &ws, "agent work", None).expect_err(
        "a seal that cannot publish must not \
            report success",
    );

    assert_eq!(
        head_commit(&jj, &ws).unwrap(),
        pre_seal_head,
        "the failed seal is rolled back, leaving no orphan commit behind"
    );
    assert_eq!(
        bookmark_commit(&jj, &store, branch).as_deref(),
        Some(pre_seal_head.as_str()),
        "the bookmark is back where it started"
    );
    assert_eq!(
        std::fs::read_to_string(ws.join("work.rs")).unwrap(),
        "agent work\n"
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_seal_in_a_checkout_cairn_does_not_own_commits_and_publishes_nothing() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping seal_in_a_checkout_cairn_does_not_own: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let branch = "agent/CAIRN-3280-builder-1";
    let ws = wts.path().join("job");
    add_workspace(&jj, &store, &ws, branch, "main", None).unwrap();
    let bookmark_before = bookmark_commit(&jj, &store, branch).unwrap();

    std::fs::remove_file(ws.join(".jj").join(BRANCH_MARKER)).unwrap();
    assert!(read_branch_marker(&ws).is_none());

    std::fs::write(ws.join("work.rs"), "somebody else's work\n").unwrap();
    let sealed =
        seal(&jj, &ws, "local commit", None).expect("an unowned checkout still commits locally");

    assert!(!sealed.sha.is_empty(), "the commit is real and addressable");
    assert_eq!(
        bookmark_commit(&jj, &store, branch).as_deref(),
        Some(bookmark_before.as_str()),
        "no bookmark may move in a checkout Cairn does not own"
    );
    let exported = cairn_platform::env::git()
        .args(["rev-parse", "--verify", &format!("refs/heads/{branch}")])
        .current_dir(proj.path())
        .output()
        .unwrap();
    assert!(
        !exported.status.success(),
        "no git ref may be written for a branch Cairn does not own"
    );
}

fn advance_project(repo: &Path) -> String {
    std::fs::write(repo.join("more.rs"), "more\n").unwrap();
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", "advance"]);
    let out = cairn_platform::env::git()
        .args(["rev-parse", "HEAD"])
        .current_dir(repo)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[test]
#[serial_test::serial(jj)]
fn add_workspace_after_project_git_advances() {
    let Some(bin) = jj_bin() else {
        eprintln!(
                "skipping add_workspace_after_project_git_advances: jj not resolvable via CAIRN_JJ_BIN/PATH"
            );
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    init_project(proj.path());
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");

    ensure_project_store(&jj, &store, proj.path()).unwrap();
    assert_eq!(
        bookmark_commit(&jj, &store, "main").unwrap(),
        git_stdout(proj.path(), &["rev-parse", "main"]),
        "initialization imports the backing Git bookmark without a second import"
    );
    add_workspace(
        &jj,
        &store,
        &wts.path().join("a"),
        "agent/CAIRN-1-x-0",
        "main",
        None,
    )
    .unwrap();

    let new_sha = advance_project(proj.path());

    ensure_project_store(&jj, &store, proj.path()).unwrap();
    add_workspace(
        &jj,
        &store,
        &wts.path().join("b"),
        "agent/CAIRN-2-x-0",
        &new_sha,
        None,
    )
    .unwrap();
    assert!(
        is_jj_dir(&wts.path().join("b")),
        "a later job on the advanced base must provision"
    );
}

// WHY: a routine git writer may hold `packed-refs.lock` longer than gix's
// one-second internal wait.
#[test]
#[serial_test::serial(jj)]
fn import_waits_for_a_held_then_released_packed_refs_lock() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping packed-refs retry test: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);
    let advanced = advance_project(proj.path());
    git(proj.path(), &["pack-refs", "--all"]);

    let lock = proj.path().join(".git").join("packed-refs.lock");
    std::fs::write(&lock, "held by test\n").unwrap();
    let release = lock.clone();
    let holder = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(1500));
        std::fs::remove_file(release).unwrap();
    });

    let started = std::time::Instant::now();
    import_git(&jj, &store).expect("import must retry until the ordinary Git lock is released");
    holder.join().unwrap();
    assert!(
        started.elapsed() >= std::time::Duration::from_secs(1),
        "the fixture must exercise gix's first lock timeout"
    );
    assert_eq!(
        bookmark_commit(&jj, &store, "main").as_deref(),
        Some(advanced.as_str())
    );
}

#[test]
#[serial_test::serial(jj)]
fn marker_failure_rolls_back_new_workspace_registration_bookmark_and_path() {
    let Some(bin) = jj_bin() else { return };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    let branch = "agent/CAIRN-2924-marker-failure";
    let ws = wts.path().join("job");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let error = add_workspace_with_marker_writer(
        &jj,
        &store,
        &ws,
        branch,
        "main",
        None,
        |_path, _branch| Err("injected branch marker failure".into()),
    )
    .unwrap_err();
    assert!(error.contains("injected branch marker failure"));
    assert!(!ws.exists(), "partial workspace directory is removed");
    assert!(bookmark_commit(&jj, &store, branch).is_none());
}

#[test]
#[serial_test::serial(jj)]
fn marker_failure_preserves_preexisting_branch_bookmark() {
    let Some(bin) = jj_bin() else { return };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    let branch = "agent/CAIRN-2924-existing-bookmark";
    provisioned_project(&bin, proj.path(), &store, &[]);
    jj.run(
        &store,
        &["bookmark", "create", branch, "-r", "main"],
        "seed existing bookmark",
    )
    .unwrap();
    let tip = bookmark_commit(&jj, &store, branch).unwrap();
    let ws = wts.path().join("job");

    add_workspace_with_marker_writer(&jj, &store, &ws, branch, "main", None, |_path, _branch| {
        Err("injected branch marker failure".into())
    })
    .unwrap_err();

    assert!(!ws.exists(), "new workspace path is rolled back");
    assert_eq!(
        bookmark_commit(&jj, &store, branch).as_deref(),
        Some(tip.as_str()),
        "rollback preserves the bookmark that predated this add"
    );
}

// WHY: the input is verbatim `jj diff --git` output from jj 0.42.
#[test]
fn parse_git_diff_classifies_modify_add_delete_with_counts() {
    let diff = "\
diff --git a/a.txt b/a.txt
index df967b96a5..f6474b4ea7 100644
--- a/a.txt
+++ b/a.txt
@@ -1,1 +1,3 @@
 base
+more
+loose
diff --git a/b.txt b/b.txt
deleted file mode 100644
index 3367afdbbf..0000000000
--- a/b.txt
+++ /dev/null
@@ -1,1 +0,0 @@
-old
diff --git a/c.txt b/c.txt
new file mode 100644
index 0000000000..fa49b07797
--- /dev/null
+++ b/c.txt
@@ -0,0 +1,1 @@
+new file
";
    let changes = parse_git_diff(diff);
    assert_eq!(changes.len(), 3, "{changes:?}");

    let a = &changes[0];
    assert_eq!(a.path, "a.txt");
    assert_eq!(a.status, "modified");
    assert_eq!((a.additions, a.deletions), (2, 0));
    assert_eq!(a.previous_path, None);

    let b = &changes[1];
    assert_eq!(b.path, "b.txt");
    assert_eq!(b.status, "deleted");
    assert_eq!((b.additions, b.deletions), (0, 1));

    let c = &changes[2];
    assert_eq!(c.path, "c.txt");
    assert_eq!(c.status, "added");
    assert_eq!((c.additions, c.deletions), (1, 0));
}

#[test]
fn parse_git_diff_reports_rename_with_previous_path() {
    let diff = "\
diff --git a/orig.txt b/renamed.txt
rename from orig.txt
rename to renamed.txt
index 83db48f84e..788e1a6204 100644
--- a/orig.txt
+++ b/renamed.txt
@@ -1,3 +1,4 @@
 line1
 line2
 line3
+added
";
    let changes = parse_git_diff(diff);
    assert_eq!(changes.len(), 1, "{changes:?}");
    let r = &changes[0];
    assert_eq!(r.status, "renamed");
    assert_eq!(r.path, "renamed.txt");
    assert_eq!(r.previous_path.as_deref(), Some("orig.txt"));
    assert_eq!((r.additions, r.deletions), (1, 0));
}

#[test]
fn parse_git_diff_counts_dashy_content_lines_inside_hunks() {
    let diff = "\
diff --git a/doc.md b/doc.md
index 1111111111..2222222222 100644
--- a/doc.md
+++ b/doc.md
@@ -1,2 +1,2 @@
 title
---- old rule
+++ new rule
";
    let changes = parse_git_diff(diff);
    assert_eq!(changes.len(), 1, "{changes:?}");
    let d = &changes[0];
    assert_eq!(d.path, "doc.md");
    assert_eq!(d.status, "modified");
    assert_eq!((d.additions, d.deletions), (1, 1));
}

#[test]
fn parse_git_diff_empty_is_empty() {
    assert!(parse_git_diff("").is_empty());
}

#[test]
#[serial_test::serial(jj)]
fn list_files_enumerates_jj_workspace_tracked_files() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping list_files_enumerates_jj_workspace_tracked_files: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let ws = wts.path().join("job");
    add_workspace(&jj, &store, &ws, "agent/CAIRN-1-builder-0", "main", None).unwrap();

    assert!(
        !ws.join(".git").exists() && ws.join(".jj").is_dir(),
        "workspace is non-colocated (.jj only, no .git)"
    );

    std::fs::create_dir_all(ws.join("src")).unwrap();
    std::fs::write(ws.join("src").join("feature.rs"), "code\n").unwrap();
    std::fs::write(ws.join("notes.md"), "notes\n").unwrap();
    seal(&jj, &ws, "add files", None).unwrap();

    let files = list_files(&jj, &ws).unwrap();
    assert!(
        files.iter().any(|f| f == "src/feature.rs"),
        "workspace-relative subdir path is listed: {files:?}"
    );
    assert!(
        files.iter().any(|f| f == "notes.md"),
        "top-level file is listed: {files:?}"
    );
    assert!(
        files.iter().any(|f| f == "shared.rs"),
        "the base commit's tracked files are listed too: {files:?}"
    );
    assert!(
        !files.iter().any(|f| f.starts_with(".jj")),
        "the .jj metadata dir never leaks into the listing: {files:?}"
    );
    assert!(
        files.windows(2).all(|w| w[0] <= w[1]),
        "listing is sorted: {files:?}"
    );
}

#[test]
#[serial_test::serial(jj)]
fn head_commit_returns_base_then_sealed() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping head_commit_returns_base_then_sealed: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    init_project(proj.path());
    let base_sha = git_stdout(proj.path(), &["rev-parse", "HEAD"]);
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&jj, &store, proj.path()).unwrap();

    let ws = wts.path().join("job");
    add_workspace(&jj, &store, &ws, "agent/CAIRN-1-builder-0", "main", None).unwrap();

    assert_eq!(
        head_commit(&jj, &ws).unwrap(),
        base_sha,
        "head_commit of a fresh workspace is the base sha"
    );

    std::fs::write(ws.join("mod.rs"), "code\n").unwrap();
    let sealed = seal(&jj, &ws, "agent work", None).unwrap();
    let head = head_commit(&jj, &ws).unwrap();
    assert_ne!(head, base_sha, "head advanced past base after seal");
    assert!(
        head.starts_with(&sealed.sha),
        "head_commit ({head}) is the sealed commit ({})",
        sealed.sha
    );
}

#[test]
fn logical_tree_hash_accepts_plain_git_repository() {
    let repo = TempDir::new().unwrap();
    init_project(repo.path());
    let commit = git_stdout(repo.path(), &["rev-parse", "HEAD"]);
    let expected_tree = git_stdout(repo.path(), &["rev-parse", "HEAD^{tree}"]);
    let jj = JjEnv::resolve("jj-must-not-be-needed", repo.path());

    assert_eq!(
        logical_tree_hash(&jj, repo.path(), &commit).unwrap(),
        expected_tree
    );
    assert_eq!(
        tree_entries(&jj, repo.path(), &commit).unwrap(),
        vec![(
            "shared.rs".to_string(),
            git_stdout(repo.path(), &["rev-parse", "HEAD:shared.rs"])
        )]
    );
}

#[test]
fn own_patch_survives_a_clean_replay_and_moves_with_the_change() {
    let repo = TempDir::new().unwrap();
    let path = repo.path();
    init_project(path);
    let lines: Vec<String> = (1..=30).map(|n| format!("line {n}")).collect();
    std::fs::write(path.join("a.txt"), lines.join("\n") + "\n").unwrap();
    git(path, &["add", "-A"]);
    git(path, &["commit", "-q", "-m", "seed"]);

    git(path, &["checkout", "-q", "-b", "feature"]);
    let edit = |path: &Path, from: &str, to: &str| {
        let text = std::fs::read_to_string(path.join("a.txt")).unwrap();
        std::fs::write(path.join("a.txt"), text.replacen(from, to, 1)).unwrap();
    };
    edit(path, "line 15\n", "line fifteen\n");
    git(path, &["commit", "-q", "-am", "feature"]);
    let jj = JjEnv::resolve("jj-must-not-be-needed", path);
    let head = |path: &Path| git_stdout(path, &["rev-parse", "feature"]);
    let main = |path: &Path| git_stdout(path, &["rev-parse", "main"]);
    let advance_main = |path: &Path, change: &dyn Fn(&Path)| {
        git(path, &["checkout", "-q", "main"]);
        change(path);
        git(path, &["add", "-A"]);
        git(path, &["commit", "-q", "-m", "main advances"]);
        git(path, &["checkout", "-q", "feature"]);
        git(path, &["rebase", "-q", "main"]);
    };
    let original = own_patch_against(&jj, path, &head(path), &main(path)).unwrap();
    assert!(
        original.patch.contains("+line fifteen"),
        "{}",
        original.patch
    );

    let before = head(path);
    advance_main(path, &|path| {
        std::fs::write(path.join("b.txt"), "b\n").unwrap()
    });
    advance_main(path, &|path| {
        edit(path, "line 1\n", "new 0\nnew 0b\nline 1\n")
    });
    advance_main(path, &|path| edit(path, "line 29\n", "line twenty-nine\n"));
    let replayed = own_patch_against(&jj, path, &head(path), &main(path)).unwrap();
    assert_ne!(head(path), before, "each advance rewrote the branch tip");
    assert_ne!(replayed.base, original.base, "the fork point moved");
    assert_eq!(replayed.patch, original.patch);
    assert_eq!(
        own_patch_against(&jj, path, &before, &main(path)).unwrap(),
        original,
        "the pre-replay tip still reads against the base it was on"
    );

    advance_main(path, &|path| edit(path, "line 18\n", "line eighteen\n"));
    let near = own_patch_against(&jj, path, &head(path), &main(path)).unwrap();
    assert_ne!(near.patch, original.patch);

    let settled = own_patch_against(&jj, path, &head(path), &main(path)).unwrap();
    edit(path, "line 20\n", "line twenty\n");
    git(path, &["commit", "-q", "-am", "more"]);
    let committed = own_patch_against(&jj, path, &head(path), &main(path)).unwrap();
    assert_eq!(committed.base, settled.base);
    assert_ne!(committed.patch, settled.patch);
}

#[test]
fn parse_ls_tree_extracts_sorted_path_blob_pairs() {
    let out = "100644 blob aaa\tsrc/b.rs\x00100644 blob bbb\tsrc/a.rs\x00";
    assert_eq!(
        super::parse_ls_tree(out),
        vec![
            ("src/a.rs".to_string(), "bbb".to_string()),
            ("src/b.rs".to_string(), "aaa".to_string()),
        ]
    );
}

#[test]
fn parse_grep_z_reads_path_line_and_text() {
    let out = "abc:src/a.rs\x0012\x00assert_eq!(v, \"0256\"); // a: b\nabc:scripts/b.ts\x003\x00x('0256')\n";
    assert_eq!(
        super::parse_grep_z(out, "abc"),
        vec![
            super::GrepHit {
                path: "src/a.rs".into(),
                line: 12,
                text: "assert_eq!(v, \"0256\"); // a: b".into(),
            },
            super::GrepHit {
                path: "scripts/b.ts".into(),
                line: 3,
                text: "x('0256')".into(),
            },
        ]
    );
}

#[test]
fn parse_cat_file_batch_reads_length_delimited_records() {
    let body = "[package]\n\nname = \"x\"\n";
    let mut out = Vec::new();
    out.extend_from_slice(format!("aaa blob {}\n", body.len()).as_bytes());
    out.extend_from_slice(body.as_bytes());
    out.push(b'\n');
    out.extend_from_slice(b"deadbeef missing\n");
    out.extend_from_slice(b"ccc tree 4\n");
    out.extend_from_slice(b"xxxx\n");
    out.extend_from_slice(b"bbb blob 2\n");
    out.extend_from_slice(b"hi\n");

    let blobs = super::parse_cat_file_batch(&out);
    assert_eq!(blobs.len(), 2, "only blob records carry content");
    assert_eq!(blobs["aaa"], body.as_bytes());
    assert_eq!(blobs["bbb"], b"hi");

    let truncated = &out[..out.len() - 2];
    let blobs = super::parse_cat_file_batch(truncated);
    assert!(blobs.contains_key("aaa"));
    assert!(!blobs.contains_key("bbb"));

    assert!(super::parse_cat_file_batch(b"").is_empty());
}

#[test]
#[serial_test::serial(jj)]
fn read_blobs_returns_sealed_tree_content_without_a_checkout() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping read_blobs_returns_sealed_tree_content: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    let ws = wts.path().join("a");
    provisioned_project(
        &bin,
        proj.path(),
        &store,
        &[(std::path::Path::new(&ws), "agent/CAIRN-1-builder-0")],
    );

    let manifest = "[package]\nname = \"probe\"\n";
    std::fs::write(ws.join("Cargo.toml"), manifest).unwrap();
    seal(&jj, &ws, "add a manifest", None).unwrap();
    let commit = head_commit(&jj, &ws).unwrap();

    let entries = super::tree_entries(&jj, &ws, &commit).unwrap();
    let blob = entries
        .iter()
        .find(|(path, _)| path == "Cargo.toml")
        .map(|(_, blob)| blob.clone())
        .expect("the sealed tree lists the manifest");

    let blobs = super::read_blobs(&jj, &ws, &[blob.as_str()]).unwrap();
    assert_eq!(
        blobs.get(&blob).map(|bytes| String::from_utf8_lossy(bytes)),
        Some(std::borrow::Cow::Borrowed(manifest)),
        "the manifest's bytes come back by object id alone"
    );
    assert!(
        super::read_blobs(&jj, &ws, &[]).unwrap().is_empty(),
        "an empty id list spawns nothing"
    );
}

#[test]
#[serial_test::serial(jj)]
fn merge_sides_read_in_process_match_the_jj_reader() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping merge_sides_read_in_process_match_the_jj_reader: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);
    let commit = |parents: &[&str], files: &[(&str, Option<&[u8]>)]| {
        let mut args = vec!["new"];
        args.extend(parents);
        jj.run(&store, &args, "new fixture commit").unwrap();
        for (path, content) in files {
            let file = store.join(path);
            match content {
                Some(bytes) => {
                    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
                    std::fs::write(file, bytes).unwrap();
                }
                None => std::fs::remove_file(file).unwrap(),
            }
        }
        jj.run(&store, &["describe", "-m", "fixture"], "describe fixture")
            .unwrap();
        jj.run(
            &store,
            &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
            "fixture commit id",
        )
        .unwrap()
    };
    let base = commit(
        &["main"],
        &[
            ("shared.txt", Some(b"one\ntwo\n")),
            ("dir/inner.txt", Some(b"inner\n")),
            ("blob.bin", Some(&[0xff, 0xfe, 0x00])),
        ],
    );
    let ours = commit(
        &[&base],
        &[
            ("shared.txt", Some(b"ours\ntwo\n")),
            ("added.txt", Some(b"  edge whitespace  \n\n")),
        ],
    );
    let theirs = commit(
        &[&base],
        &[("shared.txt", Some(b"theirs\ntwo\n")), ("blob.bin", None)],
    );
    let conflicted = commit(&[&ours, &theirs], &[]);
    let paths: Vec<String> = ["shared.txt", "added.txt", "blob.bin", "dir", "missing.txt"]
        .map(String::from)
        .to_vec();
    let commands_built = || super::env::COMMANDS_BUILT.with(std::cell::Cell::get);

    for (tip, jj_commands) in [(&ours, 0), (&conflicted, 2)] {
        let expected = read_sides_via_cli(&jj, &store, &base, tip, &theirs, &paths);
        let before = commands_built();
        let read = read_sides_for_paths(&jj, &store, &base, tip, &theirs, &paths);
        assert_eq!(
            commands_built() - before,
            jj_commands,
            "only a recorded conflict is asked of jj, one probe and one read"
        );
        assert_eq!(read, expected, "tip {tip}");
    }
    let read = read_sides_for_paths(&jj, &store, &base, &conflicted, &theirs, &paths);
    let Ok(MergeSides {
        ours: FileContent::Text(shared),
        ..
    }) = &read[0].1
    else {
        panic!("the conflicted side reads as text: {:?}", read[0]);
    };
    assert!(
        shared.contains("<<<<<<<"),
        "a recorded conflict reads with jj's markers: {shared}"
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_whole_file_restore_that_would_drop_incoming_work_is_detected_and_remediable() {
    let Some(bin) = jj_bin() else {
        eprintln!(
            "skipping a_whole_file_restore_that_would_drop_incoming_work_is_detected_and_remediable: jj not resolvable"
        );
        return;
    };
    const BASE: &str = "header\nbody-1\nbody-2\nbody-3\n";
    const OURS: &str = "header-from-branch\nbody-1\nbody-2\nbody-3\n";
    const THEIRS: &str =
        "header-from-main\nbody-1\nbody-2\nbody-3\ntimeout_secs = 30\nretries = 3\n";

    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let advance_main = |content: &str, message: &str| {
        jj.run(&store, &["new", "main"], "new on main").unwrap();
        std::fs::write(store.join("shared.rs"), content).unwrap();
        jj.run(&store, &["describe", "-m", message], "describe main")
            .unwrap();
        jj.run(
            &store,
            &["bookmark", "set", "main", "-r", "@"],
            "advance main",
        )
        .unwrap();
    };

    advance_main(BASE, "base content both sides fork from");

    let branch = "agent/CAIRN-3627-builder-0";
    let ws = wts.path().join("builder");
    add_workspace(&jj, &store, &ws, branch, "main", None).unwrap();
    for (file, content, message) in [
        ("one.rs", "one\n", "first: add one"),
        ("two.rs", "two\n", "second: add two"),
        ("shared.rs", OURS, "branch rewrites the header"),
        ("four.rs", "four\n", "fourth: add four"),
    ] {
        std::fs::write(ws.join(file), content).unwrap();
        seal(&jj, &ws, message, None).unwrap();
    }

    advance_main(THEIRS, "main rewrites the header and appends config");

    let snapshot = capture_branch_advance(&store, branch, "main").unwrap();
    let Err(AdvanceComputeError::Conflict(diagnostic)) =
        compute_branch_advance(&jj, snapshot, None, Duration::from_secs(60))
    else {
        panic!("precondition: the two header edits must conflict");
    };
    let paths = diagnostic.conflicting_paths();
    assert_eq!(paths, vec!["shared.rs".to_string()]);
    let (base, theirs) = (
        diagnostic.base.clone().unwrap(),
        diagnostic.theirs.clone().unwrap(),
    );

    let unresolved_tip = bookmark_commit(&jj, &store, branch).unwrap();
    let assessed = assess_paths(&jj, &store, &base, &unresolved_tip, &theirs, &paths);
    let RestoreVerdict::Lossy(dropped) = &assessed[0].verdict else {
        panic!(
            "a whole-file restore that discards the appended config must be reported as lossy, \
             got {:?}",
            assessed[0].verdict
        );
    };
    assert!(
        dropped.diff.contains("+timeout_secs = 30") && dropped.diff.contains("+retries = 3"),
        "the diff names exactly the incoming work the restore would drop: {}",
        dropped.diff
    );
    assert_eq!(
        dropped.candidate,
        THEIRS.replace("header-from-main", "header-from-branch"),
        "the candidate keeps the branch's header and carries main's appended config"
    );

    update_stale(&jj, &ws).unwrap();
    std::fs::write(ws.join("shared.rs"), &dropped.candidate).unwrap();
    seal(
        &jj,
        &ws,
        "carry the incoming config alongside the resolution",
        None,
    )
    .unwrap();

    let resolved_tip = bookmark_commit(&jj, &store, branch).unwrap();
    assert_eq!(
        assess_paths(&jj, &store, &base, &resolved_tip, &theirs, &paths)[0].verdict,
        RestoreVerdict::Lossless,
        "once the tip carries both sides the whole-file restore is exactly right"
    );

    let snapshot = capture_branch_advance(&store, branch, "main").unwrap();
    let candidate = compute_branch_advance(
        &jj,
        snapshot,
        Some(&ResolutionCarry::from_tip(&resolved_tip, &paths)),
        Duration::from_secs(60),
    )
    .unwrap();
    assert_eq!(bookmark_commit(&jj, &store, branch).unwrap(), resolved_tip);
    install_branch_advance_exported(&jj, candidate)
        .unwrap()
        .export
        .unwrap();
    let landed = String::from_utf8(file_show(&jj, &store, branch, "shared.rs").unwrap()).unwrap();
    assert!(
        landed.contains("header-from-branch"),
        "the branch's resolution survives: {landed}"
    );
    assert!(
        landed.contains("timeout_secs = 30") && landed.contains("retries = 3"),
        "and the incoming work that used to vanish is still there: {landed}"
    );
    assert_eq!(
        landed, dropped.candidate,
        "the tip holds the committed candidate"
    );

    let dest = bookmark_commit(&jj, &store, "main").unwrap();
    let range = format!("{dest}..bookmarks(exact:{branch:?})");
    let replayed = commits_oldest_first(&jj, &store, &range);
    let subjects: Vec<&str> = replayed
        .iter()
        .map(|(_, subject)| subject.as_str())
        .collect();
    assert_eq!(
        subjects,
        vec![
            "first: add one",
            "second: add two",
            "branch rewrites the header",
            "fourth: add four"
        ]
    );
    assert!(conflicted_commits(&jj, &store, &range).is_empty());
    assert_eq!(
        String::from_utf8(file_show(&jj, &store, &replayed[2].0, "shared.rs").unwrap()).unwrap(),
        dropped.candidate
    );
    for (commit, subject) in [&replayed[0], &replayed[1], &replayed[3]] {
        assert_eq!(
            description_of(&jj, &store, commit).trim_end(),
            subject.as_str(),
            "a commit the heal did not change carries no note"
        );
    }
    assert_eq!(commit_summary(&jj, &store, &replayed[3].0), "A four.rs");
}

fn current_op_id(jj: &JjEnv, store: &Path) -> String {
    jj.run(
        store,
        &["op", "log", "--no-graph", "-n", "1", "-T", "id"],
        "current op id",
    )
    .unwrap()
    .trim()
    .to_string()
}

const DIV_INT: &str = "agent/CAIRN-2100-coordinator-0";
const DIV_SIBLING: &str = "agent/CAIRN-1-builder-0";

struct DivergenceFixture {
    _home: TempDir,
    _proj: TempDir,
    _wts: TempDir,
    jj: JjEnv,
    store: PathBuf,
}

fn setup_divergence_fixture(bin: &str) -> DivergenceFixture {
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(bin, proj.path(), &store, &[]);
    add_workspace(
        &jj,
        &store,
        &wts.path().join("coord"),
        DIV_INT,
        "main",
        None,
    )
    .unwrap();
    let ws_sibling = wts.path().join("sibling");
    add_workspace(&jj, &store, &ws_sibling, DIV_SIBLING, DIV_INT, None).unwrap();
    std::fs::write(ws_sibling.join("shared.rs"), "sibling-edit\n").unwrap();
    seal(&jj, &ws_sibling, "sibling edits shared", None).unwrap();
    DivergenceFixture {
        _home: home,
        _proj: proj,
        _wts: wts,
        jj,
        store,
    }
}

fn advance_int_conflicting(jj: &JjEnv, store: &Path, content: &str) -> String {
    jj.run(store, &["new", DIV_INT], "new on int").unwrap();
    std::fs::write(store.join("shared.rs"), content).unwrap();
    jj.run(
        store,
        &["describe", "-m", "int advances shared"],
        "describe int",
    )
    .unwrap();
    let tip = jj
        .run(
            store,
            &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
            "int tip",
        )
        .unwrap()
        .trim()
        .to_string();
    jj.run(
        store,
        &[
            "bookmark",
            "set",
            DIV_INT,
            "-r",
            "@",
            "--ignore-working-copy",
        ],
        "advance int bookmark",
    )
    .unwrap();
    tip
}

// WHY: the change id is captured before the fork because the forked bookmark
// itself goes divergent.
fn fork_conflicted_and_clean(
    jj: &JjEnv,
    store: &Path,
    conflicting_dest: &str,
) -> (String, String, String) {
    let cid = change_id_of(jj, store, DIV_SIBLING);
    let base_op = current_op_id(jj, store);
    jj.run(
        store,
        &[
            "rebase",
            "-b",
            DIV_SIBLING,
            "-o",
            conflicting_dest,
            "--ignore-working-copy",
            "--at-op",
            &base_op,
        ],
        "fork conflicted twin",
    )
    .unwrap();
    jj.run(
        store,
        &[
            "describe",
            DIV_SIBLING,
            "-m",
            "agent resolved re-seal",
            "--ignore-working-copy",
            "--at-op",
            &base_op,
        ],
        "fork clean twin",
    )
    .unwrap();
    // WHY: any normal jj command merges the divergent op heads.
    let _ = jj.run(
        store,
        &[
            "log",
            "-r",
            "root()",
            "--no-graph",
            "-T",
            "commit_id",
            "--ignore-working-copy",
        ],
        "trigger op merge",
    );
    let ids = visible_commit_ids_for_change(jj, store, &cid);
    assert_eq!(ids.len(), 2, "fork mints exactly two twins");
    let conflicted = ids
        .iter()
        .find(|c| revset_has_conflict(jj, store, c).unwrap())
        .cloned()
        .expect("one conflicted twin");
    let clean = ids
        .iter()
        .find(|c| !revset_has_conflict(jj, store, c).unwrap())
        .cloned()
        .expect("one clean twin");
    (cid, conflicted, clean)
}

#[test]
#[serial_test::serial(jj)]
fn collapse_self_heals_one_conflicted_one_clean_twin() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping collapse_self_heals_one_conflicted_one_clean_twin: jj not resolvable");
        return;
    };
    let fx = setup_divergence_fixture(&bin);
    let dest = advance_int_conflicting(&fx.jj, &fx.store, "int-advanced\n");
    let (cid, conflicted, clean) = fork_conflicted_and_clean(&fx.jj, &fx.store, &dest);

    fx.jj
        .run(
            &fx.store,
            &[
                "bookmark",
                "set",
                DIV_SIBLING,
                "-r",
                &clean,
                "--ignore-working-copy",
            ],
            "pin bookmark to clean twin",
        )
        .unwrap();

    assert_eq!(visible_commits_for_change(&fx.jj, &fx.store, &cid), 2);
    assert!(revset_has_conflict(&fx.jj, &fx.store, &conflicted).unwrap());
    assert!(!revset_has_conflict(&fx.jj, &fx.store, &clean).unwrap());

    let outcome = collapse_divergent_bookmark(&fx.jj, &fx.store, DIV_SIBLING).unwrap();
    assert_eq!(
        outcome,
        CollapseOutcome::Collapsed {
            kept: clean.clone(),
            abandoned: vec![conflicted.clone()],
        }
    );
    assert_eq!(
        visible_commits_for_change(&fx.jj, &fx.store, &cid),
        1,
        "the change resolves to a single visible commit after collapse"
    );
    assert_eq!(
        bookmark_commit(&fx.jj, &fx.store, DIV_SIBLING).unwrap(),
        clean,
        "the bookmark points at the surviving clean twin"
    );
}

#[test]
#[serial_test::serial(jj)]
fn collapse_holds_when_multiple_clean_twins() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping collapse_holds_when_multiple_clean_twins: jj not resolvable");
        return;
    };
    let fx = setup_divergence_fixture(&bin);
    let cid = change_id_of(&fx.jj, &fx.store, DIV_SIBLING);
    let base_op = current_op_id(&fx.jj, &fx.store);
    for (msg, label) in [("twin a", "fork clean a"), ("twin b", "fork clean b")] {
        fx.jj
            .run(
                &fx.store,
                &[
                    "describe",
                    DIV_SIBLING,
                    "-m",
                    msg,
                    "--ignore-working-copy",
                    "--at-op",
                    &base_op,
                ],
                label,
            )
            .unwrap();
    }
    let _ = fx.jj.run(
        &fx.store,
        &[
            "log",
            "-r",
            "root()",
            "--no-graph",
            "-T",
            "commit_id",
            "--ignore-working-copy",
        ],
        "trigger op merge",
    );
    let ids = visible_commit_ids_for_change(&fx.jj, &fx.store, &cid);
    assert_eq!(ids.len(), 2);
    assert!(ids
        .iter()
        .all(|c| !revset_has_conflict(&fx.jj, &fx.store, c).unwrap()));
    fx.jj
        .run(
            &fx.store,
            &[
                "bookmark",
                "set",
                DIV_SIBLING,
                "-r",
                &ids[0],
                "--ignore-working-copy",
            ],
            "pin bookmark",
        )
        .unwrap();
    let pinned = bookmark_commit(&fx.jj, &fx.store, DIV_SIBLING).unwrap();

    let outcome = collapse_divergent_bookmark(&fx.jj, &fx.store, DIV_SIBLING).unwrap();
    assert!(
        matches!(outcome, CollapseOutcome::Ambiguous { .. }),
        "two clean twins are ambiguous: {outcome:?}"
    );
    assert_eq!(visible_commits_for_change(&fx.jj, &fx.store, &cid), 2);
    assert_eq!(
        bookmark_commit(&fx.jj, &fx.store, DIV_SIBLING).unwrap(),
        pinned
    );
}

#[test]
#[serial_test::serial(jj)]
fn collapse_noops_on_healthy_bookmark() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping collapse_noops_on_healthy_bookmark: jj not resolvable");
        return;
    };
    let fx = setup_divergence_fixture(&bin);
    let cid = change_id_of(&fx.jj, &fx.store, DIV_SIBLING);
    let before = bookmark_commit(&fx.jj, &fx.store, DIV_SIBLING).unwrap();
    assert_eq!(visible_commits_for_change(&fx.jj, &fx.store, &cid), 1);

    let outcome = collapse_divergent_bookmark(&fx.jj, &fx.store, DIV_SIBLING).unwrap();
    assert_eq!(outcome, CollapseOutcome::NotDivergent);
    assert_eq!(
        bookmark_commit(&fx.jj, &fx.store, DIV_SIBLING).unwrap(),
        before
    );
}

pub(super) struct WedgedHub {
    _home: TempDir,
    _proj: TempDir,
    _wts: TempDir,
    _origin: TempDir,
    pub(super) jj: JjEnv,
    pub(super) store: PathBuf,
    pub(super) int: &'static str,
    pub(super) child: &'static str,
}

pub(super) fn setup_wedged_hub(bin: &str) -> WedgedHub {
    let home = TempDir::new().unwrap();
    let origin = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    git(origin.path(), &["init", "-q", "--bare", "-b", "main"]);
    init_project(proj.path());
    git(
        proj.path(),
        &["remote", "add", "origin", &origin.path().to_string_lossy()],
    );
    git(proj.path(), &["push", "-q", "origin", "main"]);
    let jj = JjEnv::resolve(bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&jj, &store, proj.path()).unwrap();

    let int = "agent/CAIRN-2241-coordinator-0";
    let ws_coord = wts.path().join("coord");
    add_workspace(&jj, &store, &ws_coord, int, "main", None).unwrap();
    push_bookmark_to_origin(&jj, &store, int);
    std::fs::write(ws_coord.join("shared.rs"), "hub-edit\n").unwrap();
    seal(&jj, &ws_coord, "hub edits shared", None).unwrap();

    let child = "agent/CAIRN-2284-builder-0";
    let ws_child = wts.path().join("child");
    add_workspace(&jj, &store, &ws_child, child, int, None).unwrap();
    std::fs::write(ws_child.join("child.rs"), "child-work\n").unwrap();
    seal(&jj, &ws_child, "child work", None).unwrap();

    jj.run(&store, &["new", "main"], "new on main").unwrap();
    std::fs::write(store.join("shared.rs"), "main-advanced\n").unwrap();
    jj.run(
        &store,
        &["describe", "-m", "main advances shared"],
        "describe main",
    )
    .unwrap();
    let main_tip = jj
        .run(
            &store,
            &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
            "main tip",
        )
        .unwrap()
        .trim()
        .to_string();
    jj.run(
        &store,
        &[
            "bookmark",
            "set",
            "main",
            "-r",
            "@",
            "--ignore-working-copy",
        ],
        "advance main",
    )
    .unwrap();

    rebase_recording_conflict(&jj, &store, int, "main");
    assert!(branch_has_conflict(&jj, &store, int).unwrap());
    update_stale(&jj, &ws_coord).unwrap();
    std::fs::write(ws_coord.join("shared.rs"), "hub-resolved\n").unwrap();
    seal(&jj, &ws_coord, "resolve hub conflict", None).unwrap();
    assert!(!branch_has_conflict(&jj, &store, int).unwrap());

    assert!(branch_has_conflict(&jj, &store, child).unwrap());
    update_stale(&jj, &ws_child).unwrap();
    std::fs::write(ws_child.join("shared.rs"), "hub-resolved\n").unwrap();
    seal(&jj, &ws_child, "resolve child conflict", None).unwrap();
    assert!(!branch_has_conflict(&jj, &store, child).unwrap());

    assert_eq!(
        flatten_state(&jj, &store, &main_tip, int).unwrap(),
        FlattenState::IntermediateOnly,
        "hub: clean tip over a conflicted intermediate"
    );

    WedgedHub {
        _home: home,
        _proj: proj,
        _wts: wts,
        _origin: origin,
        jj,
        store,
        int,
        child,
    }
}

fn count_commits(jj: &JjEnv, store: &Path, range: &str) -> usize {
    jj.run(
        store,
        &[
            "log",
            "-r",
            range,
            "--no-graph",
            "-T",
            "commit_id ++ \"\\n\"",
            "--ignore-working-copy",
        ],
        "count commits",
    )
    .unwrap()
    .lines()
    .filter(|l| !l.trim().is_empty())
    .count()
}

#[test]
fn an_incomplete_rollback_outranks_a_nested_lost_lock() {
    let compound = format!(
        "jj rebase of `b` onto `main` moved the bookmark, and exporting it to git failed: The \
         lock for the packed-ref file could not be obtained\n\
         packed-refs lock: contention — held by live process 77 (git) after 30s\n{}",
        rollback_incomplete(
            "rolling the rebase back to operation op1 also failed: The lock for \
                             the packed-ref file could not be obtained"
        )
    );
    assert_eq!(reconcile_failure_kind(&compound), ROLLBACK_FAILED);
    assert!(!reconcile_failure_is_ref_lock(ROLLBACK_FAILED));
    assert!(!reconcile_failure_is_permanent(ROLLBACK_FAILED));
}

#[test]
fn lost_packed_refs_locks_classify_as_infrastructure_never_permanent() {
    let contention = "jj rebase failed: Internal error: Unexpected error from backend\n\
                      The lockfile at '/r/.git/packed-refs.lock' might need manual deletion.\n\
                      packed-refs lock: contention — held by live process 77 (git) after 30s";
    let stale = "jj rebase failed: The lock for the packed-ref file could not be obtained\n\
                 packed-refs lock: stale — older than 30s with no live holder, not removed: \
                 the lock was replaced after stale-lock proof";
    let bare = "seal failed: The lock for the packed-ref file could not be obtained";
    assert_eq!(reconcile_failure_kind(contention), REF_LOCK_CONTENTION);
    assert_eq!(reconcile_failure_kind(stale), REF_LOCK_STALE);
    assert_eq!(
        reconcile_failure_kind(bare),
        REF_LOCK_CONTENTION,
        "a lock lost outside patience carries no line and is still contention"
    );
    for kind in [REF_LOCK_CONTENTION, REF_LOCK_STALE] {
        assert!(!reconcile_failure_is_permanent(kind));
        assert!(reconcile_failure_is_ref_lock(kind));
    }
}

#[cfg(test)]
fn advance_store_main(jj: &JjEnv, store: &Path) -> String {
    jj.run(
        store,
        &["new", "main", "-m", "store advance"],
        "test: new child of main",
    )
    .unwrap();
    jj.run(
        store,
        &[
            "bookmark",
            "set",
            "main",
            "-r",
            "@",
            "--ignore-working-copy",
        ],
        "test: move store main bookmark forward",
    )
    .unwrap();
    bookmark_commit(jj, store, "main").unwrap()
}

#[test]
#[serial_test::serial(jj)]
fn export_reattaches_detached_main_checkout() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping export_reattaches_detached_main_checkout: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    assert_eq!(
        git_stdout(proj.path(), &["symbolic-ref", "HEAD"]),
        "refs/heads/main"
    );
    let main_before = git_stdout(proj.path(), &["rev-parse", "main"]);

    let store_main = advance_store_main(&jj, &store);
    assert_ne!(
        store_main, main_before,
        "the store's main must have advanced"
    );

    export_git_preserving_checkout(&jj, &store, true, "test export").unwrap();

    assert_eq!(
        git_stdout(proj.path(), &["symbolic-ref", "HEAD"]),
        "refs/heads/main",
        "HEAD must be re-attached to main after the export detached it"
    );
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", "HEAD"]),
        store_main,
        "the checkout must be fast-forwarded to the exported main tip"
    );
}

#[test]
#[serial_test::serial(jj)]
fn export_moving_a_non_checkout_branch_leaves_head_attached() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping export_moving_a_non_checkout_branch_leaves_head_attached: jj missing");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let main_before = git_stdout(proj.path(), &["rev-parse", "main"]);

    jj.run(
        &store,
        &["new", "main", "-m", "agent work"],
        "test: agent commit",
    )
    .unwrap();
    jj.run(
        &store,
        &[
            "bookmark",
            "create",
            "agent/foo",
            "-r",
            "@",
            "--ignore-working-copy",
        ],
        "test: create agent bookmark",
    )
    .unwrap();

    export_git_preserving_checkout(&jj, &store, true, "test export").unwrap();

    assert_eq!(
        git_stdout(proj.path(), &["symbolic-ref", "HEAD"]),
        "refs/heads/main",
        "HEAD must stay attached to main when the export did not move main"
    );
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", "main"]),
        main_before,
        "main must be unchanged"
    );
}

#[test]
#[serial_test::serial(jj)]
fn export_leaves_preexisting_detached_head_alone() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping export_leaves_preexisting_detached_head_alone: jj missing");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    git(proj.path(), &["checkout", "--detach", "HEAD"]);
    assert!(
        !cairn_platform::env::git()
            .args(["symbolic-ref", "-q", "HEAD"])
            .current_dir(proj.path())
            .status()
            .unwrap()
            .success(),
        "precondition: HEAD is detached"
    );

    advance_store_main(&jj, &store);
    export_git_preserving_checkout(&jj, &store, true, "test export").unwrap();

    assert!(
        !cairn_platform::env::git()
            .args(["symbolic-ref", "-q", "HEAD"])
            .current_dir(proj.path())
            .status()
            .unwrap()
            .success(),
        "a user-deliberate detached HEAD must be left detached"
    );
}

#[test]
#[serial_test::serial(jj)]
fn export_with_dirty_tree_leaves_head_detached_and_preserves_edits() {
    let Some(bin) = jj_bin() else {
        eprintln!(
            "skipping export_with_dirty_tree_leaves_head_detached_and_preserves_edits: jj missing"
        );
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    std::fs::write(proj.path().join("shared.rs"), "UNCOMMITTED USER WORK\n").unwrap();

    advance_store_main(&jj, &store);
    export_git_preserving_checkout(&jj, &store, true, "test export").unwrap();

    assert!(
        !cairn_platform::env::git()
            .args(["symbolic-ref", "-q", "HEAD"])
            .current_dir(proj.path())
            .status()
            .unwrap()
            .success(),
        "HEAD must stay detached rather than reset away a dirty tree"
    );
    assert_eq!(
        std::fs::read_to_string(proj.path().join("shared.rs")).unwrap(),
        "UNCOMMITTED USER WORK\n",
        "the uncommitted user edit must be preserved"
    );
}

#[test]
fn is_stale_error_classifies_the_stale_family() {
    assert!(is_stale_error(
        "seal refused: workspace `agent/x` is behind its branch tip — the branch advanced"
    ));
    assert!(!is_stale_error(LOST_SEAL_MSG));
    // WHY: the conflicted-branch refusal deliberately omits the "behind its branch
    // tip" phrase, so it must preserve the working copy rather than be discarded as stale.
    assert!(!is_stale_error(CONFLICTED_BRANCH_SEAL_MSG));
}

#[test]
fn is_conflicted_branch_seal_error_classifies_the_conflicted_branch_message() {
    assert!(is_conflicted_branch_seal_error(&format!(
        "Applied file changes but the seal was refused: {CONFLICTED_BRANCH_SEAL_MSG}. ..."
    )));
    assert!(!is_conflicted_branch_seal_error(
        "seal refused: workspace `agent/x` is behind its branch tip"
    ));
}

#[test]
fn is_lost_seal_error_classifies_the_lost_seal_marker() {
    assert!(is_lost_seal_error(&format!(
        "Applied file changes but commit failed: {LOST_SEAL_MSG}; the worktree was restored."
    )));
    assert!(!is_lost_seal_error(
        "seal refused: workspace `agent/x` is behind its branch tip"
    ));
}

#[test]
#[serial_test::serial(jj)]
fn scoped_dirty_measures_whole_and_scoped_paths() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping scoped_dirty_measures_whole_and_scoped_paths: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    let ws = wts.path().join("w");
    provisioned_project(
        &bin,
        proj.path(),
        &store,
        &[(std::path::Path::new(&ws), "agent/cairn-1-builder-0")],
    );

    assert!(!scoped_dirty(&jj, &ws, &[]).unwrap());

    std::fs::write(ws.join("a.txt"), "change\n").unwrap();
    assert!(scoped_dirty(&jj, &ws, &[]).unwrap());
    assert!(scoped_dirty(&jj, &ws, &["a.txt"]).unwrap());
    assert!(
        !scoped_dirty(&jj, &ws, &["shared.rs"]).unwrap(),
        "a scoped check on an untouched path is clean even when the whole `@` is dirty"
    );
}

#[test]
fn quote_fileset_wraps_and_escapes() {
    assert_eq!(quote_fileset("a\"b.tsx"), "\"a\\\"b.tsx\"");
    assert_eq!(quote_fileset("a\\b.tsx"), "\"a\\\\b.tsx\"");
}

#[test]
#[serial_test::serial(jj)]
fn seal_paths_commits_path_with_fileset_metacharacters() {
    let Some(bin) = jj_bin() else {
        eprintln!(
            "skipping seal_paths_commits_path_with_fileset_metacharacters: jj not resolvable"
        );
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let ws = wts.path().join("job");
    add_workspace(&jj, &store, &ws, "agent/cairn-2019-builder-0", "main", None).unwrap();

    let rel = "apps/quarry/src/app/(app)/drawings/page.tsx";
    let abs = ws.join(rel);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    std::fs::write(&abs, "export default function Page() {}\n").unwrap();

    let res = seal_paths(
        &jj,
        &ws,
        "add drawings page",
        None,
        &[rel],
        Some("agent/cairn-2019-builder-0"),
    )
    .unwrap();
    assert!(
        !res.sha.is_empty(),
        "path-scoped seal of a parens path returns a commit id"
    );

    let listed = jj
        .run(&ws, &["file", "list", "-r", "@-"], "file list @-")
        .unwrap();
    assert!(
        listed.contains("(app)/drawings/page.tsx"),
        "the parens path is committed in @-: {listed}"
    );
    assert!(
        !is_working_copy_dirty(&jj, &ws).unwrap(),
        "@ is clean after the path-scoped seal"
    );
}
fn rev_parse_closure(repo: &Path) -> impl Fn(&str) -> Option<String> + '_ {
    move |r: &str| {
        let out = cairn_platform::env::git()
            .args(["rev-parse", r])
            .current_dir(repo)
            .output()
            .ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
            .filter(|s| !s.is_empty())
    }
}

#[test]
#[serial_test::serial(jj)]
fn resolve_base_rev_prefers_project_git_sha() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping resolve_base_rev_prefers_project_git_sha: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let expected = git_stdout(proj.path(), &["rev-parse", "main"]);
    let got = resolve_base_rev(&jj, &store, "main", rev_parse_closure(proj.path()));
    assert_eq!(got, expected, "a project git ref resolves to its SHA");
}

#[test]
#[serial_test::serial(jj)]
fn resolve_base_rev_keeps_store_only_bookmark() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping resolve_base_rev_keeps_store_only_bookmark: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let bookmark = "agent/coord-0";
    jj.run(
        &store,
        &["bookmark", "create", bookmark, "-r", "main"],
        "seed store-only bookmark",
    )
    .unwrap();
    let rev_parse = rev_parse_closure(proj.path());
    assert!(
        rev_parse(bookmark).is_none(),
        "the store bookmark is not a project git ref"
    );

    let got = resolve_base_rev(&jj, &store, bookmark, &rev_parse);
    assert_eq!(got, bookmark, "a store-only bookmark is kept literal");

    let ws = wts.path().join("child");
    add_workspace(&jj, &store, &ws, "agent/cairn-9-builder-0", &got, None).unwrap();
    assert!(
        is_jj_dir(&ws),
        "workspace based on the store bookmark provisions"
    );
}

#[test]
#[serial_test::serial(jj)]
fn resolve_base_rev_falls_back_to_repo_head() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping resolve_base_rev_falls_back_to_repo_head: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let head = git_stdout(proj.path(), &["rev-parse", "HEAD"]);
    let got = resolve_base_rev(
        &jj,
        &store,
        "does-not-exist",
        rev_parse_closure(proj.path()),
    );
    assert_eq!(
        got, head,
        "an unmatched base falls back to the repo HEAD tip"
    );
}

#[test]
#[serial_test::serial(jj)]
fn resolve_base_rev_uses_root_for_unborn_repo() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping resolve_base_rev_uses_root_for_unborn_repo: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    git(proj.path(), &["init", "-q", "-b", "main"]);
    git(proj.path(), &["config", "user.email", "p@e.com"]);
    git(proj.path(), &["config", "user.name", "p"]);
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&jj, &store, proj.path()).unwrap();

    let got = resolve_base_rev(&jj, &store, "main", rev_parse_closure(proj.path()));
    assert_eq!(got, "root()", "an unborn repo bases off jj's root commit");

    let ws = wts.path().join("job");
    add_workspace(&jj, &store, &ws, "main", &got, None).unwrap();
    assert!(
        is_jj_dir(&ws),
        "a workspace on an unborn repo provisions off root()"
    );
    assert!(
        bookmark_commit(&jj, &store, "main").is_some(),
        "the branch bookmark is created at root"
    );
}

#[test]
#[serial_test::serial(jj)]
fn seal_amend_squashes_in_unmanaged_unbookmarked_checkout() {
    let Some(bin) = jj_bin() else {
        eprintln!(
            "skipping seal_amend_squashes_when_target_commit_is_not_shared: jj not resolvable"
        );
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let branch = "agent/cairn-1-builder-0";
    let ws = wts.path().join("job");
    add_workspace(&jj, &store, &ws, branch, "main", None).unwrap();
    std::fs::write(ws.join("a.rs"), "one\n").unwrap();
    seal(&jj, &ws, "orig", None).unwrap();
    bookmark_commit(&jj, &ws, branch).unwrap();
    jj.run(
        &ws,
        &["bookmark", "delete", branch, "--ignore-working-copy"],
        "remove managed bookmark for ambient amend fixture",
    )
    .unwrap();
    let change_before = jj
        .run(
            &ws,
            &["log", "-r", "@-", "--no-graph", "-T", "change_id"],
            "change before amend",
        )
        .unwrap();

    std::fs::write(ws.join("b.rs"), "two\n").unwrap();
    seal_paths(&jj, &ws, "^", None, &[], None).unwrap();
    let change_after = jj
        .run(
            &ws,
            &["log", "-r", "@-", "--no-graph", "-T", "change_id"],
            "change after amend",
        )
        .unwrap();
    assert_eq!(
        change_before, change_after,
        "a squash amend keeps the change id (folded, not a new child)"
    );
    let names = jj
        .run(
            &ws,
            &["diff", "-r", "@-", "--name-only"],
            "amended contents",
        )
        .unwrap();
    assert!(
        names.contains("a.rs") && names.contains("b.rs"),
        "both edits are folded into one commit: {names}"
    );
}

#[cfg(unix)]
#[test]
#[serial_test::serial(jj)]
fn jj_shim_intercepts_update_stale_and_passes_through() {
    let Some(bin) = jj_bin() else { return };
    // WHY: the shim forwards to an absolute path because a bare `jj` would re-exec
    // through the on-PATH shim forever.
    let abs_jj = if std::path::Path::new(&bin).is_absolute() {
        bin.clone()
    } else {
        cairn_platform::env::find_binary("jj").unwrap_or_else(|error| {
            panic!("jj_bin resolved {bin} but find_binary(\"jj\") failed: {error}")
        })
    };
    let home = TempDir::new().unwrap();
    let bin_dir = home.path().join("bin");
    cairn_platform::env::ensure_jj_shim_in(&bin_dir, &abs_jj);
    let shim = bin_dir.join("jj");
    assert!(shim.exists(), "the shim script is generated");

    let intercepted = std::process::Command::new(&shim)
        .args(["workspace", "update-stale"])
        .env("CAIRN_JJ_BIN", "/definitely/not/a/real/jj")
        .output()
        .unwrap();
    assert!(
        intercepted.status.success(),
        "the intercepted update-stale exits 0"
    );
    assert!(
        intercepted.stdout.is_empty(),
        "the narration goes to stderr, so stdout stays clean for callers that parse it: {:?}",
        String::from_utf8_lossy(&intercepted.stdout)
    );

    let via_shim = std::process::Command::new(&shim)
        .arg("--version")
        .env("CAIRN_JJ_BIN", &bin)
        .output()
        .unwrap();
    let direct = cairn_platform::env::command(&bin)
        .arg("--version")
        .output()
        .unwrap();
    assert!(via_shim.status.success(), "pass-through --version succeeds");
    assert_eq!(
        via_shim.stdout, direct.stdout,
        "the shim execs the real jj untouched for non-intercepted commands"
    );
}
#[test]
#[serial_test::serial(jj)]
fn add_workspace_never_cleans_an_existing_registration_or_directory() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping add_workspace_never_cleans_an_existing_registration_or_directory");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    init_project(proj.path());
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&jj, &store, proj.path()).unwrap();
    let branch = "agent/prior-lineage";
    let ws = wts.path().join("occupied");
    add_workspace(&jj, &store, &ws, branch, "main", None).unwrap();
    std::fs::write(ws.join("sentinel"), "preserve me").unwrap();
    let tip = bookmark_commit(&jj, &store, branch).unwrap();

    add_workspace(&jj, &store, &ws, branch, "main", None).unwrap_err();
    assert_eq!(
        std::fs::read_to_string(ws.join("sentinel")).unwrap(),
        "preserve me"
    );
    assert_eq!(
        bookmark_commit(&jj, &store, branch).as_deref(),
        Some(tip.as_str())
    );
}

// WHY: `jj git export` reports a refused ref only on stderr while exiting 0, and
// re-running it does not clear the refusal, so these fixtures drive real jj
// against a real bare origin.

struct TrackedOrigin {
    _home: TempDir,
    _origin: TempDir,
    proj: TempDir,
    jj: JjEnv,
    store: PathBuf,
    base: String,
}

fn setup_tracked_origin(bin: &str) -> TrackedOrigin {
    let home = TempDir::new().unwrap();
    let origin = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();

    git(origin.path(), &["init", "-q", "--bare", "-b", "main"]);
    init_project(proj.path());
    git(
        proj.path(),
        &["remote", "add", "origin", &origin.path().to_string_lossy()],
    );
    git(proj.path(), &["push", "-q", "origin", "main"]);
    let base = git_stdout(proj.path(), &["rev-parse", "HEAD"]);

    let jj = JjEnv::resolve(bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&jj, &store, proj.path()).unwrap();
    jj.run(
        &store,
        &["bookmark", "track", "main", "--remote=origin"],
        "track main",
    )
    .unwrap();

    TrackedOrigin {
        _home: home,
        _origin: origin,
        proj,
        jj,
        store,
        base,
    }
}

// WHY: a GitHub squash-merge mints a commit id the store has never seen.
fn advance_origin_from(fx: &TrackedOrigin, parent: &str, file: &str, contents: &str) -> String {
    git(fx.proj.path(), &["checkout", "-q", "--detach", parent]);
    std::fs::write(fx.proj.path().join(file), contents).unwrap();
    git(fx.proj.path(), &["add", "-A"]);
    git(fx.proj.path(), &["commit", "-q", "-m", "squash merge (#1)"]);
    let sha = git_stdout(fx.proj.path(), &["rev-parse", "HEAD"]);
    git(fx.proj.path(), &["push", "-q", "-f", "origin", "HEAD:main"]);
    git(fx.proj.path(), &["fetch", "-q", "origin"]);
    sha
}

fn fold_local_main(fx: &TrackedOrigin, message: &str) -> String {
    fx.jj
        .run(
            &fx.store,
            &["new", "main", "-m", message, "--ignore-working-copy"],
            "test fold",
        )
        .unwrap();
    let tip = fx
        .jj
        .run(
            &fx.store,
            &[
                "log",
                "-r",
                "heads(main::)",
                "--no-graph",
                "-T",
                "commit_id",
                "--ignore-working-copy",
            ],
            "test fold tip",
        )
        .unwrap();
    set_bookmark_at(&fx.jj, &fx.store, "main", &tip).unwrap();
    git(fx.proj.path(), &["update-ref", "refs/heads/main", &tip]);
    tip
}

fn store_child_of(fx: &TrackedOrigin, parent: &str, message: &str) -> String {
    fx.jj
        .run(
            &fx.store,
            &["new", parent, "-m", message, "--ignore-working-copy"],
            "test child commit",
        )
        .unwrap();
    fx.jj
        .run(
            &fx.store,
            &[
                "log",
                "-r",
                "@",
                "--no-graph",
                "-T",
                "commit_id",
                "--ignore-working-copy",
            ],
            "test child commit id",
        )
        .unwrap()
}

fn proj_ref(fx: &TrackedOrigin, branch: &str) -> String {
    git_stdout(
        fx.proj.path(),
        &["rev-parse", &format!("refs/heads/{branch}")],
    )
}

#[test]
#[serial_test::serial(jj)]
fn reconcile_and_agent_export_preserve_divergent_local_work() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let fx = setup_tracked_origin(&bin);
    let local = fold_local_main(&fx, "unpushed local work");
    let remote = advance_origin_from(&fx, &fx.base, "upstream.txt", "upstream\n");
    assert_eq!(
        reconcile_tracked_bookmark(&fx.jj, &fx.store, "main").unwrap(),
        BookmarkReconciliation::Diverged {
            local: local.clone(),
            remote: remote.clone(),
        }
    );
    assert_eq!(
        revset_commit(&fx.jj, &fx.store, "main@origin"),
        Some(remote.clone())
    );
    create_bookmark_at(&fx.jj, &fx.store, "agent/test", &remote).unwrap();
    export_git_verified(
        &fx.jj,
        &fx.store,
        true,
        "export agent bookmark",
        &[("agent/test", &remote)],
    )
    .unwrap();
    assert_eq!(proj_ref(&fx, "agent/test"), remote);
    assert_eq!(proj_ref(&fx, "main"), local);
}

#[test]
#[serial_test::serial(jj)]
fn reconcile_observes_origin_without_advancing_the_local_head() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping reconcile_converges_when_only_origin_advanced: jj not resolvable");
        return;
    };
    let fx = setup_tracked_origin(&bin);
    assert_eq!(
        recorded_default_base(&fx.store, "main").unwrap(),
        RecordedDefaultBase {
            origin_authority: true,
            commit: fx.base.clone(),
        }
    );
    let warm = crate::repo_cache::counters::read(&fx.store);
    let advanced = advance_origin_from(&fx, &fx.base, "gh.txt", "advance\n");
    assert_ne!(advanced, fx.base);
    assert_eq!(
        recorded_default_base(&fx.store, "main").unwrap().commit,
        fx.base
    );
    assert_eq!(crate::repo_cache::counters::read(&fx.store), warm);

    let outcome = reconcile_tracked_bookmark(&fx.jj, &fx.store, "main").unwrap();
    assert_eq!(
        recorded_default_base(&fx.store, "main").unwrap().commit,
        advanced
    );
    assert_eq!(
        outcome,
        BookmarkReconciliation::BehindOrigin {
            local: Some(fx.base.clone()),
            remote: advanced.clone(),
        }
    );
    assert_eq!(proj_ref(&fx, "main"), fx.base);
    assert_eq!(
        revset_commit(&fx.jj, &fx.store, "main@origin"),
        Some(advanced)
    );
}

#[test]
#[serial_test::serial(jj)]
fn unreconciled_origin_store_uses_origin_base_and_protects_local_master() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = TempDir::new().unwrap();
    let origin = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    git(origin.path(), &["init", "--bare", "-q", "-b", "master"]);
    git(proj.path(), &["init", "-q", "-b", "master"]);
    git(proj.path(), &["config", "user.email", "test@example.com"]);
    git(proj.path(), &["config", "user.name", "Test"]);
    std::fs::write(proj.path().join("seed.txt"), "seed\n").unwrap();
    git(proj.path(), &["add", "."]);
    git(proj.path(), &["commit", "-q", "-m", "seed"]);
    git(
        proj.path(),
        &["remote", "add", "origin", &origin.path().to_string_lossy()],
    );
    git(proj.path(), &["push", "-q", "-u", "origin", "master"]);
    let base = git_stdout(proj.path(), &["rev-parse", "HEAD"]);

    std::fs::write(proj.path().join("local.txt"), "unpushed\n").unwrap();
    git(proj.path(), &["add", "local.txt"]);
    git(proj.path(), &["commit", "-q", "-m", "unpushed local work"]);
    let local = git_stdout(proj.path(), &["rev-parse", "HEAD"]);

    let outside = TempDir::new().unwrap();
    git(
        outside.path(),
        &["clone", "-q", &origin.path().to_string_lossy(), "."],
    );
    git(outside.path(), &["config", "user.email", "up@example.com"]);
    git(outside.path(), &["config", "user.name", "Upstream"]);
    std::fs::write(outside.path().join("upstream.txt"), "upstream\n").unwrap();
    git(outside.path(), &["add", "upstream.txt"]);
    git(outside.path(), &["commit", "-q", "-m", "upstream advance"]);
    git(outside.path(), &["push", "-q", "origin", "master"]);
    let remote = git_stdout(outside.path(), &["rev-parse", "HEAD"]);
    assert_ne!(local, remote);
    assert_ne!(base, remote);

    git(proj.path(), &["fetch", "-q", "origin", "master"]);

    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj-unreconciled");
    ensure_project_store_with_default(&jj, &store, proj.path(), Some("master")).unwrap();

    assert_eq!(
        store_base_revision(&store, "master").as_ref(),
        "master@origin"
    );
    assert_eq!(
        default_base_commit(&jj, &store, "master")
            .unwrap()
            .as_deref(),
        Some(remote.as_str())
    );
    let rt = tokio::runtime::Runtime::new().unwrap();
    assert_eq!(
        rt.block_on(crate::resolve_coordinate(&store, "master"))
            .unwrap(),
        remote
    );
    assert_eq!(
        resolve_base_rev(&jj, &store, "master", |_| Some(local.clone())),
        remote
    );

    create_bookmark_at(&jj, &store, "agent/work", &remote).unwrap();
    let diff_base = store_base_revision(&store, "master");
    assert_eq!(
        rt.block_on(crate::merge_base(&store, "agent/work", &diff_base))
            .unwrap()
            .base,
        remote
    );
    let bare = rt
        .block_on(crate::merge_base(&store, "agent/work", "master"))
        .unwrap();
    assert_eq!((&bare.base, &bare.right), (&remote, &remote));
    export_git_preserving_checkout(&jj, &store, true, "global export").unwrap();
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", "refs/heads/agent/work"]),
        remote
    );
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", "refs/heads/master"]),
        local
    );

    let error = recorded_default_base(&store, "agent/work").unwrap_err();
    assert!(error.contains("`agent/work@origin`"), "{error}");
    assert!(error.contains("bookmark is missing"), "{error}");

    git(proj.path(), &["remote", "remove", "origin"]);
    import_git(&jj, &store).unwrap();
    assert_eq!(
        recorded_default_base(&store, "master").unwrap(),
        RecordedDefaultBase {
            origin_authority: false,
            commit: local.clone(),
        }
    );
    assert_eq!(store_base_revision(&store, "master").as_ref(), "master");
    assert_eq!(
        default_base_commit(&jj, &store, "master")
            .unwrap()
            .as_deref(),
        Some(local.as_str())
    );
    assert_eq!(
        rt.block_on(crate::resolve_coordinate(&store, "master"))
            .unwrap(),
        local
    );
    let bare = rt
        .block_on(crate::merge_base(&store, "agent/work", "master"))
        .unwrap();
    assert_eq!((bare.base, bare.right), (base, local));
}

#[test]
#[serial_test::serial(jj)]
fn unreconciled_custom_default_without_origin_head_agrees_across_resolvers() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = TempDir::new().unwrap();
    let origin = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    git(origin.path(), &["init", "--bare", "-q", "-b", "trunk"]);
    git(proj.path(), &["init", "-q", "-b", "trunk"]);
    git(proj.path(), &["config", "user.email", "test@example.com"]);
    git(proj.path(), &["config", "user.name", "Test"]);
    std::fs::write(proj.path().join("seed.txt"), "seed\n").unwrap();
    git(proj.path(), &["add", "."]);
    git(proj.path(), &["commit", "-q", "-m", "seed"]);
    git(
        proj.path(),
        &["remote", "add", "origin", &origin.path().to_string_lossy()],
    );
    git(proj.path(), &["push", "-q", "origin", "trunk"]);
    git(proj.path(), &["branch", "main"]);
    git(proj.path(), &["push", "-q", "origin", "main"]);
    git(proj.path(), &["checkout", "-q", "-b", "release"]);
    git(proj.path(), &["push", "-q", "origin", "release"]);
    git(proj.path(), &["checkout", "-q", "trunk"]);

    std::fs::write(proj.path().join("local.txt"), "unpushed\n").unwrap();
    git(proj.path(), &["add", "local.txt"]);
    git(proj.path(), &["commit", "-q", "-m", "unpushed local trunk"]);
    let local_trunk = git_stdout(proj.path(), &["rev-parse", "trunk"]);

    let outside = TempDir::new().unwrap();
    git(
        outside.path(),
        &["clone", "-q", &origin.path().to_string_lossy(), "."],
    );
    git(outside.path(), &["config", "user.email", "up@example.com"]);
    git(outside.path(), &["config", "user.name", "Upstream"]);
    std::fs::write(outside.path().join("upstream.txt"), "upstream\n").unwrap();
    git(outside.path(), &["add", "upstream.txt"]);
    git(outside.path(), &["commit", "-q", "-m", "upstream trunk"]);
    git(outside.path(), &["push", "-q", "origin", "trunk"]);
    let remote_trunk = git_stdout(outside.path(), &["rev-parse", "trunk"]);

    git(outside.path(), &["checkout", "-q", "release"]);
    std::fs::write(outside.path().join("release.txt"), "rel-next\n").unwrap();
    git(outside.path(), &["add", "release.txt"]);
    git(outside.path(), &["commit", "-q", "-m", "release advance"]);
    git(outside.path(), &["push", "-q", "origin", "release"]);
    let remote_release = git_stdout(outside.path(), &["rev-parse", "release"]);

    git(proj.path(), &["checkout", "-q", "release"]);
    git(proj.path(), &["fetch", "-q", "origin", "trunk", "main"]);
    assert!(
        !cairn_platform::env::git()
            .args(["symbolic-ref", "--quiet", "refs/remotes/origin/HEAD"])
            .current_dir(proj.path())
            .status()
            .unwrap()
            .success(),
        "origin/HEAD must be absent"
    );

    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj-trunk");
    ensure_project_store_with_default(&jj, &store, proj.path(), Some("trunk")).unwrap();

    assert_eq!(
        store_base_revision(&store, "trunk").as_ref(),
        "trunk@origin"
    );
    assert_eq!(
        default_base_commit(&jj, &store, "trunk")
            .unwrap()
            .as_deref(),
        Some(remote_trunk.as_str())
    );
    let rt = tokio::runtime::Runtime::new().unwrap();
    assert_eq!(
        rt.block_on(crate::resolve_coordinate(&store, "trunk"))
            .unwrap(),
        remote_trunk
    );
    assert_eq!(
        resolve_base_rev(&jj, &store, "trunk", |_| Some(local_trunk.clone())),
        remote_trunk
    );

    assert_eq!(store_base_revision(&store, "release").as_ref(), "release");
    assert_eq!(store_base_revision(&store, "main").as_ref(), "main");

    create_bookmark_at(&jj, &store, "agent/work", &remote_trunk).unwrap();
    export_git_preserving_checkout(&jj, &store, true, "global export").unwrap();
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", "refs/heads/trunk"]),
        local_trunk
    );

    git(proj.path(), &["fetch", "-q", "origin", "release"]);
    let ff = fast_forward_branch_from_origin(&jj, &store, "release", &remote_release).unwrap();
    assert!(matches!(ff, OriginFastForward::Advanced { .. }), "{ff:?}");
    assert_eq!(
        bookmark_commit(&jj, &store, "release").as_deref(),
        Some(remote_release.as_str())
    );
}

#[test]
#[serial_test::serial(jj)]
fn reconcile_never_moves_a_bookmark_that_is_ahead_of_origin() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping reconcile_never_moves_a_bookmark_ahead_of_origin: jj not resolvable");
        return;
    };
    let fx = setup_tracked_origin(&bin);
    let folded = fold_local_main(&fx, "unpushed local work");

    let outcome = reconcile_tracked_bookmark(&fx.jj, &fx.store, "main").unwrap();

    assert_eq!(
        outcome,
        BookmarkReconciliation::AheadOfOrigin {
            local: folded.clone(),
            remote: fx.base.clone(),
        }
    );
    assert_eq!(
        bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(folded.as_str()),
        "an ahead bookmark must not be reset onto origin"
    );
}

#[test]
#[serial_test::serial(jj)]
fn reconcile_is_a_clean_noop_without_a_remote() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping reconcile_is_a_clean_noop_without_a_remote: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    assert_eq!(
        reconcile_tracked_bookmark(&jj, &store, "main").unwrap(),
        BookmarkReconciliation::NoRemote
    );
}

fn git_commit_on(
    fx: &TrackedOrigin,
    parent: &str,
    file: &str,
    contents: &str,
    message: &str,
) -> String {
    git(fx.proj.path(), &["checkout", "-q", "--detach", parent]);
    std::fs::write(fx.proj.path().join(file), contents).unwrap();
    git(fx.proj.path(), &["add", "-A"]);
    git(fx.proj.path(), &["commit", "-q", "-m", message]);
    git_stdout(fx.proj.path(), &["rev-parse", "HEAD"])
}

fn import_commits(fx: &TrackedOrigin, commits: &[&str]) {
    for (n, commit) in commits.iter().enumerate() {
        git(
            fx.proj.path(),
            &["update-ref", &format!("refs/heads/fixture-{n}"), commit],
        );
    }
    import_git(&fx.jj, &fx.store).unwrap();
    for n in 0..commits.len() {
        fx.jj
            .run(
                &fx.store,
                &[
                    "bookmark",
                    "delete",
                    &format!("fixture-{n}"),
                    "--ignore-working-copy",
                ],
                "jj bookmark delete",
            )
            .unwrap();
    }
    export_git_preserving_checkout(&fx.jj, &fx.store, true, "drop fixture bookmarks").unwrap();
}

const ORIGIN_TAKE_BRANCH: &str = "agent/origin-take";

fn setup_origin_take() -> TrackedOrigin {
    let fx = setup_tracked_origin(&jj_bin().expect("real jj required"));
    let local = store_child_of(&fx, &fx.base, "local branch tip");
    create_bookmark_at(&fx.jj, &fx.store, ORIGIN_TAKE_BRANCH, &local).unwrap();
    export_bookmark_advance(&fx.jj, &fx.store, true, ORIGIN_TAKE_BRANCH, "fixture").unwrap();
    push_bookmark_to_origin(&fx.jj, &fx.store, ORIGIN_TAKE_BRANCH);
    assert_origin_take_at(&fx, &local);
    fx
}

fn assert_origin_take_at(fx: &TrackedOrigin, tip: &str) {
    assert_eq!(
        bookmark_commit_checked(&fx.jj, &fx.store, ORIGIN_TAKE_BRANCH)
            .unwrap()
            .as_deref(),
        Some(tip)
    );
    assert_eq!(tracking_ref(fx, ORIGIN_TAKE_BRANCH), tip);
    assert_eq!(proj_ref(fx, ORIGIN_TAKE_BRANCH), tip);
    assert_eq!(
        crate::recorded_origin_bookmark(&fx.store, ORIGIN_TAKE_BRANCH).unwrap(),
        (Some(tip.to_string()), true)
    );
}

fn observe_origin_take(fx: &TrackedOrigin, tip: &str) -> String {
    // WHY: fetch into the bare origin rather than push from the backing checkout:
    // a push would opportunistically advance its tracking ref before the action.
    git(
        fx._origin.path(),
        &[
            "fetch",
            "-q",
            &fx.proj.path().to_string_lossy(),
            &format!("{tip}:refs/heads/{ORIGIN_TAKE_BRANCH}"),
        ],
    );
    fetch_origin_observation(&fx.store, ORIGIN_TAKE_BRANCH)
        .unwrap()
        .unwrap()
}

fn assert_origin_observation_removed(fx: &TrackedOrigin) {
    let output = cairn_platform::env::git()
        .args([
            "show-ref",
            "--verify",
            "--quiet",
            &origin_observation_ref(ORIGIN_TAKE_BRANCH),
        ])
        .current_dir(fx.proj.path())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
}

#[test]
#[serial_test::serial(jj)]
fn origin_take_refuses_scaffolding_before_any_ref_or_store_move() {
    for entry in ["JJ-CONFLICT-README", ".jjconflict-base-0"] {
        let fx = setup_origin_take();
        let local = proj_ref(&fx, ORIGIN_TAKE_BRANCH);
        let tip = git_commit_on(
            &fx,
            &local,
            entry,
            "conflict scaffolding\n",
            "bad origin tree",
        );
        let observed = observe_origin_take(&fx, &tip);
        let operation = operation_id(&fx.jj, &fx.store).unwrap();
        let error =
            fast_forward_branch_from_origin(&fx.jj, &fx.store, ORIGIN_TAKE_BRANCH, &observed)
                .unwrap_err();
        assert!(error.starts_with(ORIGIN_SCAFFOLDING_REFUSAL), "{error}");
        assert_eq!(operation_id(&fx.jj, &fx.store).unwrap(), operation);
        assert_origin_take_at(&fx, &local);
        assert_origin_observation_removed(&fx);
    }
}

#[test]
#[serial_test::serial(jj)]
fn origin_take_preserves_a_merge_with_local_as_either_parent() {
    for local_first in [true, false] {
        let fx = setup_origin_take();
        let local = proj_ref(&fx, ORIGIN_TAKE_BRANCH);
        let other = git_commit_on(&fx, &fx.base, "other.txt", "other\n", "other parent");
        let tree = git_stdout(fx.proj.path(), &["rev-parse", &format!("{other}^{{tree}}")]);
        let parents = if local_first {
            [&local, &other]
        } else {
            [&other, &local]
        };
        let tip = git_stdout(
            fx.proj.path(),
            &[
                "commit-tree",
                &tree,
                "-p",
                parents[0],
                "-p",
                parents[1],
                "-m",
                "origin merge",
            ],
        );
        let observed = observe_origin_take(&fx, &tip);
        assert_eq!(
            fast_forward_branch_from_origin(&fx.jj, &fx.store, ORIGIN_TAKE_BRANCH, &observed)
                .unwrap(),
            OriginFastForward::Advanced {
                from: local.clone(),
                to: tip.clone()
            }
        );
        assert_origin_take_at(&fx, &tip);
        assert_eq!(
            git_stdout(
                fx.proj.path(),
                &[
                    "show",
                    "-s",
                    "--format=%T%n%P",
                    &proj_ref(&fx, ORIGIN_TAKE_BRANCH)
                ]
            ),
            format!("{tree}\n{} {}", parents[0], parents[1])
        );
        assert_origin_observation_removed(&fx);
    }
}

#[test]
#[serial_test::serial(jj)]
fn origin_take_restores_both_git_refs_after_an_export_failure() {
    let fx = setup_origin_take();
    let local = proj_ref(&fx, ORIGIN_TAKE_BRANCH);
    let tip = git_commit_on(&fx, &local, "clean.txt", "clean\n", "clean origin advance");
    let observed = observe_origin_take(&fx, &tip);
    let operation = operation_id(&fx.jj, &fx.store).unwrap();
    crate::inject_origin_record_export_failure("injected post-export failure");
    let error = fast_forward_branch_from_origin(&fx.jj, &fx.store, ORIGIN_TAKE_BRANCH, &observed)
        .unwrap_err();
    assert!(error.contains("injected post-export failure"), "{error}");
    assert_eq!(operation_id(&fx.jj, &fx.store).unwrap(), operation);
    assert_origin_take_at(&fx, &local);
    assert_origin_observation_removed(&fx);
    let observed = observe_origin_take(&fx, &tip);
    assert!(matches!(
        fast_forward_branch_from_origin(&fx.jj, &fx.store, ORIGIN_TAKE_BRANCH, &observed).unwrap(),
        OriginFastForward::Advanced { .. }
    ));
    assert_origin_take_at(&fx, &tip);
}

const ADOPTED: &str = "agent/adopted-round";
const FOREIGN_HEAD: &str = "perf/x";
const CONTRIBUTION: &str = "contrib-1";

fn adopt_fixture() -> (TrackedOrigin, String) {
    let fx = setup_tracked_origin(&jj_bin().expect("real jj required"));
    let tip = git_commit_on(&fx, &fx.base, "fork.txt", "fork work\n", "fork work");
    git(fx.proj.path(), &["checkout", "-q", "main"]);
    git(
        fx._origin.path(),
        &[
            "fetch",
            "-q",
            &fx.proj.path().to_string_lossy(),
            &format!("{tip}:refs/heads/{FOREIGN_HEAD}"),
        ],
    );
    git(
        fx.proj.path(),
        &["update-ref", "refs/remotes/upstream/main", &fx.base],
    );
    let observed = fetch_contribution_observation(&fx.store, CONTRIBUTION, FOREIGN_HEAD)
        .unwrap()
        .unwrap();
    assert_eq!(observed, tip);
    assert!(
        revset_commit(&fx.jj, &fx.store, &tip).is_none(),
        "jj resolves nothing that exists only under refs/cairn"
    );
    (fx, tip)
}

fn assert_no_foreign_name(fx: &TrackedOrigin) {
    let refs = git_stdout(fx.proj.path(), &["for-each-ref", "--format=%(refname)"]);
    assert!(!refs.contains(FOREIGN_HEAD), "backing refs: {refs}");
    assert!(
        !refs.contains("contribution-observed"),
        "backing refs: {refs}"
    );
    assert_eq!(
        git_stdout(fx.proj.path(), &["rev-parse", "refs/remotes/upstream/main"]),
        fx.base
    );
    let bookmarks = fx
        .jj
        .run(
            &fx.store,
            &["bookmark", "list", "--all-remotes", "--ignore-working-copy"],
            "list every bookmark",
        )
        .unwrap();
    assert!(
        !bookmarks.contains(FOREIGN_HEAD),
        "store bookmarks: {bookmarks}"
    );
    assert!(
        !bookmarks.contains("@upstream"),
        "store bookmarks: {bookmarks}"
    );
    assert_eq!(
        crate::recorded_origin_bookmark(&fx.store, ADOPTED).unwrap(),
        (None, false),
        "origin holds no agent branch, so the store records none"
    );
}

#[test]
#[serial_test::serial(jj)]
fn an_adopted_tip_is_minted_as_the_agent_bookmark_and_nothing_else() {
    let (fx, tip) = adopt_fixture();
    import_agent_ref_at(&fx.jj, &fx.store, ADOPTED, &tip, CONTRIBUTION).unwrap();
    assert_eq!(
        bookmark_commit_checked(&fx.jj, &fx.store, ADOPTED)
            .unwrap()
            .as_deref(),
        Some(tip.as_str())
    );
    assert_eq!(proj_ref(&fx, ADOPTED), tip);
    assert_no_foreign_name(&fx);
}

#[test]
#[serial_test::serial(jj)]
fn a_failed_adopt_import_leaves_no_agent_ref_behind() {
    let (fx, tip) = adopt_fixture();
    let operation = operation_id(&fx.jj, &fx.store).unwrap();
    super::leased_push::fail_next_record_transaction("injected import failure");
    let error = import_agent_ref_at(&fx.jj, &fx.store, ADOPTED, &tip, CONTRIBUTION).unwrap_err();
    assert!(error.contains("injected import failure"), "{error}");
    assert!(error.contains("restored"), "{error}");
    assert_eq!(operation_id(&fx.jj, &fx.store).unwrap(), operation);
    assert!(bookmark_commit_checked(&fx.jj, &fx.store, ADOPTED)
        .unwrap()
        .is_none());
    let refs = git_stdout(fx.proj.path(), &["for-each-ref", "--format=%(refname)"]);
    assert!(!refs.contains(ADOPTED), "backing refs: {refs}");
    assert_no_foreign_name(&fx);
}

#[test]
#[serial_test::serial(jj)]
fn an_adopt_whose_observation_moved_writes_nothing() {
    let (fx, tip) = adopt_fixture();
    let other = git_commit_on(&fx, &fx.base, "other.txt", "other\n", "another tip");
    git(fx.proj.path(), &["checkout", "-q", "main"]);
    let operation = operation_id(&fx.jj, &fx.store).unwrap();
    let error = import_agent_ref_at(&fx.jj, &fx.store, ADOPTED, &other, CONTRIBUTION).unwrap_err();
    assert!(error.contains("nothing was written"), "{error}");
    assert!(error.contains(&tip), "{error}");
    assert_eq!(operation_id(&fx.jj, &fx.store).unwrap(), operation);
    let refs = git_stdout(fx.proj.path(), &["for-each-ref", "--format=%(refname)"]);
    assert!(!refs.contains(ADOPTED), "backing refs: {refs}");
    assert_no_foreign_name(&fx);
}

fn tracking_ref(fx: &TrackedOrigin, branch: &str) -> String {
    git_stdout(
        fx.proj.path(),
        &["rev-parse", &format!("refs/remotes/origin/{branch}")],
    )
}

fn park_working_copy(fx: &TrackedOrigin) {
    fx.jj
        .run(
            &fx.store,
            &["new", "root()", "--ignore-working-copy"],
            "park the store working copy",
        )
        .unwrap();
}

fn scoped_import_settings(jj: &JjEnv, store: &Path) -> String {
    jj.run(
        store,
        &[
            "config",
            "list",
            "--include-defaults",
            "--ignore-working-copy",
        ],
        "read import settings",
    )
    .unwrap()
}

#[test]
#[serial_test::serial(jj)]
fn timed_out_scoped_import_worker_cannot_publish_after_the_caller_returns() {
    let bin = jj_bin().expect("real jj required");
    let fx = setup_tracked_origin(&bin);
    let scoped = fx.jj.preserving_import_bookmarks(vec!["main".into()]);
    git(
        fx.proj.path(),
        &["update-ref", "refs/heads/arrived", &fx.base],
    );
    let source = operation_id(&fx.jj, &fx.store).unwrap();
    let config = scoped_import_settings(&fx.jj, &fx.store);
    let (entered, entry) = std::sync::mpsc::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let (finished, done) = std::sync::mpsc::channel();
    super::env::during_next_native_import(
        move || {
            entered.send(()).unwrap();
            resume.recv().unwrap();
        },
        move || {
            finished.send(()).unwrap();
        },
    );
    let error = super::env::publish_scoped_import_candidate(
        &scoped,
        &fx.store,
        config.clone(),
        source.clone(),
        std::time::Instant::now() + Duration::from_millis(200),
    )
    .unwrap_err();
    assert!(is_jj_timeout_error(&error), "{error}");
    entry.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(operation_id(&fx.jj, &fx.store).unwrap(), source);
    super::env::publish_scoped_import_candidate(
        &scoped,
        &fx.store,
        config,
        source.clone(),
        std::time::Instant::now() + Duration::from_secs(10),
    )
    .unwrap_err();
    release.send(()).unwrap();
    done.recv_timeout(Duration::from_secs(60)).unwrap();
    assert_eq!(operation_id(&fx.jj, &fx.store).unwrap(), source);
    assert!(bookmark_commit(&fx.jj, &fx.store, "arrived").is_none());
    import_git(&scoped, &fx.store).unwrap();
    assert_eq!(
        bookmark_commit(&fx.jj, &fx.store, "arrived").as_deref(),
        Some(fx.base.as_str())
    );
}

#[test]
#[serial_test::serial(jj)]
fn scoped_import_candidate_refuses_a_changed_source_operation() {
    let bin = jj_bin().expect("real jj required");
    let fx = setup_tracked_origin(&bin);
    let scoped = fx.jj.preserving_import_bookmarks(vec!["main".into()]);
    git(
        fx.proj.path(),
        &["update-ref", "refs/heads/arrived", &fx.base],
    );
    let source = operation_id(&fx.jj, &fx.store).unwrap();
    let config = scoped_import_settings(&fx.jj, &fx.store);
    let jj = fx.jj.clone();
    let store = fx.store.clone();
    let base = fx.base.clone();
    super::env::during_next_native_import(
        move || {
            create_bookmark_at(&jj, &store, "concurrent", &base).unwrap();
        },
        || {},
    );
    super::env::publish_scoped_import_candidate(
        &scoped,
        &fx.store,
        config,
        source,
        std::time::Instant::now() + Duration::from_secs(60),
    )
    .unwrap_err();
    assert!(bookmark_commit(&fx.jj, &fx.store, "arrived").is_none());
    assert_eq!(
        bookmark_commit(&fx.jj, &fx.store, "concurrent").as_deref(),
        Some(fx.base.as_str())
    );
}

#[test]
#[serial_test::serial(jj)]
fn scoped_import_observes_detached_head_without_moving_fenced_bookmarks() {
    let bin = jj_bin().expect("real jj required");
    let fx = setup_tracked_origin(&bin);
    let tip = git_commit_on(
        &fx,
        &fx.base,
        "head-only.txt",
        "head only\n",
        "detached HEAD only",
    );
    let scoped = fx.jj.preserving_import_bookmarks(vec!["main".into()]);
    import_git(&scoped, &fx.store).unwrap();
    assert_eq!(
        revset_commit(&fx.jj, &fx.store, &tip).as_deref(),
        Some(tip.as_str())
    );
    assert_eq!(
        bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(fx.base.as_str())
    );
}

#[test]
#[serial_test::serial(jj)]
fn origin_still_rewinds_the_default_branch_through_its_reconcile() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping origin_still_rewinds_the_default_branch: jj not resolvable");
        return;
    };
    let fx = setup_tracked_origin(&bin);
    let advanced = advance_origin_from(&fx, &fx.base, "gh.txt", "advance\n");
    reconcile_tracked_bookmark(&fx.jj, &fx.store, "main").unwrap();
    assert_eq!(
        revset_commit(&fx.jj, &fx.store, "main@origin"),
        Some(advanced)
    );

    git(
        fx.proj.path(),
        &["push", "-q", "-f", "origin", &format!("{}:main", fx.base)],
    );
    git(fx.proj.path(), &["fetch", "-q", "origin", "main"]);
    assert_eq!(tracking_ref(&fx, "main"), fx.base);
    import_git(&fx.jj, &fx.store).unwrap();
    assert_eq!(tracking_ref(&fx, "main"), fx.base);

    let outcome = reconcile_tracked_bookmark(&fx.jj, &fx.store, "main").unwrap();

    assert_eq!(
        outcome,
        BookmarkReconciliation::Unchanged {
            commit: fx.base.clone(),
        }
    );
    assert_eq!(
        bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(fx.base.as_str())
    );
    assert_eq!(proj_ref(&fx, "main"), fx.base);
    assert_eq!(tracking_ref(&fx, "main"), fx.base);
}

fn conflict_rewritten_base(
    fx: &TrackedOrigin,
    branch: &str,
    r: &str,
    c: &str,
    onto: &str,
) -> String {
    create_bookmark_at(&fx.jj, &fx.store, branch, r).unwrap();
    export_git_preserving_checkout(&fx.jj, &fx.store, true, "export r").unwrap();
    park_working_copy(fx);
    fx.jj
        .run(
            &fx.store,
            &["abandon", &format!("{r}..{c}"), "--ignore-working-copy"],
            "hide the child for the rewrite",
        )
        .unwrap();
    fx.jj
        .run(
            &fx.store,
            &["rebase", "-r", r, "-d", onto, "--ignore-working-copy"],
            "rewrite r",
        )
        .unwrap();
    let rewrite = bookmark_commit(&fx.jj, &fx.store, branch).unwrap();
    git(
        fx.proj.path(),
        &["update-ref", &format!("refs/heads/{branch}"), c],
    );
    import_git(&fx.jj, &fx.store).unwrap();
    assert!(bookmark_name_is_conflicted(&fx.jj, &fx.store, branch).unwrap());
    rewrite
}

fn assert_refused_without_writing(fx: &TrackedOrigin, branch: &str, reason: &str) {
    let before = operation_id(&fx.jj, &fx.store).unwrap();
    let error = repair_conflicted_bookmark_name(&fx.jj, &fx.store, branch)
        .expect_err("the shape must be refused");
    let refusal = error
        .refusal()
        .unwrap_or_else(|| panic!("not a refusal: {error}"));
    assert!(refusal.reason.contains(reason), "{}", refusal.reason);
    assert!(!refusal.commands.is_empty());
    assert_eq!(operation_id(&fx.jj, &fx.store).unwrap(), before);
    assert!(bookmark_name_is_conflicted(&fx.jj, &fx.store, branch).unwrap());
}

#[test]
#[serial_test::serial(jj)]
fn a_rewritten_base_whose_child_has_other_work_on_it_is_refused() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping child_has_other_work_on_it_is_refused: jj not resolvable");
        return;
    };
    let fx = setup_tracked_origin(&bin);
    let branch = "agent/cairn-8-builder-0";
    let r = git_commit_on(&fx, &fx.base, "r.txt", "r\n", "R");
    let c = git_commit_on(&fx, &r, "c.txt", "c\n", "C");
    let onto = git_commit_on(&fx, &fx.base, "onto.txt", "o\n", "onto");
    import_commits(&fx, &[&r, &c, &onto]);
    conflict_rewritten_base(&fx, branch, &r, &c, &onto);
    store_child_of(&fx, &c, "a delegated child's work on c");

    assert_refused_without_writing(&fx, branch, "other work is built on");
}

#[test]
#[serial_test::serial(jj)]
fn repairing_an_unconflicted_branch_is_a_clean_noop() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping repairing_an_unconflicted_branch: jj not resolvable");
        return;
    };
    let fx = setup_tracked_origin(&bin);
    assert_eq!(
        repair_conflicted_bookmark_name(&fx.jj, &fx.store, "main").unwrap(),
        None
    );
    assert_eq!(
        repair_conflicted_bookmark_name(&fx.jj, &fx.store, "never-existed").unwrap(),
        None
    );
}

#[test]
#[serial_test::serial(jj)]
fn origin_reconciliation_and_agent_export_leave_a_conflicted_default_alone() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let fx = setup_tracked_origin(&bin);
    let local = fold_local_main(&fx, "user's local work");
    let squashed = advance_origin_from(&fx, &fx.base, "gh.txt", "squash\n");
    import_git(&fx.jj, &fx.store).unwrap();
    assert!(bookmark_name_is_conflicted(&fx.jj, &fx.store, "main").unwrap());

    let outcome = reconcile_tracked_bookmark(&fx.jj, &fx.store, "main").unwrap();
    assert_eq!(
        outcome,
        BookmarkReconciliation::ConflictedUserWork {
            remote: squashed.clone()
        }
    );
    assert_eq!(
        default_base_commit(&fx.jj, &fx.store, "main").unwrap(),
        Some(squashed.clone())
    );
    create_bookmark_at(&fx.jj, &fx.store, "agent/conflict", &squashed).unwrap();
    export_git_verified(
        &fx.jj,
        &fx.store,
        true,
        "export beside a conflicted default",
        &[("agent/conflict", &squashed)],
    )
    .unwrap();
    assert_eq!(proj_ref(&fx, "agent/conflict"), squashed);
    assert_eq!(proj_ref(&fx, "main"), local);
    assert!(bookmark_name_is_conflicted(&fx.jj, &fx.store, "main").unwrap());
}

#[test]
fn a_conflicted_bookmark_is_a_retryable_reconcile_failure() {
    assert_eq!(
        reconcile_failure_kind("Error: Name `main` is conflicted"),
        "conflicted_bookmark"
    );
    assert!(
        !reconcile_failure_is_permanent("conflicted_bookmark"),
        "a conflicted bookmark must be retried so the next reconcile can repair it"
    );
    assert!(reconcile_failure_is_permanent("immutable_commit"));
    assert!(reconcile_failure_is_permanent("ambiguous_divergence"));
    assert!(reconcile_failure_is_permanent("missing_bookmark"));
}

#[test]
#[serial_test::serial(jj)]
fn the_checked_resolver_separates_absent_from_unresolvable() {
    let Some(bin) = jj_bin() else {
        eprintln!(
            "skipping checked_resolver_separates_absent_from_unresolvable: jj not resolvable"
        );
        return;
    };
    let fx = setup_tracked_origin(&bin);

    assert_eq!(
        bookmark_commit_checked(&fx.jj, &fx.store, "main").unwrap(),
        Some(fx.base.clone())
    );
    assert_eq!(
        bookmark_commit_checked(&fx.jj, &fx.store, "agent/never-existed").unwrap(),
        None
    );
    assert!(revset_commit_checked(&fx.jj, &fx.store, "nope@origin").is_err());

    fold_local_main(&fx, "cairn fold: land child");
    advance_origin_from(&fx, &fx.base, "gh.txt", "squash\n");
    import_git(&fx.jj, &fx.store).unwrap();
    bookmark_commit_checked(&fx.jj, &fx.store, "main")
        .expect_err("a conflicted name does not resolve to a single commit");
}

#[test]
#[serial_test::serial(jj)]
fn a_bookmark_advance_export_fails_when_the_bookmark_does_not_resolve() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping bookmark_advance_export_fails_when_unresolvable: jj not resolvable");
        return;
    };
    let fx = setup_tracked_origin(&bin);

    let error = export_bookmark_advance(
        &fx.jj,
        &fx.store,
        true,
        "agent/never-existed",
        "test export",
    )
    .expect_err("an absent bookmark cannot be verified, so the export must not report success");
    assert!(is_export_freeze_error(&error), "{error}");

    fold_local_main(&fx, "cairn fold: land child");
    advance_origin_from(&fx, &fx.base, "gh.txt", "squash\n");
    import_git(&fx.jj, &fx.store).unwrap();
    let error = export_bookmark_advance(&fx.jj, &fx.store, true, "main", "test export")
        .expect_err("a conflicted bookmark cannot be verified");
    assert!(is_export_freeze_error(&error), "{error}");
}

#[test]
#[serial_test::serial(jj)]
fn a_replay_whose_rebased_tree_carries_conflict_scaffolding_is_rolled_back_as_a_conflict() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping a_replay_whose_rebased_tree_carries_conflict_scaffolding_is_rolled_back_as_a_conflict: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();

    git(proj.path(), &["init", "-q", "-b", "main"]);
    git(proj.path(), &["config", "user.email", "p@e.com"]);
    git(proj.path(), &["config", "user.name", "p"]);
    let body: String = (0..40).map(|n| format!("line {n}\n")).collect();
    std::fs::write(proj.path().join("shared.rs"), &body).unwrap();
    git(proj.path(), &["add", "-A"]);
    git(proj.path(), &["commit", "-q", "-m", "base"]);

    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&jj, &store, proj.path()).unwrap();

    let branch = "agent/cairn-5171-builder-0";
    let ws = wts.path().join("agent");
    add_workspace(&jj, &store, &ws, branch, "main", None).unwrap();
    std::fs::write(
        ws.join("shared.rs"),
        body.replacen("line 0\n", "line 0 BRANCH\n", 1),
    )
    .unwrap();
    std::fs::write(ws.join("own.rs"), "AGENT GENUINE WORK\n").unwrap();
    seal(&jj, &ws, "branch work", None).unwrap();
    let pre_tip = bookmark_commit(&jj, &store, branch).unwrap();
    let branch_ref = format!("refs/heads/{branch}");
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", &branch_ref]),
        pre_tip
    );

    jj.run(
        &store,
        &["new", "main", "-m", "base advance"],
        "new on main",
    )
    .unwrap();
    std::fs::write(
        store.join("shared.rs"),
        body.replacen("line 39\n", "line 39 MAIN\n", 1),
    )
    .unwrap();
    std::fs::write(store.join("JJ-CONFLICT-README"), "conflict\n").unwrap();
    std::fs::create_dir_all(store.join(".jjconflict-base-0")).unwrap();
    std::fs::write(store.join(".jjconflict-base-0").join("shared.rs"), "base\n").unwrap();
    jj.run(
        &store,
        &["bookmark", "set", "main", "-r", "@"],
        "advance main",
    )
    .unwrap();

    let before = operation_id(&jj, &store).unwrap();
    let snapshot = capture_branch_advance(&store, branch, "main").unwrap();
    let Err(AdvanceComputeError::Conflict(diagnostic)) =
        compute_branch_advance(&jj, snapshot, None, Duration::from_secs(60))
    else {
        panic!("a scaffolded candidate must be refused as a content conflict");
    };
    assert_eq!(operation_id(&jj, &store).unwrap(), before);
    assert_eq!(
        bookmark_commit(&jj, &store, branch).unwrap(),
        pre_tip,
        "the store bookmark is back on its last clean tip"
    );
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", &branch_ref]),
        pre_tip,
        "the git ref never moved onto the scaffolded tree"
    );
    assert_eq!(
        diagnostic.conflicting_paths(),
        vec!["shared.rs".to_string()],
        "the file both sides changed is named in the detached refusal: {diagnostic:?}"
    );
    assert_eq!(diagnostic.ours.as_deref(), Some(pre_tip.as_str()));
    assert_eq!(
        diagnostic.condition,
        ConflictCondition::ContentConflict,
        "never base drift: the next replay would meet the same tree"
    );
    let scaffolding = diagnostic
        .scaffolding
        .as_ref()
        .expect("the diagnostic says the TREE was refused, not a jj conflict");
    assert_eq!(
        scaffolding.entries,
        vec![
            ".jjconflict-base-0".to_string(),
            "JJ-CONFLICT-README".to_string()
        ]
    );
    assert_eq!(
        diagnostic.conflicted_tip.as_ref(),
        Some(&scaffolding.commit)
    );
    assert_ne!(scaffolding.commit, pre_tip);
}

#[test]
#[serial_test::serial(jj)]
fn the_verified_export_refuses_a_bookmark_on_a_tree_carrying_conflict_scaffolding() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping the_verified_export_refuses_a_bookmark_on_a_tree_carrying_conflict_scaffolding: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    let branch = "agent/cairn-5171-export-0";
    let branch_ref = format!("refs/heads/{branch}");
    provisioned_project(&bin, proj.path(), &store, &[]);

    jj.run(&store, &["new", "main", "-m", "clean"], "new clean")
        .unwrap();
    std::fs::write(store.join("clean.rs"), "clean\n").unwrap();
    jj.run(
        &store,
        &["bookmark", "create", branch, "-r", "@"],
        "bookmark clean",
    )
    .unwrap();
    let clean = bookmark_commit(&jj, &store, branch).unwrap();
    export_bookmark_advance(&jj, &store, true, branch, "clean export")
        .expect("a clean tree exports");
    assert_eq!(git_stdout(proj.path(), &["rev-parse", &branch_ref]), clean);

    jj.run(&store, &["new", "-m", "poisoned"], "new poisoned")
        .unwrap();
    std::fs::write(store.join("JJ-CONFLICT-README"), "conflict\n").unwrap();
    std::fs::create_dir_all(store.join(".jjconflict-side-0")).unwrap();
    std::fs::write(store.join(".jjconflict-side-0").join("clean.rs"), "side\n").unwrap();
    jj.run(
        &store,
        &["bookmark", "set", branch, "-r", "@"],
        "bookmark poisoned",
    )
    .unwrap();
    let poisoned = bookmark_commit(&jj, &store, branch).unwrap();
    assert_ne!(poisoned, clean);

    let refusal = export_bookmark_advance_guarded(&jj, &store, true, branch, "poisoned export")
        .expect_err("a tree carrying conflict scaffolding must never be exported");
    assert_eq!(
        refusal,
        ExportError::ConflictScaffolding {
            branch: branch.to_string(),
            commit: poisoned.clone(),
            entries: vec![
                ".jjconflict-side-0".to_string(),
                "JJ-CONFLICT-README".to_string()
            ],
        }
    );
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", &branch_ref]),
        clean,
        "the git ref did not move"
    );

    let error = export_git_verified(
        &jj,
        &store,
        true,
        "poisoned export",
        &[(branch, poisoned.as_str())],
    )
    .expect_err("the String form refuses too");
    assert!(
        error.contains(CONFLICT_SCAFFOLDING_EXPORT_REFUSAL),
        "{error}"
    );
    assert_eq!(git_stdout(proj.path(), &["rev-parse", &branch_ref]), clean);

    jj.run(
        &store,
        &[
            "bookmark",
            "set",
            branch,
            "-r",
            &clean,
            "--allow-backwards",
            "--ignore-working-copy",
        ],
        "restore",
    )
    .unwrap();
    export_bookmark_advance(&jj, &store, true, branch, "restored export")
        .expect("the restored clean tip re-exports");
    assert_eq!(git_stdout(proj.path(), &["rev-parse", &branch_ref]), clean);
}

#[test]
fn pin_validated_delta_refuses_a_tree_carrying_conflict_scaffolding() {
    let repo = TempDir::new().unwrap();
    git(repo.path(), &["init", "-q", "-b", "main"]);
    git(repo.path(), &["config", "user.email", "p@e.com"]);
    git(repo.path(), &["config", "user.name", "p"]);
    std::fs::write(repo.path().join("shared.rs"), "clean\n").unwrap();
    git(repo.path(), &["add", "-A"]);
    git(repo.path(), &["commit", "-q", "-m", "base"]);
    let base = git_stdout(repo.path(), &["rev-parse", "HEAD"]);

    // WHY: exactly what `jj git export` writes for a conflict-flagged commit.
    for sidecar in [
        ".jjconflict-base-0",
        ".jjconflict-side-0",
        ".jjconflict-side-1",
    ] {
        std::fs::create_dir_all(repo.path().join(sidecar)).unwrap();
        std::fs::write(repo.path().join(sidecar).join("shared.rs"), "side\n").unwrap();
    }
    std::fs::write(repo.path().join("JJ-CONFLICT-README"), "conflict\n").unwrap();
    git(repo.path(), &["add", "-A"]);
    git(repo.path(), &["commit", "-q", "-m", "scaffolding"]);
    let poisoned = git_stdout(repo.path(), &["rev-parse", "HEAD"]);

    pin_validated_delta(repo.path(), &base, &poisoned, None)
        .expect_err("a delta carrying conflict scaffolding must never be pinned");

    std::fs::remove_file(repo.path().join("JJ-CONFLICT-README")).unwrap();
    for sidecar in [
        ".jjconflict-base-0",
        ".jjconflict-side-0",
        ".jjconflict-side-1",
    ] {
        std::fs::remove_dir_all(repo.path().join(sidecar)).unwrap();
    }
    std::fs::write(repo.path().join("shared.rs"), "real work\n").unwrap();
    git(repo.path(), &["add", "-A"]);
    git(repo.path(), &["commit", "-q", "-m", "real work"]);
    let clean = git_stdout(repo.path(), &["rev-parse", "HEAD"]);
    pin_validated_delta(repo.path(), &base, &clean, None).expect("a clean delta pins");
}

fn straddle_fixture(
    repo: &Path,
    base_files: &[(&str, &str)],
    advance_files: &[(&str, &str)],
    delta_files: &[(&str, &str)],
) -> (String, String, String) {
    let write_all = |files: &[(&str, &str)]| {
        for (name, content) in files {
            std::fs::write(repo.join(name), content).unwrap();
        }
    };
    git(repo, &["init", "-q", "-b", "main"]);
    git(repo, &["config", "user.email", "p@e.com"]);
    git(repo, &["config", "user.name", "p"]);
    write_all(base_files);
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", "base"]);
    let base = git_stdout(repo, &["rev-parse", "HEAD"]);

    write_all(advance_files);
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", "a base advance"]);
    let head = git_stdout(repo, &["rev-parse", "HEAD"]);

    git(repo, &["checkout", "-q", "--detach", &base]);
    write_all(delta_files);
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", "the straddling batch"]);
    let delta = git_stdout(repo, &["rev-parse", "HEAD"]);
    (base, head, delta)
}

fn object_count(repo: &Path) -> usize {
    git_stdout(
        repo,
        &[
            "cat-file",
            "--batch-all-objects",
            "--batch-check=%(objecttype)",
        ],
    )
    .lines()
    .count()
}

fn commit_count(repo: &Path) -> usize {
    git_stdout(
        repo,
        &[
            "cat-file",
            "--batch-all-objects",
            "--batch-check=%(objecttype)",
        ],
    )
    .lines()
    .filter(|kind| kind.trim() == "commit")
    .count()
}

fn blob_at(repo: &Path, commit: &str, path: &str) -> String {
    git_stdout(repo, &["show", &format!("{commit}:{path}")])
}

#[test]
fn an_integrated_delta_carries_both_the_advance_and_the_batch() {
    let repo = TempDir::new().unwrap();
    let (base, head, delta) = straddle_fixture(
        repo.path(),
        &[("advanced.rs", "before\n"), ("mine.rs", "base\n")],
        &[("advanced.rs", "after the advance\n")],
        &[("mine.rs", "the batch's work\n")],
    );

    let Integration::Commit(integrated) =
        integrate_delta_onto_head(repo.path(), &base, &delta, &head).unwrap()
    else {
        panic!("disjoint paths integrate without conflict");
    };

    assert_eq!(
        git_stdout(repo.path(), &["rev-parse", &format!("{integrated}^")]),
        head,
        "the integrated commit is parented at the head the branch holds, which is the \
         parent the logical-head transaction requires"
    );
    assert_eq!(
        blob_at(repo.path(), &integrated, "advanced.rs"),
        "after the advance",
        "the advance survives: a replay of the batch's own diff would have dropped it"
    );
    assert_eq!(
        blob_at(repo.path(), &integrated, "mine.rs"),
        "the batch's work"
    );

    let against_head = git_stdout(repo.path(), &["diff", "--no-ext-diff", &head, &integrated]);
    let against_base = git_stdout(repo.path(), &["diff", "--no-ext-diff", &base, &integrated]);
    let counted = |patch: &str| {
        parse_git_patch(patch)
            .iter()
            .fold((0, 0), |(add, del), change| {
                (add + change.additions, del + change.deletions)
            })
    };
    assert_eq!(counted(&against_head), (1, 1), "only the batch's own line");
    assert_eq!(
        counted(&against_base),
        (2, 2),
        "against the routed base the advance's line is counted as the batch's too"
    );
}

#[test]
fn an_edit_made_after_the_advance_integrates_without_a_false_conflict() {
    let repo = TempDir::new().unwrap();
    let (base, head, delta) = straddle_fixture(
        repo.path(),
        &[("shared.rs", "one\ntwo\nthree\n")],
        &[("shared.rs", "one\nADVANCED\nthree\n")],
        &[("shared.rs", "one\nADVANCED\nthree\nthe batch's line\n")],
    );

    let Integration::Commit(integrated) =
        integrate_delta_onto_head(repo.path(), &base, &delta, &head).unwrap()
    else {
        panic!("an edit written on top of the advance is not a conflict");
    };
    assert_eq!(
        blob_at(repo.path(), &integrated, "shared.rs"),
        "one\nADVANCED\nthree\nthe batch's line"
    );
}

#[test]
fn divergent_edits_to_one_region_conflict_and_write_no_commit() {
    let repo = TempDir::new().unwrap();
    let (base, head, delta) = straddle_fixture(
        repo.path(),
        &[("shared.rs", "one\ntwo\nthree\n")],
        &[("shared.rs", "one\nADVANCED\nthree\n")],
        &[("shared.rs", "one\nTHE BATCH\nthree\n")],
    );
    let refs_before = git_stdout(repo.path(), &["show-ref"]);
    let commits_before = commit_count(repo.path());

    let integration = integrate_delta_onto_head(repo.path(), &base, &delta, &head).unwrap();

    assert_eq!(
        integration,
        Integration::Conflicted {
            paths: vec!["shared.rs".to_string()]
        },
        "the conflicting path is named, once, so the agent knows where to look"
    );
    assert_eq!(git_stdout(repo.path(), &["show-ref"]), refs_before);
    assert_eq!(commit_count(repo.path()), commits_before);
}

#[test]
fn an_unmoved_head_constructs_nothing() {
    let repo = TempDir::new().unwrap();
    let (base, _head, delta) = straddle_fixture(
        repo.path(),
        &[("shared.rs", "base\n")],
        &[("advanced.rs", "advance\n")],
        &[("shared.rs", "the batch's work\n")],
    );
    let objects_before = object_count(repo.path());

    assert_eq!(
        integrate_delta_onto_head(repo.path(), &base, &delta, &base).unwrap(),
        Integration::Unmoved
    );
    assert_eq!(object_count(repo.path()), objects_before);
}

#[test]
fn a_delta_the_advance_already_delivered_is_already_landed() {
    let repo = TempDir::new().unwrap();
    let (base, head, delta) = straddle_fixture(
        repo.path(),
        &[("shared.rs", "base\n")],
        &[("shared.rs", "the same content\n")],
        &[("shared.rs", "the same content\n")],
    );

    assert_eq!(
        integrate_delta_onto_head(repo.path(), &base, &delta, &head).unwrap(),
        Integration::AlreadyLanded
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_straddled_delta_integrates_onto_the_moved_bookmark_and_lands() {
    let Some(bin) = jj_bin() else {
        eprintln!(
            "skipping a_straddled_delta_integrates_onto_the_moved_bookmark: jj not resolvable"
        );
        return;
    };
    let home = TempDir::new().unwrap();
    let repo = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let path = repo.path();

    git(path, &["init", "-q", "-b", "main"]);
    git(path, &["config", "user.email", "p@e.com"]);
    git(path, &["config", "user.name", "p"]);
    std::fs::write(path.join("advanced.rs"), "before\n").unwrap();
    std::fs::write(path.join("mine.rs"), "base\n").unwrap();
    git(path, &["add", "-A"]);
    git(path, &["commit", "-q", "-m", "base"]);
    let base = git_stdout(path, &["rev-parse", "HEAD"]);

    let side_commit = |files: &[(&str, &str)], message: &str| {
        git(path, &["checkout", "-q", "--detach", &base]);
        for (name, content) in files {
            std::fs::write(path.join(name), content).unwrap();
        }
        git(path, &["add", "-A"]);
        git(path, &["commit", "-q", "-m", message]);
        git_stdout(path, &["rev-parse", "HEAD"])
    };
    let sibling = side_commit(&[("advanced.rs", "after the advance\n")], "a sibling lands");
    let delta = side_commit(&[("mine.rs", "the batch's work\n")], "the straddling batch");
    git(path, &["checkout", "-q", "main"]);

    jj.run(
        path,
        &["git", "init", "--colocate", "."],
        "colocate the fixture",
    )
    .unwrap();
    jj.run(
        path,
        &["bookmark", "create", "feature", "-r", &base],
        "create the job bookmark",
    )
    .unwrap();

    let advanced = crate::publish_logical_head(
        path,
        "feature",
        &base,
        &sibling,
        None,
        crate::PublicationMode::Child {
            description: "a sibling lands".into(),
        },
    )
    .unwrap();
    assert_ne!(advanced.head, base);

    crate::publish_logical_head(
        path,
        "feature",
        &base,
        &delta,
        None,
        crate::PublicationMode::Child {
            description: "the straddling batch".into(),
        },
    )
    .unwrap_err();

    let Integration::Commit(integrated) =
        integrate_delta_onto_head(path, &base, &delta, &advanced.head).unwrap()
    else {
        panic!("a straddle over disjoint paths integrates");
    };
    let _pin = pin_validated_delta(path, &advanced.head, &integrated, None).unwrap();
    let landed = crate::publish_logical_head(
        path,
        "feature",
        &advanced.head,
        &integrated,
        None,
        crate::PublicationMode::Child {
            description: "the straddling batch".into(),
        },
    )
    .unwrap();

    assert_eq!(
        jj.run(
            path,
            &[
                "log",
                "-r",
                "feature",
                "--no-graph",
                "-T",
                "commit_id",
                "--ignore-working-copy"
            ],
            "read the landed bookmark",
        )
        .unwrap(),
        landed.head,
        "the bookmark advanced to the integrated commit"
    );
    assert_eq!(
        git_stdout(path, &["rev-parse", &format!("{}^", landed.head)]),
        advanced.head
    );
    assert_eq!(
        blob_at(path, &landed.head, "advanced.rs"),
        "after the advance",
        "the sibling's work is still on the branch"
    );
    assert_eq!(
        blob_at(path, &landed.head, "mine.rs"),
        "the batch's work",
        "and so is the batch's, which before this had no route back into the branch"
    );
}

fn store_default_workspace_is_stale(jj: &JjEnv, store: &Path) -> bool {
    jj.run(
        store,
        &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
        "flagless store probe",
    )
    .err()
    .is_some_and(|error| is_stale_error(&error))
}

fn make_store_default_workspace_stale(jj: &JjEnv, store: &Path, project: &Path) -> String {
    use std::sync::atomic::{AtomicUsize, Ordering};
    // WHY: each call moves the backing git by a distinct commit: git refuses a
    // repeated empty commit, and jj detects staleness by comparing trees.
    static ADVANCE: AtomicUsize = AtomicUsize::new(0);
    let n = ADVANCE.fetch_add(1, Ordering::Relaxed);
    std::fs::write(
        project.join(format!("store-advance-{n}.rs")),
        format!("advance {n}\n"),
    )
    .unwrap();
    git(project, &["add", "-A"]);
    git(project, &["commit", "-q", "-m", "advance the backing git"]);
    ensure_project_store(jj, store, project).unwrap();
    jj.run(
        store,
        &["rebase", "-r", "@", "-d", "main", "--ignore-working-copy"],
        "rebase the store default @ onto the advanced main",
    )
    .unwrap();
    assert!(
        store_default_workspace_is_stale(jj, store),
        "fixture must actually produce a stale store default workspace, or every \
         assertion downstream passes against a healthy store"
    );
    bookmark_commit(jj, store, "main").unwrap()
}

#[test]
#[serial_test::serial(jj)]
fn update_stale_reconciles_every_staleness_state_the_store_can_reach() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping update_stale_reconciles_every_staleness_state: no jj");
        return;
    };
    let home = TempDir::new().unwrap();
    let project = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("project");
    provisioned_project(&bin, project.path(), &store, &[]);

    make_store_default_workspace_stale(&jj, &store, project.path());
    update_stale(&jj, &store).unwrap();
    assert!(
        !store_default_workspace_is_stale(&jj, &store),
        "a rebased-out `@` is reconciled"
    );

    // WHY: the scratch file makes the abandoned commit's tree differ from its
    // replacement's; an empty `@` replaced by an empty `@` is not stale.
    std::fs::write(store.join("scratch.txt"), "scratch\n").unwrap();
    let abandoned = jj
        .run(
            &store,
            &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
            "snapshot the scratch file into the store's @",
        )
        .unwrap();
    jj.run(
        &store,
        &["abandon", "-r", &abandoned, "--ignore-working-copy"],
        "abandon the store's working-copy commit",
    )
    .unwrap();
    assert!(
        store_default_workspace_is_stale(&jj, &store),
        "precondition: abandoning a non-empty `@` leaves the disk stale"
    );
    update_stale(&jj, &store).unwrap();
    assert!(
        !store_default_workspace_is_stale(&jj, &store),
        "an abandoned `@` is reconciled — there is no inverse repair to add"
    );
    assert!(
        !store.join("scratch.txt").exists(),
        "the reconcile moved the disk to the view, discarding what only the disk held"
    );

    let op_before = jj
        .run(
            &store,
            &[
                "op",
                "log",
                "--no-graph",
                "--limit",
                "1",
                "-T",
                "id.short()",
                "--ignore-working-copy",
            ],
            "capture the store op to rewind to",
        )
        .unwrap();
    std::fs::write(store.join("rewind.txt"), "rewind\n").unwrap();
    jj.run(
        &store,
        &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
        "snapshot the rewind file into the store's @",
    )
    .unwrap();
    jj.run(
        &store,
        &["op", "restore", &op_before, "--ignore-working-copy"],
        "rewind the store view below the disk",
    )
    .unwrap();
    assert!(
        store_default_workspace_is_stale(&jj, &store),
        "precondition: a rewound view leaves the disk ahead and therefore stale"
    );
    update_stale(&jj, &store).unwrap();
    assert!(
        !store_default_workspace_is_stale(&jj, &store),
        "a rewound view is reconciled"
    );

    update_stale(&jj, &store).unwrap();
    assert!(!store_default_workspace_is_stale(&jj, &store));
}

// WHY: three successive publications, because any unrelated jj CLI operation
// between them exports every bookmark as a side effect and would mask a lost
// export in a single round.
#[tokio::test]
#[serial_test::serial(jj)]
async fn three_successive_publications_each_reach_the_backing_branch_ref() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping three_successive_publications_reach_the_branch_ref: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let branch = "agent/cairn-3270-coordinator-0";
    let base = bookmark_commit(&jj, &store, "main").unwrap();
    create_bookmark_at(&jj, &store, branch, &base).unwrap();

    let mut expected = base;
    for round in 1..=3 {
        let published = publish_logical_head_exported(
            &jj,
            &store,
            branch,
            &expected,
            ProposedPublication::Mutations(vec![crate::LogicalTreeMutation {
                path: format!("integration-{round}.rs"),
                content: Some(format!("integration {round}\n").into_bytes()),
            }]),
            None,
            crate::PublicationMode::Child {
                description: format!("integrate child {round}"),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("round {round} publication: {error}"));
        published
            .export
            .unwrap_or_else(|error| panic!("round {round} export: {error}"));

        assert_eq!(
            bookmark_commit(&jj, &store, branch).as_deref(),
            Some(published.landed.head.as_str()),
            "round {round}: the bookmark carries the published commit"
        );
        assert_eq!(
            git_stdout(proj.path(), &["rev-parse", &format!("refs/heads/{branch}")]),
            published.landed.head,
            "round {round}: the BRANCH REF must carry the commit the publication reported. A ref \
             left behind here is invisible to every consumer outside jj — a push, a child branch \
             cut from it, GitHub's view of the PR head."
        );
        expected = published.landed.head;
    }

    let tree = git_stdout(
        proj.path(),
        &["ls-tree", "--name-only", &format!("refs/heads/{branch}")],
    );
    for round in 1..=3 {
        assert!(
            tree.contains(&format!("integration-{round}.rs")),
            "round {round}'s content is missing from the published tree: {tree}"
        );
    }
}

fn publication_fixture(branch: &str) -> Option<(TempDir, TempDir, JjEnv, PathBuf, String)> {
    let bin = jj_bin()?;
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    init_project(proj.path());
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&jj, &store, proj.path()).unwrap();
    let base = bookmark_commit(&jj, &store, "main").unwrap();
    create_bookmark_at(&jj, &store, branch, &base).unwrap();
    Some((home, proj, jj, store, base))
}

async fn publish_round(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    expected: &str,
    round: usize,
) -> PublishedLogicalHead {
    publish_logical_head_exported(
        jj,
        store,
        branch,
        expected,
        ProposedPublication::Mutations(vec![crate::LogicalTreeMutation {
            path: format!("round-{round}.rs"),
            content: Some(format!("round {round}\n").into_bytes()),
        }]),
        None,
        crate::PublicationMode::Child {
            description: format!("round {round}"),
        },
    )
    .await
    .unwrap_or_else(|error| panic!("round {round} publication: {error}"))
}

async fn publications_spawn_nothing(pack_refs: bool) {
    let branch = "agent/no-spawn";
    let Some((_home, proj, jj, store, base)) = publication_fixture(branch) else {
        eprintln!("skipping publications_spawn_nothing: jj not resolvable");
        return;
    };
    if pack_refs {
        git(proj.path(), &["pack-refs", "--all"]);
    }
    let mut expected = base;
    for round in 1..=3 {
        let before = jj.ledger().spawns;
        let published = publish_round(&jj, &store, branch, &expected, round).await;
        published
            .export
            .unwrap_or_else(|error| panic!("round {round} export: {error}"));
        assert_eq!(
            jj.ledger().spawns - before,
            0,
            "round {round}: a publication spawned a subprocess under the store lock"
        );
        assert_eq!(
            git_stdout(proj.path(), &["rev-parse", &format!("refs/heads/{branch}")]),
            published.landed.head,
            "round {round}: the branch ref carries the published commit"
        );
        expected = published.landed.head;
    }
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_publication_spawns_no_subprocess_on_loose_refs() {
    publications_spawn_nothing(false).await;
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_publication_spawns_no_subprocess_on_packed_refs() {
    publications_spawn_nothing(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_writer_between_the_legs_takes_the_full_export_path() {
    let branch = "agent/interleaved";
    let Some((home, proj, jj, store, base)) = publication_fixture(branch) else {
        eprintln!("skipping interleaved publication test: jj not resolvable");
        return;
    };
    let pause = super::testing::pause_publication_after_landing(&store);
    let publication = tokio::spawn({
        let (jj, store, base) = (jj.clone(), store.clone(), base.clone());
        async move { publish_round(&jj, &store, branch, &base, 1).await }
    });
    assert!(
        in_place_blocking(|| pause.wait_until_paused(std::time::Duration::from_secs(30))),
        "the publication reached the pause between its legs"
    );
    // WHY: a separate environment keeps the writer's spawns off the publication's
    // ledger.
    let writer = JjEnv::resolve(&jj_bin().unwrap(), home.path());
    create_bookmark_at(&writer, &store, "side", &base).unwrap();
    let before = jj.ledger().spawns;
    pause.release();
    let published = publication.await.unwrap();

    published
        .export
        .expect("the export lands after an interleaved writer");
    assert!(
        jj.ledger().spawns > before,
        "the export re-read the store instead of exporting from a superseded operation"
    );
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", &format!("refs/heads/{branch}")]),
        published.landed.head
    );
    assert_eq!(
        bookmark_commit(&jj, &store, "side").as_deref(),
        Some(base.as_str()),
        "the interleaved writer's operation survived the export"
    );
    assert!(
        matches!(
            crate::settled_operation(&store),
            Ok(crate::SettledOperation::Single(_))
        ),
        "one operation head"
    );
}

#[test]
fn the_in_process_scaffolding_check_matches_git_ls_tree() {
    let repo = TempDir::new().unwrap();
    init_project(repo.path());
    for sidecar in [".jjconflict-base-0", ".jjconflict-side-0", "docs"] {
        std::fs::create_dir_all(repo.path().join(sidecar)).unwrap();
        std::fs::write(repo.path().join(sidecar).join("shared.rs"), "side\n").unwrap();
    }
    std::fs::write(repo.path().join("JJ-CONFLICT-README"), "conflict\n").unwrap();
    std::fs::write(repo.path().join("docs/JJ-CONFLICT-README"), "lookalike\n").unwrap();
    std::fs::write(repo.path().join("shared.rs"), "clean\n").unwrap();
    git(repo.path(), &["add", "-A"]);
    git(repo.path(), &["commit", "-q", "-m", "scaffolding"]);
    let commit = git_stdout(repo.path(), &["rev-parse", "HEAD"]);

    let in_process = super::export::root_conflict_scaffolding(None, repo.path(), &commit).unwrap();
    let listed = cairn_common::conflict_scaffolding::conflict_scaffolding_in_root_listing(
        &git_stdout(repo.path(), &["ls-tree", "--name-only", &commit]),
    );
    assert_eq!(in_process, listed);
    assert_eq!(
        in_process,
        [
            ".jjconflict-base-0",
            ".jjconflict-side-0",
            "JJ-CONFLICT-README"
        ]
    );
    assert!(
        super::export::root_conflict_scaffolding(None, repo.path(), &"0".repeat(40)).is_err(),
        "an unreadable tree is an error, never an empty list"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
#[ignore = "profile; run explicitly with --ignored --nocapture"]
async fn publication_hold_profile() {
    let branch = "agent/hold-profile";
    let Some((_home, _proj, jj, store, base)) = publication_fixture(branch) else {
        eprintln!("skipping publication_hold_profile: jj not resolvable");
        return;
    };
    let rounds = 20;
    let (mut land, mut export, mut total, mut spawns) = (vec![], vec![], vec![], vec![]);
    let mut expected = base;
    for round in 1..=rounds {
        let before = jj.ledger().spawns;
        let published = publish_round(&jj, &store, branch, &expected, round).await;
        published.export.expect("export");
        spawns.push(jj.ledger().spawns - before);
        land.push(published.timings.land);
        export.push(published.timings.export);
        total.push(published.timings.land + published.timings.export);
        expected = published.landed.head;
    }
    let quantiles = |samples: &mut Vec<Duration>| {
        samples.sort();
        let at = |q: f64| samples[((samples.len() - 1) as f64 * q).round() as usize];
        format!("median {:>8.2?}  p90 {:>8.2?}", at(0.5), at(0.9))
    };
    println!("publication_hold_profile ({rounds} publications)");
    println!("  land          {}", quantiles(&mut land));
    println!("  export        {}", quantiles(&mut export));
    println!("  land+export   {}", quantiles(&mut total));
    println!(
        "  spawns/publication  {:?} (mean {:.2})",
        spawns,
        spawns.iter().sum::<u64>() as f64 / rounds as f64
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn an_aborted_caller_cannot_stop_a_publication_between_its_legs() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping aborted publication test: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    init_project(proj.path());
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&jj, &store, proj.path()).unwrap();
    let branch = "agent/aborted-publication";
    let base = bookmark_commit(&jj, &store, "main").unwrap();
    create_bookmark_at(&jj, &store, branch, &base).unwrap();

    let pause = super::testing::pause_publication_after_landing(&store);
    let caller = tokio::spawn({
        let (jj, store, base) = (jj.clone(), store.clone(), base.clone());
        async move {
            publish_logical_head_exported(
                &jj,
                &store,
                branch,
                &base,
                ProposedPublication::Mutations(vec![crate::LogicalTreeMutation {
                    path: "aborted.rs".to_string(),
                    content: Some(b"aborted\n".to_vec()),
                }]),
                None,
                crate::PublicationMode::Child {
                    description: "published under an abort".into(),
                },
            )
            .await
        }
    });
    assert!(
        in_place_blocking(|| pause.wait_until_paused(std::time::Duration::from_secs(30))),
        "the publication reached the pause between its legs"
    );
    caller.abort();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        !caller.is_finished(),
        "an abort cannot end the caller inside the poll that is publishing"
    );
    pause.release();
    let _ = caller.await;

    let head = bookmark_commit(&jj, &store, branch).expect("the bookmark exists");
    assert_ne!(head, base, "the store transaction landed");
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", &format!("refs/heads/{branch}")]),
        head,
        "the export leg ran after the abort"
    );
    assert!(
        matches!(
            crate::settled_operation(&store),
            Ok(crate::SettledOperation::Single(_))
        ),
        "one operation head"
    );
}

type StalePublicationFixture = (
    TempDir,
    TempDir,
    TempDir,
    TempDir,
    JjEnv,
    PathBuf,
    String,
    PathBuf,
);

fn stale_publication_fixture() -> Option<StalePublicationFixture> {
    let bin = jj_bin()?;
    let home = TempDir::new().unwrap();
    let project = TempDir::new().unwrap();
    let origin = TempDir::new().unwrap();
    let workspaces = TempDir::new().unwrap();
    git(origin.path(), &["init", "-q", "--bare", "-b", "main"]);
    init_project(project.path());
    git(
        project.path(),
        &["remote", "add", "origin", &origin.path().to_string_lossy()],
    );
    git(project.path(), &["push", "-q", "origin", "main"]);
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("publication");
    ensure_project_store(&jj, &store, project.path()).unwrap();
    let branch = "agent/cairn-3307-builder-0".to_string();
    let workspace = workspaces.path().join("builder");
    add_workspace(&jj, &store, &workspace, &branch, "main", None).unwrap();
    std::fs::write(workspace.join("published.rs"), "published\n").unwrap();
    seal(&jj, &workspace, "published frontier", None).unwrap();
    export_bookmark_advance(&jj, &store, true, &branch, "stale publication fixture").unwrap();
    push_bookmark_to_origin(&jj, &store, &branch);
    Some((
        home, project, origin, workspaces, jj, store, branch, workspace,
    ))
}

fn origin_tracking(jj: &JjEnv, store: &Path, branch: &str) -> Option<bool> {
    let any = revset_commit(
        jj,
        store,
        &format!("remote_bookmarks(exact:{branch:?}, remote=exact:\"origin\")"),
    );
    let untracked = revset_commit(
        jj,
        store,
        &format!("untracked_remote_bookmarks(exact:{branch:?}, remote=exact:\"origin\")"),
    );
    any.map(|_| untracked.is_none())
}

fn mint_unpublished_branch(jj: &JjEnv, store: &Path, workspaces: &Path, branch: &str) -> PathBuf {
    let workspace = workspaces.join(branch.replace('/', "-"));
    add_workspace(jj, store, &workspace, branch, "main", None).unwrap();
    std::fs::write(workspace.join("first.rs"), "first\n").unwrap();
    seal(jj, &workspace, "first commit", None).unwrap();
    export_bookmark_advance(jj, store, true, branch, "mint unpublished branch").unwrap();
    workspace
}

fn fetch_origin_into_tracking_ref(store: &Path, branch: &str) {
    let checkout = super::export::resolve_backing_checkout(store).unwrap();
    git(
        &checkout,
        &[
            "fetch",
            "-q",
            "origin",
            &format!("+refs/heads/{branch}:refs/remotes/origin/{branch}"),
        ],
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_forks_upstream_is_imported_untracked_and_never_moves_the_forks_main() {
    let Some((_home, project, origin, _workspaces, jj, store, branch, _workspace)) =
        stale_publication_fixture()
    else {
        return;
    };
    let upstream_root = TempDir::new().unwrap();
    let upstream = upstream_root.path().join("upstream.git");
    git(
        upstream_root.path(),
        &[
            "clone",
            "-q",
            "--bare",
            &origin.path().to_string_lossy(),
            &upstream.to_string_lossy(),
        ],
    );
    git(
        project.path(),
        &["remote", "add", "upstream", &upstream.to_string_lossy()],
    );
    let upstream_tip = advance_origin_outside(&upstream, "main", "upstream.rs");
    let config = jj
        .shell_env()
        .into_iter()
        .find_map(|(key, value)| (key == "JJ_CONFIG").then_some(value))
        .unwrap();
    let mut body = std::fs::read_to_string(&config).unwrap();
    body.push_str("\n[remotes.upstream]\nauto-track-bookmarks = \"glob:*\"\n");
    std::fs::write(&config, body).unwrap();
    let main_before = bookmark_commit(&jj, &store, "main").unwrap();
    let origin_refs = git_stdout(project.path(), &["for-each-ref", "refs/remotes/origin"]);

    let refused = fetch_remote_branch(&store, "origin", "main", Duration::from_secs(60));
    assert!(refused.unwrap_err().contains("fetch_origin_observation"));
    let fetched = fetch_remote_branch(&store, "upstream", "main", Duration::from_secs(60)).unwrap();
    assert_eq!(fetched.as_deref(), Some(upstream_tip.as_str()));
    // WHY: jj applies auto-tracking only when a remote bookmark first appears, so
    // the general import must be the first to see the ref.
    import_git(&jj, &store).unwrap();
    let imported = import_remote_bookmark(&jj, &store, "upstream", "main").unwrap();
    assert_eq!(imported.as_deref(), Some(upstream_tip.as_str()));

    let untracked = "untracked_remote_bookmarks(exact:\"main\", remote=exact:\"upstream\")";
    assert_eq!(
        revset_commit(&jj, &store, untracked),
        Some(upstream_tip.clone())
    );
    assert_eq!(bookmark_commit(&jj, &store, "main").unwrap(), main_before);
    assert_eq!(
        git_stdout(project.path(), &["for-each-ref", "refs/remotes/origin"]),
        origin_refs
    );
    assert_eq!(
        revset_commit(&jj, &store, &format!("{branch:?} & immutable()")),
        None,
        "agent work cut from the fork's main stays rewritable"
    );
    jj.run(
        &store,
        &[
            "describe",
            "-r",
            &branch,
            "-m",
            "rewritten after the upstream import",
            "--ignore-working-copy",
        ],
        "rewrite agent work after the upstream import",
    )
    .unwrap();

    let origin_before = git_stdout(origin.path(), &["for-each-ref", "--format=%(refname)"]);
    track_bookmark(&jj, &store, "main").unwrap();
    push_bookmark_to_origin(&jj, &store, "main");
    assert_eq!(
        git_stdout(origin.path(), &["for-each-ref", "--format=%(refname)"]),
        origin_before
    );
    assert_eq!(
        git_stdout(origin.path(), &["rev-parse", "refs/heads/main"]),
        main_before
    );

    git(&upstream, &["update-ref", "-d", "refs/heads/main"]);
    assert_eq!(
        fetch_remote_branch(&store, "upstream", "main", Duration::from_secs(60)).unwrap(),
        None
    );
    forget_remote_bookmarks(&jj, &store, "upstream", Some("main")).unwrap();
    import_git(&jj, &store).unwrap();
    assert_eq!(
        git_stdout(project.path(), &["rev-parse", "refs/remotes/upstream/main"]),
        upstream_tip
    );
    assert_eq!(
        revset_commit(
            &jj,
            &store,
            "remote_bookmarks(exact:\"main\", remote=exact:\"upstream\")"
        ),
        None
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_failed_restore_is_completed_by_the_next_general_import() {
    let Some((_home, project, origin, _workspaces, jj, store, _branch, _workspace)) =
        stale_publication_fixture()
    else {
        return;
    };
    let upstream_root = TempDir::new().unwrap();
    let upstream = upstream_root.path().join("upstream.git");
    git(
        upstream_root.path(),
        &[
            "clone",
            "-q",
            "--bare",
            &origin.path().to_string_lossy(),
            &upstream.to_string_lossy(),
        ],
    );
    git(
        project.path(),
        &["remote", "add", "upstream", &upstream.to_string_lossy()],
    );
    advance_origin_outside(&upstream, "main", "upstream.rs");
    fetch_remote_branch(&store, "upstream", "main", Duration::from_secs(60)).unwrap();
    import_remote_bookmark(&jj, &store, "upstream", "main").unwrap();
    let upstream_bookmarks = |jj: &JjEnv| {
        jj.run(
            &store,
            &[
                "bookmark",
                "list",
                "--all-remotes",
                "--ignore-working-copy",
                "-T",
                "if(remote == \"upstream\", name ++ \"\\n\")",
            ],
            "list upstream bookmarks",
        )
        .unwrap()
    };

    let clone = upstream_root.path().join("c");
    git(
        upstream_root.path(),
        &[
            "clone",
            "-q",
            &upstream.to_string_lossy(),
            &clone.to_string_lossy(),
        ],
    );
    git(&clone, &["push", "-q", "origin", "HEAD:refs/heads/feature"]);
    git(project.path(), &["fetch", "-q", "upstream"]);
    FAIL_NEXT_RESTORE.with(|fail| fail.set(true));
    assert!(import_git(&jj, &store).is_err());
    assert!(
        upstream_bookmarks(&jj).contains("feature"),
        "the failed half"
    );

    import_git(&jj, &store).unwrap();
    let after = upstream_bookmarks(&jj);
    assert!(!after.contains("feature"), "{after}");
    assert!(after.contains("main"), "{after}");
    import_git(&jj, &store).unwrap();
    assert_eq!(upstream_bookmarks(&jj), after, "and it stays settled");
}

#[test]
#[serial_test::serial(jj)]
fn a_hung_upstream_fetch_ends_at_its_deadline() {
    let Some((_home, project, _origin, _workspaces, _jj, store, _branch, _workspace)) =
        stale_publication_fixture()
    else {
        return;
    };
    git(project.path(), &["config", "protocol.ext.allow", "always"]);
    git(
        project.path(),
        &["remote", "add", "upstream", "ext::sh -c 'sleep 60'"],
    );
    let started = std::time::Instant::now();
    let error =
        fetch_remote_branch(&store, "upstream", "main", Duration::from_secs(2)).unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "returned after {:?}: {error}",
        started.elapsed()
    );
}

fn push_then_forget_then_reimport(jj: &JjEnv, store: &Path, branch: &str) {
    let snapshot = operation_id(jj, store).unwrap();
    push_bookmark_to_origin(jj, store, branch);
    jj.run(
        store,
        &["op", "restore", &snapshot, "--ignore-working-copy"],
        "pre-fix whole-store rollback",
    )
    .unwrap();
    jj.run(
        store,
        &["git", "export", "--ignore-working-copy"],
        "export after whole-store rollback",
    )
    .unwrap();
    fetch_origin_into_tracking_ref(store, branch);
    import_git(jj, store).unwrap();
}

#[test]
#[serial_test::serial(jj)]
fn an_untracked_remote_with_foreign_history_is_refused_and_left_untracked() {
    let Some((_home, project, origin, _workspaces, jj, store, branch, _workspace)) =
        stale_publication_fixture()
    else {
        return;
    };
    jj.run(
        &store,
        &[
            "bookmark",
            "untrack",
            &branch,
            "--remote=origin",
            "--ignore-working-copy",
        ],
        "untrack the fixture branch",
    )
    .unwrap();
    let local_before = bookmark_commit(&jj, &store, &branch).unwrap();
    let tree = git_stdout(project.path(), &["rev-parse", "main^{tree}"]);
    let foreign = git_stdout(
        project.path(),
        &["commit-tree", &tree, "-m", "another clone's unrelated push"],
    );
    git(
        project.path(),
        &[
            "push",
            "-q",
            "--force",
            "origin",
            &format!("{foreign}:refs/heads/{branch}"),
        ],
    );
    fetch_origin_into_tracking_ref(&store, &branch);
    import_git(&jj, &store).unwrap();
    assert_eq!(origin_tracking(&jj, &store, &branch), Some(false));
    assert!(
        !track_own_remote_of_same_lineage(&jj, &store, &branch).unwrap(),
        "a foreign remote copy is never tracked"
    );

    converge_managed_branch_after_remote_rewrite(&jj, &store, &branch).unwrap_err();
    assert_eq!(origin_tracking(&jj, &store, &branch), Some(false));
    assert_eq!(
        bookmark_commit(&jj, &store, &branch).as_deref(),
        Some(local_before.as_str())
    );
    assert_eq!(
        git_stdout(
            origin.path(),
            &["rev-parse", &format!("refs/heads/{branch}")]
        ),
        foreign
    );
}

// WHY: jj's default `immutable_heads()` includes untracked remote bookmarks.
#[test]
#[serial_test::serial(jj)]
fn a_base_advance_rebases_a_branch_whose_origin_copy_was_untracked() {
    let Some((_home, _project, origin, workspaces, jj, store, _branch, _workspace)) =
        stale_publication_fixture()
    else {
        return;
    };
    let branch = "agent/cairn-4804-builder-5";
    mint_unpublished_branch(&jj, &store, workspaces.path(), branch);
    push_then_forget_then_reimport(&jj, &store, branch);
    assert_eq!(origin_tracking(&jj, &store, branch), Some(false));
    let new_base = advance_store_main(&jj, &store);

    assert!(track_own_remote_of_same_lineage(&jj, &store, branch).unwrap());
    let snapshot = capture_branch_advance(&store, branch, "main").unwrap();
    let candidate = compute_branch_advance(&jj, snapshot, None, Duration::from_secs(60)).unwrap();
    install_branch_advance_exported(&jj, candidate)
        .unwrap()
        .export
        .unwrap();
    assert!(branch_carries_commit(&jj, &store, branch, &new_base));
    assert_eq!(origin_tracking(&jj, &store, branch), Some(true));

    push_bookmark_to_origin(&jj, &store, branch);
    assert_eq!(
        git_stdout(
            origin.path(),
            &["rev-parse", &format!("refs/heads/{branch}")]
        ),
        bookmark_commit(&jj, &store, branch).unwrap()
    );
}

struct ReplayLockFixture {
    _home: TempDir,
    _proj: TempDir,
    _wts: TempDir,
    jj: JjEnv,
    store: PathBuf,
    branch: &'static str,
    lock: PathBuf,
}

fn replay_lock_fixture(bin: &str) -> ReplayLockFixture {
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    let branch = "agent/cairn-4994-builder-0";
    let ws = wts.path().join("job");
    provisioned_project(
        bin,
        proj.path(),
        &store,
        &[(std::path::Path::new(&ws), branch)],
    );
    std::fs::write(ws.join("agent.rs"), "agent work\n").unwrap();
    seal(&jj, &ws, "agent work", None).unwrap();
    advance_project(proj.path());
    ensure_project_store(&jj, &store, proj.path()).unwrap();
    git(proj.path(), &["pack-refs", "--all"]);
    let lock = proj.path().join(".git").join("packed-refs.lock");
    ReplayLockFixture {
        _home: home,
        _proj: proj,
        _wts: wts,
        jj,
        store,
        branch,
        lock,
    }
}

// WHY: jj-lib writes `refs/jj/keep/<id>` before `Transaction::commit`, so a
// rewrite that loses `packed-refs.lock` is safe to repeat; a jj upgrade that
// moves that write would make the repeat double-apply.
#[test]
#[serial_test::serial(jj)]
fn a_rewrite_that_loses_the_packed_refs_lock_commits_no_operation() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping lost-lock rewrite premise test: jj not resolvable");
        return;
    };
    let fx = replay_lock_fixture(&bin);
    let pre_op = operation_id(&fx.jj, &fx.store).unwrap();
    let pre_tip = bookmark_commit(&fx.jj, &fx.store, fx.branch).unwrap();

    std::fs::write(&fx.lock, "held by a live writer\n").unwrap();
    let held = std::fs::File::open(&fx.lock).unwrap();
    let result = fx.jj.run(
        &fx.store,
        &[
            "rebase",
            "-b",
            fx.branch,
            "-o",
            "main",
            "--ignore-working-copy",
        ],
        "bare jj rebase under a held lock",
    );
    drop(held);
    std::fs::remove_file(&fx.lock).unwrap();

    let error = result.expect_err("a rebase cannot write its commits while the lock is held");
    assert!(
        packed_refs_lock_error(&error),
        "the failure is recognizable as lock contention: {error}"
    );
    assert_eq!(
        operation_id(&fx.jj, &fx.store).unwrap(),
        pre_op,
        "the failed rewrite committed no operation"
    );
    assert_eq!(
        bookmark_commit(&fx.jj, &fx.store, fx.branch).as_deref(),
        Some(pre_tip.as_str()),
        "and moved no bookmark"
    );
}

fn store_empty_commit_on(jj: &JjEnv, store: &Path, bookmark: &str, message: &str) -> String {
    let on = format!("bookmarks(exact:{bookmark:?})");
    jj.run(
        store,
        &[
            "new",
            "--no-edit",
            &on,
            "-m",
            message,
            "--ignore-working-copy",
        ],
        "new empty commit",
    )
    .unwrap();
    let commit = revset_commit(
        jj,
        store,
        &format!("children({on}) & empty() & description(substring:{message:?})"),
    )
    .unwrap();
    jj.run(
        store,
        &[
            "bookmark",
            "set",
            bookmark,
            "-r",
            &commit,
            "--ignore-working-copy",
        ],
        "move bookmark onto the empty commit",
    )
    .unwrap();
    commit
}

#[test]
#[serial_test::serial(jj)]
fn publication_refuses_a_branch_that_is_only_empty_commits() {
    let Some(bin) = jj_bin() else { return };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let branch = "agent/cairn-5603-builder-0";
    jj.run(
        &store,
        &[
            "bookmark",
            "create",
            branch,
            "-r",
            "main",
            "--ignore-working-copy",
        ],
        "create branch",
    )
    .unwrap();
    let only = store_empty_commit_on(&jj, &store, branch, "fix: apply write-check changes");

    drop_empty_commits(&jj, &store, branch, "main").unwrap_err();
    assert_eq!(bookmark_commit(&jj, &store, branch), Some(only));
}

fn stale_expectation_fixture(
    bin: &str,
    branch: &str,
) -> (TempDir, TempDir, JjEnv, PathBuf, String) {
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    init_project(proj.path());
    git(proj.path(), &["checkout", "-q", "--detach"]);
    let jj = JjEnv::resolve(bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&jj, &store, proj.path()).unwrap();
    let base = bookmark_commit(&jj, &store, "main").unwrap();
    create_bookmark_at(&jj, &store, branch, &base).unwrap();
    (home, proj, jj, store, base)
}

async fn publish_file(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    expected: &str,
    path: &str,
) -> Result<String, String> {
    let published = publish_logical_head_exported(
        jj,
        store,
        branch,
        expected,
        ProposedPublication::Mutations(vec![crate::LogicalTreeMutation {
            path: path.to_string(),
            content: Some(format!("{path}\n").into_bytes()),
        }]),
        None,
        crate::PublicationMode::Child {
            description: format!("add {path}"),
        },
    )
    .await?;
    published.export?;
    Ok(published.landed.head)
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_stale_export_expectation_never_rewinds_a_later_publication() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping stale export expectation test: jj not resolvable");
        return;
    };
    let branch = "agent/cairn-5757-builder-0";
    let (_home, proj, jj, store, base) = stale_expectation_fixture(&bin, branch);

    let first = publish_file(&jj, &store, branch, &base, "first.rs")
        .await
        .unwrap();
    let push_read = bookmark_commit(&jj, &store, branch).unwrap();
    assert_eq!(push_read, first);
    let second = publish_file(&jj, &store, branch, &first, "second.rs")
        .await
        .unwrap();

    export_git_verified(
        &jj,
        &store,
        true,
        "push verifies a stale read",
        &[(branch, push_read.as_str())],
    )
    .expect("git carrying a descendant of the expected commit is not a freeze");

    assert_eq!(
        bookmark_commit(&jj, &store, branch).as_deref(),
        Some(second.as_str()),
        "the second publication must still be the branch head"
    );
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", &format!("refs/heads/{branch}")]),
        second
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_bookmark_moved_off_the_expected_commit_is_an_error_and_left_alone() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping moved-bookmark export test: jj not resolvable");
        return;
    };
    let branch = "agent/cairn-5757-builder-1";
    let (_home, proj, jj, store, base) = stale_expectation_fixture(&bin, branch);

    let first = publish_file(&jj, &store, branch, &base, "first.rs")
        .await
        .unwrap();
    let scratch = "agent/cairn-5757-scratch";
    create_bookmark_at(&jj, &store, scratch, &base).unwrap();
    let sibling = publish_file(&jj, &store, scratch, &base, "sibling.rs")
        .await
        .unwrap();
    jj.run(
        &store,
        &[
            "bookmark",
            "set",
            branch,
            "-r",
            &sibling,
            "--allow-backwards",
            "--ignore-working-copy",
        ],
        "move the branch sideways",
    )
    .unwrap();
    export_git_preserving_checkout(&jj, &store, true, "export the sideways move").unwrap();

    let error = export_git_verified(
        &jj,
        &store,
        true,
        "verify a commit the branch no longer carries",
        &[(branch, first.as_str())],
    )
    .expect_err("the expected commit is not on the branch, so this cannot be success");
    assert!(is_export_freeze_error(&error), "{error}");

    assert_eq!(
        bookmark_commit(&jj, &store, branch).as_deref(),
        Some(sibling.as_str()),
        "the verifier must not move a bookmark another writer moved"
    );
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", &format!("refs/heads/{branch}")]),
        sibling
    );
}

#[test]
fn operation_budget_timeout_classification_keeps_rollback_failure_loudest() {
    for error in [
        "jj rebase timed out after 10s and was killed",
        "jj log timed out: operation budget exhausted before spawning",
    ] {
        assert_eq!(reconcile_failure_kind(error), RECONCILE_TIMEOUT);
        assert_eq!(
            reconcile_failure_kind(&format!("{error}\n{ROLLBACK_INCOMPLETE} could not restore")),
            ROLLBACK_FAILED,
        );
    }
}

#[test]
#[serial_test::serial(jj)]
fn a_read_pinned_to_an_operation_never_settles_divergent_heads() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping a_read_pinned_to_an_operation_never_settles_divergent_heads: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);
    let op_heads = || {
        std::fs::read_dir(
            store
                .join(".jj")
                .join("repo")
                .join("op_heads")
                .join("heads"),
        )
        .unwrap()
        .count()
    };

    let base_op = current_op_id(&jj, &store);
    for name in ["fork-a", "fork-b"] {
        jj.run(
            &store,
            &[
                "bookmark",
                "create",
                name,
                "-r",
                "main",
                "--ignore-working-copy",
                "--at-op",
                &base_op,
            ],
            "fork the operation log",
        )
        .unwrap();
    }
    assert_eq!(op_heads(), 2, "two operations forked from one base");

    let pinned = jj.at_operation(&base_op);
    let listed = file_list(&pinned, &store, "main", "").unwrap();
    assert!(!listed.is_empty(), "the pinned read answered");
    assert!(
        paths_changed_between(&pinned, &store, "main", "main", &listed)
            .unwrap()
            .is_empty()
    );
    assert_eq!(op_heads(), 2, "a pinned read settles nothing");

    file_list(&jj, &store, "main", "").unwrap();
    assert_eq!(
        op_heads(),
        1,
        "an unpinned read merges the divergent heads: the write the pin avoids"
    );
}

#[cfg(unix)]
fn admission_marker_env(home: &Path) -> (JjEnv, PathBuf) {
    use std::os::unix::fs::PermissionsExt;
    // WHY: a fresh test process can spend three seconds probing its login-shell
    // PATH; resolve it before budgets meant to measure the marker child start.
    let _ = cairn_platform::env::get_user_path();
    let script = home.join("admission-jj");
    std::fs::write(
        &script,
        "#!/bin/sh\nprintf x >> \"$1\"\nsleep \"$2\"\nexit \"$3\"\n",
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    (
        JjEnv::with_binary(script.to_string_lossy(), home),
        home.join("spawn-marker"),
    )
}

#[cfg(unix)]
#[test]
#[serial_test::serial(jj)]
fn operation_budget_minimum_rejects_before_spawn_and_records_admission() {
    let home = tempfile::tempdir().unwrap();
    let (original, marker) = admission_marker_env(home.path());
    let budgeted = original.with_operation_budget(Duration::from_millis(18));
    let error = budgeted
        .run(
            home.path(),
            &[marker.to_str().unwrap(), "0", "0"],
            "forward below minimum",
        )
        .unwrap_err();
    assert!(is_jj_timeout_error(&error), "{error}");
    let outer_error = budgeted
        .check_operation_budget("outer final check")
        .unwrap_err();
    assert!(is_jj_timeout_error(&outer_error), "{outer_error}");
    assert!(
        !marker.exists(),
        "admission must reject before executing the marker"
    );
}

#[cfg(unix)]
#[test]
#[serial_test::serial(jj)]
fn operation_budget_cleanup_below_forward_minimum_still_attempts_spawn() {
    let home = tempfile::tempdir().unwrap();
    let forward = JjEnv::with_binary("unused", home.path()).with_operation_budget(Duration::ZERO);
    let mut cleanup = forward.cleanup_env();
    // WHY: a missing executable gives deterministic evidence of reaching spawn even
    // when a loaded executor cannot schedule a marker process in this interval.
    cleanup.operation_deadline =
        Some(std::time::Instant::now() + JJ_FORWARD_SUBPROCESS_MINIMUM / 2);
    let mut command = std::process::Command::new(home.path().join("missing-executable"));
    let error = cleanup
        .command_output(&mut command, Duration::from_secs(30), "short cleanup")
        .unwrap_err();
    assert!(
        !is_jj_timeout_error(&error),
        "cleanup must reach spawn, not minimum admission: {error}"
    );
    cleanup.operation_deadline = Some(std::time::Instant::now() + Duration::from_millis(18));
    assert!(cleanup
        .check_operation_budget("cleanup final check")
        .is_ok());
}

#[cfg(unix)]
#[test]
#[serial_test::serial(jj)]
fn operation_budget_successor_preserves_deadline_trace_and_old_cleanup_barriers() {
    let home = tempfile::tempdir().unwrap();
    let (original, marker) = admission_marker_env(home.path());
    let forward = original.with_operation_budget(Duration::from_secs(30));
    let old_clone = forward.clone();
    let cleanup = forward.cleanup_env();
    cleanup
        .run(
            home.path(),
            &[marker.to_str().unwrap(), "0", "0"],
            "first restored conflict",
        )
        .unwrap();
    let successor = forward.next_transaction_after_restored_conflict().unwrap();
    assert_eq!(successor.operation_deadline, forward.operation_deadline);
    assert!(
        successor
            .next_transaction_after_restored_conflict()
            .is_err(),
        "successor has not rolled back"
    );
    successor
        .clone()
        .run(
            home.path(),
            &[marker.to_str().unwrap(), "0", "0"],
            "structural successor",
        )
        .unwrap();
    for old in [&forward, &old_clone] {
        old.run(
            home.path(),
            &[marker.to_str().unwrap(), "0", "0"],
            "old transaction retry",
        )
        .unwrap_err();
    }
    assert_eq!(std::fs::read(&marker).unwrap(), b"xx");

    let _ = successor.cleanup_env();
    let next = successor
        .next_transaction_after_restored_conflict()
        .unwrap();
    assert_eq!(next.operation_deadline, forward.operation_deadline);
    assert!(successor
        .run(
            home.path(),
            &[marker.to_str().unwrap(), "0", "0"],
            "closed successor retry",
        )
        .unwrap_err()
        .contains("cleanup has started"));
}

#[test]
fn operation_budget_successor_rejects_cleanup_expiry_and_insufficient_remainder() {
    let home = tempfile::tempdir().unwrap();
    let original = JjEnv::with_binary("unused", home.path());
    assert!(original.next_transaction_after_restored_conflict().is_err());
    let forward = original.with_operation_budget(Duration::from_secs(30));
    assert!(forward.next_transaction_after_restored_conflict().is_err());
    assert!(forward
        .cleanup_env()
        .next_transaction_after_restored_conflict()
        .is_err());
    for budget in [Duration::ZERO, Duration::from_millis(18)] {
        let short = original.with_operation_budget(budget);
        let _cleanup = short.cleanup_env();
        let error = match short.next_transaction_after_restored_conflict() {
            Ok(_) => panic!("an exhausted or subminimum operation must not be revived"),
            Err(error) => error,
        };
        assert!(is_jj_timeout_error(&error), "{error}");
    }
}

#[test]
#[serial_test::serial(jj)]
fn child_merge_push_refused_without_target_flatten() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping child_merge_push_refused_without_target_flatten: jj not resolvable");
        return;
    };
    let hub = setup_wedged_hub(&bin);
    let child = hub.child;

    // WHY: raw jj records the conflict that detached replay would refuse to install.
    rebase_recording_conflict(&hub.jj, &hub.store, child, hub.int);
    let checkout = resolve_backing_checkout(&hub.store).expect("backing checkout");
    let int_ref = format!("refs/heads/{}", hub.int);
    let int_ref_before = git_stdout(&checkout, &["rev-parse", &int_ref]);

    let target_tip = bookmark_commit(&hub.jj, &hub.store, hub.int).unwrap();
    let child_tip = bookmark_commit(&hub.jj, &hub.store, child).unwrap();
    install_default_landing(&hub.store, &[(hub.int, &target_tip, &child_tip)]).unwrap();
    let err = export_git_verified(
        &hub.jj,
        &hub.store,
        true,
        "advance landing bookmarks",
        &[(hub.int, &child_tip)],
    )
    .expect_err("conflict scaffolding must not reach Git");
    assert!(err.contains(CONFLICT_SCAFFOLDING_EXPORT_REFUSAL), "{err}");
    assert_eq!(
        git_stdout(&checkout, &["rev-parse", &int_ref]),
        int_ref_before,
        "the integration git ref did not move onto the scaffolded fold"
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_genuinely_divergent_branch_is_reported_rather_than_settled() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping divergent_branch_is_reported: jj not resolvable");
        return;
    };
    let fx = setup_tracked_origin(&bin);
    let branch = "agent/cairn-2-builder-1";

    let exported = store_child_of(&fx, "main", "agent work");
    create_bookmark_at(&fx.jj, &fx.store, branch, &exported).unwrap();
    export_git_preserving_checkout(&fx.jj, &fx.store, true, "test agent branch export").unwrap();
    let store_side = store_child_of(&fx, &exported, "store-only work");
    set_bookmark_at(&fx.jj, &fx.store, branch, &store_side).unwrap();
    let git_side = advance_origin_from(&fx, &exported, "stranger.txt", "unrelated\n");
    git(
        fx.proj.path(),
        &["update-ref", &format!("refs/heads/{branch}"), &git_side],
    );
    import_git(&fx.jj, &fx.store).unwrap();
    assert!(bookmark_name_is_conflicted(&fx.jj, &fx.store, branch).unwrap());

    let before = operation_id(&fx.jj, &fx.store).unwrap();
    let error = repair_conflicted_bookmark_name(&fx.jj, &fx.store, branch)
        .expect_err("divergent targets must not be settled by picking one");

    let text = error.to_string();
    assert_eq!(
        reconcile_failure_kind(&text),
        "conflicted_bookmark",
        "{text}"
    );
    assert!(
        bookmark_name_is_conflicted(&fx.jj, &fx.store, branch).unwrap(),
        "a refused repair must leave both sides intact"
    );
    assert_eq!(
        operation_id(&fx.jj, &fx.store).unwrap(),
        before,
        "a refusal writes nothing"
    );

    let refusal = error.refusal().expect("a refusal, not a jj failure");
    let commands = refusal.commands.join("\n");
    assert_no_rebase_touches_main(&fx, &refusal.commands);
    assert!(
        !refusal
            .commands
            .iter()
            .any(|line| line.contains("bookmark set") && !line.contains("::")),
        "{commands}"
    );

    let assessment = assess_conflicted_bookmark_name(&fx.jj, &fx.store, branch, None)
        .unwrap()
        .expect("the name is conflicted");
    assert_eq!(assessment.conflict, refusal.conflict);
    assert_eq!(
        assessment.outlook,
        ConflictedNameOutlook::Refused(Box::new(refusal.clone()))
    );
    assert!(assessment.bases.is_empty(), "no base branch was named");

    // WHY: `git_side` is origin's `main`, which jj holds immutable, so the
    // ordering that keeps it is the one a maintainer can run here.
    let keep_git_side = refusal
        .commands
        .iter()
        .position(|line| line.contains(" rebase ") && line.ends_with(&format!("-d {git_side}")))
        .expect("an ordering keeping the git side");
    for line in &refusal.commands[keep_git_side..keep_git_side + 2] {
        run_offered_command(&fx, line);
    }
    assert!(!bookmark_name_is_conflicted(&fx.jj, &fx.store, branch).unwrap());
    for side in [&store_side, &git_side] {
        assert!(
            revset_commit(
                &fx.jj,
                &fx.store,
                &format!("::{branch} & change_id({})", change_of(&fx, side))
            )
            .is_some(),
            "{side} survives the offered repair"
        );
    }
}

#[test]
#[serial_test::serial(jj)]
fn a_foreign_commit_imported_into_the_tracking_ref_is_never_superseded() {
    let Some((_home, _project, origin, workspaces, jj, store, branch, _workspace)) =
        stale_publication_fixture()
    else {
        return;
    };
    let rewritten = rewrite_published_branch(&jj, &store, workspaces.path(), &branch);
    let outside = advance_origin_outside(origin.path(), &branch, "outside.rs");
    fetch_origin_into_tracking_ref(&store, &branch);
    import_git(&jj, &store).unwrap();
    assert_eq!(
        revset_commit(
            &jj,
            &store,
            &format!("tracked_remote_bookmarks(exact:{branch:?}, remote=exact:\"origin\")")
        ),
        Some(outside.clone())
    );
    assert!(
        !origin_copy_is_superseded(&jj, &store, &branch, &rewritten, &outside).unwrap(),
        "a commit the store never rewrote is foreign, whatever the tracking ref says"
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_fold_repairs_a_frozen_integration_ref_instead_of_reporting_success() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping fold_repairs_a_frozen_integration_ref: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    init_project(proj.path());
    git(proj.path(), &["checkout", "-q", "--detach"]);
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&jj, &store, proj.path()).unwrap();

    let integration = "agent/cairn-1-coordinator-0";
    let child = "agent/cairn-2-builder-0";
    let base = git_stdout(proj.path(), &["rev-parse", "refs/heads/main"]);
    create_bookmark_at(&jj, &store, integration, &base).unwrap();
    jj.run(
        &store,
        &[
            "new",
            integration,
            "-m",
            "child work",
            "--ignore-working-copy",
        ],
        "child seal",
    )
    .unwrap();
    let child_tip = jj
        .run(
            &store,
            &[
                "log",
                "-r",
                &format!("heads({integration}::)"),
                "--no-graph",
                "-T",
                "commit_id",
                "--ignore-working-copy",
            ],
            "child tip",
        )
        .unwrap();
    create_bookmark_at(&jj, &store, child, &child_tip).unwrap();
    export_git_preserving_checkout(&jj, &store, true, "seed export").unwrap();

    // WHY: the outside move must differ from both what jj last exported and the
    // commit the fold lands, or there is nothing for jj to refuse.
    git(proj.path(), &["checkout", "-q", "--detach", &base]);
    std::fs::write(proj.path().join("outside.rs"), "moved outside jj\n").unwrap();
    git(proj.path(), &["add", "-A"]);
    git(proj.path(), &["commit", "-q", "-m", "moved outside jj"]);
    let outside = git_stdout(proj.path(), &["rev-parse", "HEAD"]);
    assert_ne!(outside, base);
    assert_ne!(outside, child_tip);
    git(
        proj.path(),
        &["update-ref", &format!("refs/heads/{integration}"), &outside],
    );

    install_default_landing(&store, &[(integration, &base, &child_tip)]).unwrap();
    export_git_verified(
        &jj,
        &store,
        true,
        "advance landing bookmarks",
        &[(integration, &child_tip)],
    )
    .unwrap();

    assert_eq!(
        bookmark_commit(&jj, &store, integration).as_deref(),
        Some(child_tip.as_str())
    );
    assert_eq!(
        git_stdout(
            proj.path(),
            &["rev-parse", &format!("refs/heads/{integration}")]
        ),
        child_tip,
        "the fold must leave the integration ref at the folded tip, not the pre-merge one"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_publication_reports_an_unrepairable_export_instead_of_success() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping publication_reports_an_unrepairable_export: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    init_project(proj.path());
    git(proj.path(), &["checkout", "-q", "--detach"]);
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&jj, &store, proj.path()).unwrap();

    let base = bookmark_commit(&jj, &store, "main").unwrap();
    git(proj.path(), &["update-ref", "refs/heads/feat/inner", &base]);
    create_bookmark_at(&jj, &store, "feat", &base).unwrap();

    let published = publish_logical_head_exported(
        &jj,
        &store,
        "feat",
        &base,
        ProposedPublication::Mutations(vec![crate::LogicalTreeMutation {
            path: "blocked.rs".to_string(),
            content: Some(b"blocked\n".to_vec()),
        }]),
        None,
        crate::PublicationMode::Child {
            description: "a commit whose ref cannot be written".into(),
        },
    )
    .await
    .expect("the transaction itself succeeds; only its export leg is blocked");

    assert!(
        !published.landed.head.is_empty(),
        "the commit is real \u{2014} the transaction committed before the export ran"
    );
    let error = published
        .export
        .expect_err("a blocked export must not be reported as a published commit");
    assert!(
        is_export_freeze_error(&error),
        "expected the typed export-freeze family, got: {error}"
    );
}

pub(super) fn advance_main_shared(jj: &JjEnv, store: &Path, wts: &Path, content: &str) {
    let oob = "agent/cairn-9-oob-0";
    let ws = wts.join("oob");
    add_workspace(jj, store, &ws, oob, "main", None).unwrap();
    std::fs::write(ws.join("shared.rs"), content).unwrap();
    seal(jj, &ws, "main advances shared", None).unwrap();
    let tip = bookmark_commit(jj, store, oob).unwrap();
    jj.run(
        store,
        &[
            "bookmark",
            "set",
            "main",
            "-r",
            &tip,
            "--ignore-working-copy",
        ],
        "advance main",
    )
    .unwrap();
}

fn advance_origin_outside(origin: &Path, branch: &str, file: &str) -> String {
    let outside = TempDir::new().unwrap();
    let clone = outside.path().join("c");
    git(
        outside.path(),
        &[
            "clone",
            "-q",
            "--branch",
            branch,
            &origin.to_string_lossy(),
            &clone.to_string_lossy(),
        ],
    );
    git(&clone, &["config", "user.email", "o@e.com"]);
    git(&clone, &["config", "user.name", "o"]);
    std::fs::write(clone.join(file), format!("{file}\n")).unwrap();
    git(&clone, &["add", "-A"]);
    git(&clone, &["commit", "-q", "-m", "merged outside Cairn"]);
    git(
        &clone,
        &["push", "-q", "origin", &format!("HEAD:refs/heads/{branch}")],
    );
    git_stdout(&clone, &["rev-parse", "HEAD"])
}

fn assert_no_rebase_touches_main(fx: &TrackedOrigin, commands: &[String]) {
    for line in commands.iter().filter(|line| line.contains(" rebase -r '")) {
        let revset = line
            .split(" rebase -r '")
            .nth(1)
            .and_then(|rest| rest.split("' -d ").next())
            .unwrap_or_else(|| panic!("unparseable rebase: {line}"));
        let touched = fx
            .jj
            .run(
                &fx.store,
                &[
                    "log",
                    "-r",
                    &format!("({revset}) & ::main"),
                    "--no-graph",
                    "-T",
                    "commit_id ++ \"\\n\"",
                    "--ignore-working-copy",
                ],
                "offered rebase range against main",
            )
            .unwrap();
        assert!(
            touched.trim().is_empty(),
            "the offered `{line}` would rewrite main's commits: {touched}"
        );
    }
}

fn change_of(fx: &TrackedOrigin, commit: &str) -> String {
    fx.jj
        .run(
            &fx.store,
            &[
                "log",
                "-r",
                commit,
                "--no-graph",
                "-T",
                "change_id",
                "--ignore-working-copy",
            ],
            "test change id",
        )
        .unwrap()
}

pub(super) fn commit_summary(jj: &JjEnv, store: &Path, commit: &str) -> String {
    jj.run(
        store,
        &["diff", "-r", commit, "--summary", "--ignore-working-copy"],
        "commit summary",
    )
    .unwrap()
    .trim()
    .to_string()
}

pub(super) fn commits_oldest_first(jj: &JjEnv, store: &Path, range: &str) -> Vec<(String, String)> {
    jj.run(
        store,
        &[
            "log",
            "-r",
            range,
            "--reversed",
            "--no-graph",
            "-T",
            "commit_id ++ \"\\x1f\" ++ description.first_line() ++ \"\\n\"",
            "--ignore-working-copy",
        ],
        "commits oldest first",
    )
    .unwrap()
    .lines()
    .filter_map(|line| line.split_once('\u{1f}'))
    .map(|(id, subject)| (id.to_string(), subject.to_string()))
    .collect()
}

pub(super) fn description_of(jj: &JjEnv, store: &Path, revset: &str) -> String {
    jj.run(
        store,
        &[
            "log",
            "-r",
            revset,
            "--no-graph",
            "-T",
            "description",
            "--ignore-working-copy",
        ],
        "description",
    )
    .unwrap()
}

fn rewrite_published_branch(jj: &JjEnv, store: &Path, workspaces: &Path, branch: &str) -> String {
    advance_main_to(
        jj,
        store,
        workspaces,
        "advance",
        "advanced.rs",
        "advanced\n",
    );
    let snapshot = capture_branch_advance(store, branch, "main").unwrap();
    let candidate = compute_branch_advance(jj, snapshot, None, Duration::from_secs(60)).unwrap();
    let installed = install_branch_advance_exported(jj, candidate).unwrap();
    installed.export.unwrap();
    installed.head
}

fn run_offered_command(fx: &TrackedOrigin, line: &str) {
    let line = line
        .strip_prefix("jj ")
        .unwrap_or_else(|| panic!("not a jj command: {line}"));
    let status = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!("'{}' {line}", fx.jj.binary_path()))
        .envs(fx.jj.shell_env())
        .status()
        .unwrap();
    assert!(status.success(), "offered command failed: jj {line}");
}

fn advance_main_to(jj: &JjEnv, store: &Path, wts: &Path, name: &str, path: &str, content: &str) {
    let bookmark = format!("agent/CAIRN-9-{name}-0");
    let workspace = wts.join(name);
    add_workspace(jj, store, &workspace, &bookmark, "main", None).unwrap();
    std::fs::write(workspace.join(path), content).unwrap();
    seal(jj, &workspace, name, None).unwrap();
    let tip = bookmark_commit(jj, store, &bookmark).unwrap();
    jj.run(
        store,
        &[
            "bookmark",
            "set",
            "main",
            "-r",
            &tip,
            "--ignore-working-copy",
        ],
        "advance main",
    )
    .unwrap();
}
