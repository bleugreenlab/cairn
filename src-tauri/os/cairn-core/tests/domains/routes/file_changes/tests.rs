use cairn_core::routes::file_changes::*;

#[test]
fn a_patch_maps_to_one_change_per_path_with_its_status_and_counts() {
    let patch = "\
diff --git a/new.txt b/new.txt
new file mode 100644
index 0000000..5626abf
--- /dev/null
+++ b/new.txt
@@ -0,0 +1,2 @@
+one
+two
diff --git a/gone.txt b/gone.txt
deleted file mode 100644
index 5626abf..0000000
--- a/gone.txt
+++ /dev/null
@@ -1 +0,0 @@
-one
diff --git a/old.txt b/moved.txt
similarity index 80%
rename from old.txt
rename to moved.txt
index 1111111..2222222 100644
--- a/old.txt
+++ b/moved.txt
@@ -1,2 +1,2 @@
 keep
-before
+after
diff --git a/edit.txt b/edit.txt
index 3333333..4444444 100644
--- a/edit.txt
+++ b/edit.txt
@@ -1,2 +1,3 @@
 a
-b
+c
+d
";
    let change =
        |path: &str, previous: Option<&str>, status: &str, additions, deletions| FileChangeInput {
            path: path.into(),
            previous_path: previous.map(str::to_owned),
            status: status.into(),
            additions,
            deletions,
        };
    assert_eq!(
        file_changes_from_patch(patch),
        vec![
            change("new.txt", None, "added", 2, 0),
            change("gone.txt", None, "deleted", 0, 1),
            change("moved.txt", Some("old.txt"), "renamed", 1, 1),
            change("edit.txt", None, "modified", 2, 1),
        ]
    );
}

#[test]
fn names_git_pads_or_quotes_keep_their_exact_path() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path();
    let git = |args: &[&str]| {
        let output = cairn_core::internal::env::git()
            .args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .current_dir(repo)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    git(&["init", "-q", "-b", "main"]);
    std::fs::write(repo.join("notes.txt "), "one\n").unwrap();
    std::fs::write(repo.join("price€.txt"), "one\n").unwrap();
    git(&["add", "-A"]);
    git(&["commit", "-qm", "base"]);
    let base = git(&["rev-parse", "HEAD"]).trim().to_string();
    std::fs::write(repo.join("asset.bin "), [0u8, 1, 2, 0, 3]).unwrap();
    std::fs::write(repo.join("image data.bin"), [0u8, 4, 5, 0, 6]).unwrap();
    std::fs::write(repo.join("notes.txt "), "two\n").unwrap();
    std::fs::write(repo.join("price€.txt"), "two\n").unwrap();
    git(&["add", "-A"]);
    git(&["commit", "-qm", "names"]);
    let patch = git(&["diff", "--no-ext-diff", "--binary", &base, "HEAD"]);
    let change = |path: &str, status: &str, additions, deletions| FileChangeInput {
        path: path.into(),
        previous_path: None,
        status: status.into(),
        additions,
        deletions,
    };
    assert_eq!(
        file_changes_from_patch(&patch),
        vec![
            change("asset.bin ", "added", 0, 0),
            change("image data.bin", "added", 0, 0),
            change("notes.txt ", "modified", 1, 1),
            change("price€.txt", "modified", 1, 1),
        ],
        "{patch}"
    );
}
