use super::StoreGit;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Seek, Write};
use std::process::{Output, Stdio};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeBaseline {
    pub tree: String,
    pub conflicts: BTreeMap<String, ConflictFingerprint>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConflictFingerprint {
    pub base: Option<TreeEntry>,
    pub ours: Option<TreeEntry>,
    pub theirs: Option<TreeEntry>,
    related: BTreeMap<String, RelatedConflictInput>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct RelatedConflictInput {
    stages: [Option<TreeEntry>; 3],
    base_entries: BTreeSet<Option<TreeEntry>>,
    ours: Option<TreeEntry>,
    theirs: Option<TreeEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TreeEntry {
    pub mode: u32,
    pub oid: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TreeEdit {
    Write { mode: u32, bytes: Vec<u8> },
    Use(TreeEntry),
    Delete,
}

impl StoreGit {
    pub fn merge_baseline(&self, ours: &str, theirs: &str) -> Result<MergeBaseline, String> {
        for commit in [ours, theirs] {
            if !self.has_commit(commit)? {
                return Err(format!("not a commit object ID: {commit:?}"));
            }
        }
        let args = [
            "merge-tree",
            "--write-tree",
            "--messages",
            "-z",
            ours,
            theirs,
        ];
        let output = self.command(&args).output().map_err(|e| e.to_string())?;
        let status = output.status.code();
        if !matches!(status, Some(0 | 1)) {
            return Err(git_error("merge-tree", &output));
        }
        let mut records = nul_fields(&output.stdout)?;
        let tree = checked_oid(next_field(&mut records)?)?.to_owned();
        let mut conflicts = BTreeMap::<String, ConflictFingerprint>::new();
        for record in records.by_ref().take_while(|record| !record.is_empty()) {
            let (header, path) = split_field(record, '\t')?;
            let (entry, stage) = split_field(header, ' ').and_then(|(mode, rest)| {
                let (oid, stage) = split_field(rest, ' ')?;
                Ok((tree_entry(mode, oid)?, stage))
            })?;
            let slots = conflicts.entry(path.to_owned()).or_default();
            let slot = match stage {
                "1" => &mut slots.base,
                "2" => &mut slots.ours,
                "3" => &mut slots.theirs,
                _ => return Err(format!("invalid Git conflict stage: {stage:?}")),
            };
            if slot.replace(entry).is_some() {
                return Err(format!("duplicate Git conflict stage for {path:?}"));
            }
        }

        let mut links = BTreeMap::<String, BTreeSet<String>>::new();
        let mut unstaged = BTreeSet::new();
        while let Some(count) = records.next() {
            let count: usize = count
                .parse()
                .map_err(|_| "invalid Git conflict path count")?;
            let paths = (0..count)
                .map(|_| next_field(&mut records).map(str::to_owned))
                .collect::<Result<Vec<_>, _>>()?;
            let kind = next_field(&mut records)?;
            next_field(&mut records)?;
            if !kind.starts_with("CONFLICT") {
                continue;
            }
            if paths.iter().all(|path| !conflicts.contains_key(path)) {
                unstaged.extend(paths.iter().cloned());
            }
            if paths.len() > 1 {
                for path in &paths {
                    links
                        .entry(path.clone())
                        .or_default()
                        .extend(paths.iter().cloned());
                }
            }
        }
        for path in unstaged {
            links.entry(path.clone()).or_default();
            conflicts.entry(path).or_default();
        }

        if !links.is_empty() {
            let bases = self.output(&["merge-base", "--all", ours, theirs])?;
            let base_trees = bases
                .lines()
                .map(|base| self.commit_tree_id(base))
                .collect::<Result<Vec<_>, _>>()?;
            let ours_tree = self.commit_tree_id(ours)?;
            let theirs_tree = self.commit_tree_id(theirs)?;
            while let Some((first, _)) = links.first_key_value() {
                let mut pending = vec![first.clone()];
                let mut related = BTreeMap::new();
                while let Some(path) = pending.pop() {
                    let Some(neighbors) = links.remove(&path) else {
                        continue;
                    };
                    pending.extend(neighbors);
                    let base_entries = base_trees
                        .iter()
                        .map(|tree| self.tree_entry(tree, &path))
                        .collect::<Result<_, _>>()?;
                    related.insert(
                        path.clone(),
                        RelatedConflictInput {
                            stages: conflicts.get(&path).map_or([None, None, None], |stages| {
                                [
                                    stages.base.clone(),
                                    stages.ours.clone(),
                                    stages.theirs.clone(),
                                ]
                            }),
                            base_entries,
                            ours: self.tree_entry(&ours_tree, &path)?,
                            theirs: self.tree_entry(&theirs_tree, &path)?,
                        },
                    );
                }
                for path in related.keys() {
                    if let Some(conflict) = conflicts.get_mut(path) {
                        conflict.related = related.clone();
                    }
                }
            }
        }

        if (status == Some(0)) != conflicts.is_empty() {
            return Err("git merge-tree status did not agree with its conflict records".into());
        }
        Ok(MergeBaseline { tree, conflicts })
    }

    pub fn tree_entry(&self, tree: &str, path: &str) -> Result<Option<TreeEntry>, String> {
        validate_path(path)?;
        checked_oid(tree)?;
        let output = self
            .command(&["ls-tree", "-z", "--full-tree", tree, "--", path])
            .env("GIT_LITERAL_PATHSPECS", "1")
            .output()
            .map_err(|e| e.to_string())?;
        if !output.status.success() {
            return Err(git_error("ls-tree", &output));
        }
        for record in nul_fields(&output.stdout)? {
            let (header, found) = split_field(record, '\t')?;
            if found == path {
                let (mode, rest) = split_field(header, ' ')?;
                let (_, oid) = split_field(rest, ' ')?;
                return tree_entry(mode, oid).map(Some);
            }
        }
        Ok(None)
    }

    pub fn overlay_tree(
        &self,
        tree: &str,
        edits: &BTreeMap<String, TreeEdit>,
    ) -> Result<String, String> {
        self.require_object(tree, "tree")?;
        if edits.is_empty() {
            return Ok(tree.to_owned());
        }
        let mut expected = BTreeMap::new();
        for (path, edit) in edits {
            validate_path(path)?;
            let entry = match edit {
                TreeEdit::Delete => {
                    if self
                        .tree_entry(tree, path)?
                        .is_some_and(|entry| entry.mode == 0o040000)
                    {
                        return Err(format!(
                            "cannot delete directory {path:?}; name its files explicitly"
                        ));
                    }
                    None
                }
                TreeEdit::Use(entry) => {
                    validate_blob_mode(entry.mode)?;
                    self.require_object(&entry.oid, "blob")?;
                    Some(entry.clone())
                }
                TreeEdit::Write { mode, bytes } => {
                    validate_blob_mode(*mode)?;
                    let oid = run_with_input(
                        self.command(&["hash-object", "-w", "--stdin"]),
                        "hash-object",
                        bytes,
                    )?;
                    Some(TreeEntry {
                        mode: *mode,
                        oid: checked_oid(oid.trim())?.to_owned(),
                    })
                }
            };
            expected.insert(path, entry);
        }

        let temp = tempfile::tempdir().map_err(|e| e.to_string())?;
        let index = temp.path().join("index");
        let git = |args: &[&str]| {
            let mut command = self.command(args);
            command.env("GIT_INDEX_FILE", &index);
            command
        };
        git_stdout("read-tree", git(&["read-tree", tree]).output())?;
        let mut input = Vec::new();
        let null_oid = "0".repeat(tree.len());
        for (path, entry) in &expected {
            if entry.is_none() {
                write!(input, "0 {null_oid}\t{path}\0").map_err(|e| e.to_string())?;
            }
        }
        for (path, entry) in &expected {
            if let Some(entry) = entry {
                write!(input, "{:o} {}\t{path}\0", entry.mode, entry.oid)
                    .map_err(|e| e.to_string())?;
            }
        }
        run_with_input(
            git(&[
                "-c",
                "core.protectHFS=true",
                "-c",
                "core.protectNTFS=true",
                "update-index",
                "-z",
                "--index-info",
            ]),
            "update-index",
            &input,
        )?;
        let result = git_stdout("write-tree", git(&["write-tree"]).output())?;
        let result = checked_oid(result.trim())?;
        for path in self.tree_diff_paths(tree, result)? {
            if !edits.contains_key(&path) {
                return Err(format!(
                    "tree overlay would also change undeclared path {path:?}"
                ));
            }
        }
        for (path, entry) in expected {
            let actual = self.tree_entry(result, path)?;
            let matches = match entry {
                Some(entry) => actual == Some(entry),
                None => actual.is_none_or(|entry| entry.mode == 0o040000),
            };
            if !matches {
                return Err(format!(
                    "tree overlay did not apply the explicit edit to {path:?}"
                ));
            }
        }
        Ok(result.to_owned())
    }

    pub fn tree_diff_paths(&self, before: &str, after: &str) -> Result<Vec<String>, String> {
        for tree in [before, after] {
            self.require_object(tree, "tree")?;
        }
        let stdout = git_stdout(
            "diff-tree",
            self.command(&[
                "diff-tree",
                "-r",
                "-t",
                "--raw",
                "-z",
                "--no-commit-id",
                "--no-renames",
                "--ignore-submodules=none",
                "--no-relative",
                before,
                after,
                "--",
            ])
            .output(),
        )?;
        let mut fields = nul_fields(stdout.as_bytes())?;
        let mut paths = BTreeSet::new();
        let mut directories = BTreeSet::new();
        while let Some(header) = fields.next() {
            let (old, rest) = split_field(header, ' ')?;
            let (new, _) = split_field(rest, ' ')?;
            let path = next_field(&mut fields)?.to_owned();
            if matches!(old, ":040000" | ":000000") && matches!(new, "040000" | "000000") {
                directories.insert(path);
            } else {
                paths.insert(path);
            }
        }
        for path in &directories {
            let prefix = format!("{path}/");
            let has_descendant = [&paths, &directories].iter().any(|set| {
                set.range(prefix.clone()..)
                    .next()
                    .is_some_and(|next| next.starts_with(&prefix))
            });
            if !has_descendant {
                paths.insert(path.clone());
            }
        }
        Ok(paths.into_iter().collect())
    }

    pub fn commit_merge_tree(
        &self,
        tree: &str,
        first_parent: &str,
        second_parent: &str,
        message: &str,
        date: &str,
    ) -> Result<String, String> {
        self.require_object(tree, "tree")?;
        if first_parent.eq_ignore_ascii_case(second_parent) {
            return Err("merge commit requires two distinct parents".into());
        }
        for parent in [first_parent, second_parent] {
            if !self.has_commit(parent)? {
                return Err(format!("not a commit object ID: {parent:?}"));
            }
        }
        self.commit_tree_with_parents(tree, &[first_parent, second_parent], message, date)
    }

    fn require_object(&self, oid: &str, kind: &str) -> Result<(), String> {
        checked_oid(oid)?;
        if self.output(&["cat-file", "-t", oid])?.trim() != kind {
            return Err(format!("not a {kind} object ID: {oid:?}"));
        }
        Ok(())
    }

    fn commit_tree_id(&self, commit: &str) -> Result<String, String> {
        let oid = self.output(&["rev-parse", "--verify", &format!("{commit}^{{tree}}")])?;
        Ok(checked_oid(oid.trim())?.to_owned())
    }
}

fn tree_entry(mode: &str, oid: &str) -> Result<TreeEntry, String> {
    Ok(TreeEntry {
        mode: u32::from_str_radix(mode, 8).map_err(|_| format!("invalid Git mode: {mode:?}"))?,
        oid: checked_oid(oid)?.to_owned(),
    })
}

fn checked_oid(oid: &str) -> Result<&str, String> {
    if matches!(oid.len(), 40 | 64) && oid.bytes().all(|b| b.is_ascii_hexdigit()) {
        Ok(oid)
    } else {
        Err(format!("invalid Git object ID: {oid:?}"))
    }
}

fn validate_path(path: &str) -> Result<(), String> {
    if path.contains(['\0', '\\'])
        || path
            .split('/')
            .any(|part| matches!(part, "" | "." | "..") || part.eq_ignore_ascii_case(".git"))
    {
        Err(format!("invalid repository-relative path: {path:?}"))
    } else {
        Ok(())
    }
}

fn validate_blob_mode(mode: u32) -> Result<(), String> {
    if matches!(mode, 0o100644 | 0o100755 | 0o120000) {
        Ok(())
    } else {
        Err(format!("unsupported overlay mode: {mode:o}"))
    }
}

fn nul_fields(bytes: &[u8]) -> Result<impl Iterator<Item = &str>, String> {
    let text = std::str::from_utf8(bytes).map_err(|_| "Git returned non-UTF-8 paths or output")?;
    if !text.is_empty() && !text.ends_with('\0') {
        return Err("expected NUL-terminated Git output".into());
    }
    Ok(text.split_terminator('\0'))
}

fn split_field(field: &str, separator: char) -> Result<(&str, &str), String> {
    field
        .split_once(separator)
        .ok_or_else(|| format!("malformed Git field: {field:?}"))
}

fn next_field<'a>(fields: &mut impl Iterator<Item = &'a str>) -> Result<&'a str, String> {
    fields.next().ok_or_else(|| "truncated Git output".into())
}

fn git_error(operation: &str, output: &Output) -> String {
    format!(
        "git {operation} ({}): {}",
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    )
}

fn git_stdout(operation: &str, output: std::io::Result<Output>) -> Result<String, String> {
    let output = output.map_err(|e| format!("git {operation}: {e}"))?;
    if !output.status.success() {
        return Err(git_error(operation, &output));
    }
    String::from_utf8(output.stdout)
        .map_err(|_| format!("git {operation} returned non-UTF-8 output"))
}

fn run_with_input(
    mut command: cairn_common::git_command::GitCommand,
    operation: &str,
    bytes: &[u8],
) -> Result<String, String> {
    let mut input = tempfile::tempfile().map_err(|e| e.to_string())?;
    input
        .write_all(bytes)
        .and_then(|_| input.rewind())
        .map_err(|e| e.to_string())?;
    git_stdout(operation, command.stdin(Stdio::from(input)).output())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Repo {
        _temp: tempfile::TempDir,
        git: StoreGit,
        empty: String,
    }

    impl Repo {
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let git = StoreGit::at(temp.path().join("repo.git"));
            git.output(&["init", "--bare", "--initial-branch=main", "--template="])
                .unwrap();
            let empty = run_with_input(git.command(&["mktree"]), "mktree", b"")
                .unwrap()
                .trim()
                .to_owned();
            Self {
                _temp: temp,
                git,
                empty,
            }
        }

        fn tree(&self, tree: &str, edits: &[(&str, TreeEdit)]) -> String {
            self.git
                .overlay_tree(
                    tree,
                    &edits
                        .iter()
                        .map(|(path, edit)| (path.to_string(), edit.clone()))
                        .collect(),
                )
                .unwrap()
        }

        fn commit(&self, tree: &str, parents: &[&str], message: &str) -> String {
            self.git
                .commit_tree_with_parents(tree, parents, message, DATE)
                .unwrap()
        }

        fn blob(&self, tree: &str, path: &str) -> String {
            self.git
                .output(&["cat-file", "blob", &format!("{tree}:{path}")])
                .unwrap()
        }
    }

    const DATE: &str = "2026-06-01T10:00:00Z";

    fn file(bytes: &str) -> TreeEdit {
        TreeEdit::Write {
            mode: 0o100644,
            bytes: bytes.as_bytes().to_vec(),
        }
    }

    #[test]
    fn baseline_preserves_clean_changes_and_orders_merge_parents() {
        let repo = Repo::new();
        let path = "odd/name\twith newline\n";
        let base_tree = repo.tree(
            &repo.empty,
            &[
                (path, file("base\n")),
                ("old", file("old")),
                ("clean", file("base")),
            ],
        );
        let base = repo.commit(&base_tree, &[], "base");
        let ours_tree = repo.tree(
            &base_tree,
            &[(path, file("ours\n")), ("fork", file("fork"))],
        );
        let ours = repo.commit(&ours_tree, &[&base], "fork");
        let theirs_tree = repo.tree(
            &base_tree,
            &[
                (path, file("theirs\n")),
                ("upstream", file("upstream")),
                ("old", TreeEdit::Delete),
                ("clean", file("changed")),
            ],
        );
        let theirs = repo.commit(&theirs_tree, &[&base], "upstream");

        let merge = repo.git.merge_baseline(&ours, &theirs).unwrap();
        assert_eq!(
            merge.conflicts.keys().collect::<Vec<_>>(),
            [&path.to_owned()]
        );
        let inputs = &merge.conflicts[path];
        assert_eq!(inputs.base, repo.git.tree_entry(&base_tree, path).unwrap());
        assert_eq!(inputs.ours, repo.git.tree_entry(&ours_tree, path).unwrap());
        assert_eq!(
            inputs.theirs,
            repo.git.tree_entry(&theirs_tree, path).unwrap()
        );
        let result = repo.tree(&merge.tree, &[(path, file("resolved\n"))]);
        assert_eq!(
            repo.git.tree_diff_paths(&merge.tree, &result).unwrap(),
            [path]
        );
        for (path, contents) in [
            (path, "resolved\n"),
            ("fork", "fork"),
            ("upstream", "upstream"),
            ("clean", "changed"),
        ] {
            assert_eq!(repo.blob(&result, path), contents);
        }
        assert_eq!(repo.git.tree_entry(&result, "old").unwrap(), None);
        let commit = repo
            .git
            .commit_merge_tree(&result, &ours, &theirs, "resolved", DATE)
            .unwrap();
        assert_eq!(
            repo.git
                .output(&["show", "-s", "--format=%T %P", &commit])
                .unwrap()
                .trim_end(),
            format!("{result} {ours} {theirs}")
        );
        assert!(repo
            .git
            .commit_merge_tree(&result, &ours, &ours, "bad", DATE)
            .is_err());
    }

    #[test]
    fn fingerprint_detects_mode_and_absence_but_not_unrelated_tip_moves() {
        let repo = Repo::new();
        let base_tree = repo.tree(&repo.empty, &[("file", file("base\n"))]);
        let base = repo.commit(&base_tree, &[], "base");
        let ours_tree = repo.tree(&base_tree, &[("file", file("ours\n"))]);
        let ours = repo.commit(&ours_tree, &[&base], "fork");
        let theirs = repo.commit(&repo.empty, &[&base], "delete");
        let original = repo.git.merge_baseline(&ours, &theirs).unwrap();
        assert_eq!(original.conflicts["file"].theirs, None);

        let later = repo.commit(
            &repo.tree(&ours_tree, &[("other", file("other"))]),
            &[&ours],
            "unrelated",
        );
        assert_eq!(
            original.conflicts,
            repo.git.merge_baseline(&later, &theirs).unwrap().conflicts
        );

        let mode = repo.tree(
            &ours_tree,
            &[(
                "file",
                TreeEdit::Write {
                    mode: 0o100755,
                    bytes: b"ours\n".to_vec(),
                },
            )],
        );
        let chmod = repo.commit(&mode, &[&ours], "chmod");
        let updated = repo.git.merge_baseline(&chmod, &theirs).unwrap();
        let before = original.conflicts["file"].ours.as_ref().unwrap();
        let after = updated.conflicts["file"].ours.as_ref().unwrap();
        assert_eq!(before.oid, after.oid);
        assert_ne!(before.mode, after.mode);
        assert_ne!(original.conflicts, updated.conflicts);
    }

    #[test]
    fn structural_conflicts_capture_renames_and_directory_inputs() {
        let repo = Repo::new();
        let base_tree = repo.tree(&repo.empty, &[("old", file("original\n"))]);
        let base = repo.commit(&base_tree, &[], "base");
        let ours_tree = repo.tree(&repo.empty, &[("new", file("original\n"))]);
        let ours = repo.commit(&ours_tree, &[&base], "rename");
        let their_tree = repo.tree(&repo.empty, &[("elsewhere", file("original\n"))]);
        let theirs = repo.commit(&their_tree, &[&base], "rename differently");
        let rename = repo.git.merge_baseline(&ours, &theirs).unwrap();
        for path in ["old", "new", "elsewhere"] {
            let related = &rename.conflicts[path].related;
            assert_eq!(
                related.keys().map(String::as_str).collect::<Vec<_>>(),
                ["elsewhere", "new", "old"]
            );
            assert_eq!(
                related["old"].base_entries,
                BTreeSet::from([repo.git.tree_entry(&base_tree, "old").unwrap()])
            );
            assert_eq!(related["new"].theirs, None);
        }

        let directory = repo.tree(&base_tree, &[("new/child", file("nested"))]);
        let theirs = repo.commit(&directory, &[&base], "directory");
        let merge = repo.git.merge_baseline(&ours, &theirs).unwrap();
        let (relocated, input) = merge.conflicts.iter().next().unwrap();
        assert!(relocated.starts_with("new~"));
        assert_eq!(input.related["new"].theirs.as_ref().unwrap().mode, 0o040000);
        let changed_directory = repo.tree(&directory, &[("new/child", file("different"))]);
        let newer = repo.commit(&changed_directory, &[&theirs], "edit within directory");
        let second_merge = repo.git.merge_baseline(&ours, &newer).unwrap();
        assert_eq!(input.ours, second_merge.conflicts[relocated].ours);
        assert_ne!(input, &second_merge.conflicts[relocated]);
        let resolved = repo.tree(&merge.tree, &[(relocated, TreeEdit::Delete)]);
        assert_eq!(repo.blob(&resolved, "new/child"), "nested");
    }

    #[test]
    fn recursive_merge_uses_both_criss_cross_bases() {
        let repo = Repo::new();
        let base_tree = repo.tree(&repo.empty, &[("a", file("0")), ("b", file("0"))]);
        let base = repo.commit(&base_tree, &[], "root");
        let a_tree = repo.tree(&base_tree, &[("a", file("1"))]);
        let b_tree = repo.tree(&base_tree, &[("b", file("1"))]);
        let a = repo.commit(&a_tree, &[&base], "a changed");
        let b = repo.commit(&b_tree, &[&base], "b changed");
        let both = repo.tree(&a_tree, &[("b", file("1"))]);
        let left_merge = repo.commit(&both, &[&a, &b], "left merge");
        let right_merge = repo.commit(&both, &[&b, &a], "right merge");
        let left = repo.commit(&a_tree, &[&left_merge], "revert b");
        let right = repo.commit(&b_tree, &[&right_merge], "revert a");
        let merge = repo.git.merge_baseline(&left, &right).unwrap();
        assert!(merge.conflicts.is_empty());
        assert_eq!(merge.tree, base_tree);
    }

    #[test]
    fn tree_diff_refuses_non_utf8_paths_instead_of_replacing_bytes() {
        let repo = Repo::new();
        let tree = repo.tree(&repo.empty, &[("file", file("blob"))]);
        let blob = repo.git.tree_entry(&tree, "file").unwrap().unwrap().oid;
        let mut record = format!("100644 blob {blob}\tbad").into_bytes();
        record.extend([0xff, 0]);
        let unrepresentable =
            run_with_input(repo.git.command(&["mktree", "-z"]), "mktree", &record).unwrap();
        let error = repo
            .git
            .tree_diff_paths(&repo.empty, unrepresentable.trim())
            .unwrap_err();
        assert!(error.contains("non-UTF-8"), "{error}");
    }

    #[test]
    fn overlay_checks_modes_exact_paths_and_implicit_directory_replacements() {
        let repo = Repo::new();
        let tree = repo.tree(
            &repo.empty,
            &[
                ("dir/child", file("child")),
                ("dir2", file("sibling")),
                ("[x]", file("literal")),
                ("x", file("not literal")),
            ],
        );
        assert_eq!(repo.blob(&tree, "[x]"), "literal");
        let literal = repo.git.tree_entry(&tree, "[x]").unwrap().unwrap();
        assert_ne!(literal, repo.git.tree_entry(&tree, "x").unwrap().unwrap());
        assert_eq!(repo.git.tree_entry(&tree, "missing").unwrap(), None);
        assert!(repo.git.tree_entry(&tree, "dir/../x").is_err());

        for (path, edit) in [
            ("dir", file("would replace child")),
            ("dir/child/grandchild", file("would replace parent")),
            ("dir", TreeEdit::Delete),
            ("../outside", file("invalid path")),
            (
                "bad",
                TreeEdit::Write {
                    mode: 0o040000,
                    bytes: vec![],
                },
            ),
            (
                "bad",
                TreeEdit::Use(TreeEntry {
                    mode: literal.mode,
                    oid: tree.clone(),
                }),
            ),
        ] {
            assert!(
                repo.git
                    .overlay_tree(&tree, &BTreeMap::from([(path.to_owned(), edit)]))
                    .is_err(),
                "{path}"
            );
        }

        let result = repo.tree(
            &tree,
            &[
                ("dir/child", TreeEdit::Delete),
                (
                    "dir",
                    TreeEdit::Use(TreeEntry {
                        mode: 0o100755,
                        ..literal
                    }),
                ),
                (
                    "bytes",
                    TreeEdit::Write {
                        mode: 0o100644,
                        bytes: vec![0, 255, 10],
                    },
                ),
            ],
        );
        assert_eq!(
            repo.git.tree_diff_paths(&tree, &result).unwrap(),
            ["bytes", "dir", "dir/child"]
        );
        assert_eq!(repo.blob(&result, "dir"), "literal");
        assert_eq!(
            repo.git.tree_entry(&result, "dir").unwrap().unwrap().mode,
            0o100755
        );
        assert_eq!(
            repo.git
                .command(&["cat-file", "blob", &format!("{result}:bytes")])
                .output()
                .unwrap()
                .stdout,
            vec![0, 255, 10]
        );
        assert!(!repo._temp.path().join("repo.git/index").exists());
    }
}
