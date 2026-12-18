use std::io::Write;
use std::path::Path;
use std::process::Stdio;

pub type ExecutionPack = (Vec<u8>, Vec<u8>);

pub fn build_reachable_pack(git_dir: &Path, tip: &str) -> Result<ExecutionPack, String> {
    let rev_list = run_git(git_dir, &["rev-list", "--objects", tip])?;
    build_pack_from_rev_list(git_dir, &rev_list)?
        .ok_or_else(|| format!("reachable pack for {tip} unexpectedly contained no objects"))
}

// WHY: Git can finalize a named pack with a hard link, which cannot cross filesystems.
pub(crate) fn pack_scratch_dir(repository: &Path) -> Result<tempfile::TempDir, String> {
    let common_dir = run_git(repository, &["rev-parse", "--git-common-dir"])?;
    let common_dir = Path::new(common_dir.trim());
    let common_dir = if common_dir.is_absolute() {
        common_dir.to_path_buf()
    } else {
        repository.join(common_dir)
    };
    tempfile::Builder::new()
        .prefix(".cairn-pack-")
        .tempdir_in(&common_dir)
        .map_err(|e| format!("creating same-filesystem pack scratch dir: {e}"))
}

pub fn build_reachable_range_pack(
    git_dir: &Path,
    tip: &str,
    base: &str,
) -> Result<ExecutionPack, String> {
    let rev_list = run_git(git_dir, &["rev-list", "--objects", tip, "--not", base])?;
    build_pack_from_rev_list(git_dir, &rev_list)?
        .ok_or_else(|| format!("reachable range {base}..{tip} unexpectedly contained no objects"))
}

pub fn build_execution_pack(
    git_dir: &Path,
    tips: &[&str],
    exclude: &[&str],
) -> Result<Option<ExecutionPack>, String> {
    if tips.is_empty() {
        return Ok(None);
    }
    let mut args = vec!["rev-list", "--objects"];
    args.extend_from_slice(tips);
    args.push("--not");
    args.extend_from_slice(exclude);
    let rev_list = run_git(git_dir, &args)?;

    build_pack_from_rev_list(git_dir, &rev_list)
}

fn build_pack_from_rev_list(
    git_dir: &Path,
    rev_list: &str,
) -> Result<Option<ExecutionPack>, String> {
    let mut oids = String::new();
    for line in rev_list.lines() {
        if let Some(oid) = line.split_whitespace().next() {
            oids.push_str(oid);
            oids.push('\n');
        }
    }

    if oids.is_empty() {
        return Ok(None);
    }

    let scratch = pack_scratch_dir(git_dir)?;
    let base = scratch.path().join("range");
    let hash = pack_objects(git_dir, &base, &oids)?;

    let pack_path = scratch.path().join(format!("range-{hash}.pack"));
    let idx_path = scratch.path().join(format!("range-{hash}.idx"));
    let pack = std::fs::read(&pack_path)
        .map_err(|e| format!("reading packfile {}: {e}", pack_path.display()))?;
    let idx = std::fs::read(&idx_path)
        .map_err(|e| format!("reading pack index {}: {e}", idx_path.display()))?;

    Ok(Some((pack, idx)))
}

fn pack_objects(git_dir: &Path, base: &Path, oids: &str) -> Result<String, String> {
    let mut child = cairn_common::spawn::command("git")
        .current_dir(git_dir)
        .arg("pack-objects")
        .arg("--quiet")
        .arg(base)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawning git pack-objects: {e}"))?;

    // WHY: Git needs stdin EOF before it finishes. Synchronous input is safe from stdout backpressure because named-pack output is only the hash.
    child
        .stdin
        .take()
        .ok_or_else(|| "git pack-objects stdin unavailable".to_string())?
        .write_all(oids.as_bytes())
        .map_err(|e| format!("writing oids to git pack-objects: {e}"))?;

    let output = child
        .wait_with_output()
        .map_err(|e| format!("waiting for git pack-objects: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "git pack-objects failed: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn run_git(git_dir: &Path, args: &[&str]) -> Result<String, String> {
    let output = cairn_common::spawn::command("git")
        .current_dir(git_dir)
        .args(args)
        .output()
        .map_err(|e| format!("spawning git {args:?}: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[cfg(any(test, feature = "test-utils"))]
pub fn pack_index_oids(idx: &[u8]) -> std::collections::BTreeSet<String> {
    let index = gix_pack::index::File::from_data(
        idx.to_vec(),
        std::path::PathBuf::from("<memory>.idx"),
        gix_hash::Kind::Sha1,
    )
    .expect("valid pack index");
    index.iter().map(|e| e.oid.to_hex().to_string()).collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::path::Path;

    use super::*;
    use crate::testutil::{commit_all, git, init_repo, write_file};

    fn assert_named_pack_uses_common_directory(
        repository: &Path,
        common_directory: &Path,
        tip: &str,
    ) {
        let scratch = pack_scratch_dir(repository).unwrap();
        assert_eq!(
            scratch.path().parent().unwrap().canonicalize().unwrap(),
            common_directory.canonicalize().unwrap()
        );

        let (pack, index) = build_reachable_pack(repository, tip).unwrap();
        assert!(!pack.is_empty());
        assert!(!index.is_empty());
    }

    #[test]
    fn named_pack_scratch_uses_common_directory_for_all_repository_forms() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        init_repo(&repo);
        write_file(&repo, "base.txt", b"base");
        let tip = commit_all(&repo, "base");

        assert_named_pack_uses_common_directory(&repo, &repo.join(".git"), &tip);

        let linked = dir.path().join("linked");
        let linked_arg = linked.to_string_lossy();
        git(
            &repo,
            &["worktree", "add", "-q", "-b", "linked", &linked_arg],
        );
        assert_named_pack_uses_common_directory(&linked, &repo.join(".git"), &tip);

        let bare = dir.path().join("bare.git");
        let bare_arg = bare.to_string_lossy();
        git(
            dir.path(),
            &["clone", "-q", "--bare", &repo.to_string_lossy(), &bare_arg],
        );
        assert_named_pack_uses_common_directory(&bare, &bare, &tip);
    }

    fn range_oids(repo: &Path, tip: &str, anchor: &str, default_ref: &str) -> BTreeSet<String> {
        run_git(
            repo,
            &["rev-list", "--objects", tip, "--not", anchor, default_ref],
        )
        .unwrap()
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .map(|s| s.to_string())
        .collect()
    }

    #[test]
    fn captures_exactly_the_range_objects() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        init_repo(repo);
        write_file(repo, "a.txt", b"A");
        write_file(repo, "b.txt", b"B");
        let anchor = commit_all(repo, "base");

        git(repo, &["checkout", "-q", "-b", "work"]);
        write_file(repo, "a.txt", b"A2");
        commit_all(repo, "work 1");
        write_file(repo, "c.txt", b"C");
        let tip = commit_all(repo, "work 2");

        let (pack, idx) = build_execution_pack(repo, &[tip.as_str()], &[anchor.as_str(), "main"])
            .unwrap()
            .unwrap();
        assert!(!pack.is_empty());

        let expected = range_oids(repo, &tip, &anchor, "main");
        assert!(!expected.is_empty());
        assert_eq!(pack_index_oids(&idx), expected);
    }

    #[test]
    fn captures_integration_and_child_commits_in_a_chain() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        init_repo(repo);
        write_file(repo, "a.txt", b"A");
        let anchor = commit_all(repo, "base");

        git(repo, &["checkout", "-q", "-b", "integration"]);
        write_file(repo, "i.txt", b"I");
        let integration = commit_all(repo, "integration 1");

        git(repo, &["checkout", "-q", "-b", "child"]);
        write_file(repo, "ch.txt", b"CH");
        let tip = commit_all(repo, "child 1");

        let (_pack, idx) = build_execution_pack(repo, &[tip.as_str()], &[anchor.as_str(), "main"])
            .unwrap()
            .unwrap();
        let oids = pack_index_oids(&idx);
        assert!(oids.contains(&integration));
        assert!(oids.contains(&tip));
    }

    #[test]
    fn empty_range_returns_none_when_tip_is_anchor() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        init_repo(repo);
        write_file(repo, "a.txt", b"A");
        let anchor = commit_all(repo, "base");
        assert!(
            build_execution_pack(repo, &[anchor.as_str()], &[anchor.as_str(), "main"])
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn empty_range_returns_none_when_merged_into_default() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        init_repo(repo);
        write_file(repo, "a.txt", b"A");
        let anchor = commit_all(repo, "base");

        git(repo, &["checkout", "-q", "-b", "work"]);
        write_file(repo, "a.txt", b"A2");
        let tip = commit_all(repo, "work");
        git(repo, &["branch", "-f", "main", &tip]);
        assert!(
            build_execution_pack(repo, &[tip.as_str()], &[anchor.as_str(), "main"])
                .unwrap()
                .is_none()
        );
    }
}
