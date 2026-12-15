//! Textual screening: which approved heads combine onto the exact base, and
//! the candidate commit chain they combine into.
//!
//! Each head is first merged against the base alone. A textual conflict there
//! is the head's own (it needs a rebase, not a culprit search) and removes it
//! from the batch. A head clean against the base is then merged onto the
//! accumulating candidate with its own fork point as the explicit merge base;
//! a conflict there is with an earlier member, so the head is deferred to a
//! later batch with its place kept, and the remaining heads still fill the
//! slot. A git failure that is not a complete conflict record is
//! infrastructure, never a conflict.
//!
//! The candidate is one commit per included member on a linear chain from the
//! base, written with a fixed identity and timestamp, so the same base, heads
//! and identity always produce the same commit ids. Screening writes objects
//! and moves no ref; landing-time identifier binding and regeneration run on
//! this chain before it is sealed.

use std::path::Path;
use std::process::{Command, Output};
use std::time::Duration;

const GIT_TIMEOUT: Duration = Duration::from_secs(60);

/// A head to screen, in admission order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScreenMember {
    pub entry_id: String,
    pub head_sha: String,
}

/// The author and committer every candidate commit carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CandidateIdentity {
    pub name: String,
    pub email: String,
    /// Seconds since the epoch, UTC.
    pub timestamp: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemberScreen {
    /// Combined; `commit` is the candidate chain's commit for this member.
    Included { entry_id: String, commit: String },
    /// Conflicts with the base itself.
    BaseConflict {
        entry_id: String,
        paths: Vec<String>,
    },
    /// Clean on the base but conflicts with an earlier member.
    Deferred {
        entry_id: String,
        paths: Vec<String>,
    },
    /// Git could not answer for this head.
    Infrastructure { entry_id: String, reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextualCandidate {
    pub base: String,
    /// The chain's last commit; the base when nothing was included.
    pub tip: String,
    pub tree: String,
    pub members: Vec<MemberScreen>,
}

impl TextualCandidate {
    pub fn included(&self) -> impl Iterator<Item = &str> {
        self.members.iter().filter_map(|member| match member {
            MemberScreen::Included { entry_id, .. } => Some(entry_id.as_str()),
            _ => None,
        })
    }
}

enum Merge {
    Clean(String),
    Conflict(Vec<String>),
}

fn git(git_dir: &Path) -> Command {
    let mut command = cairn_platform::env::git();
    command.arg("--git-dir").arg(git_dir);
    command
}

fn run(command: &mut Command, what: &str) -> Result<Output, String> {
    cairn_platform::process::bounded_command_output(command, GIT_TIMEOUT, what)
}

fn stdout_line(output: &Output, what: &str) -> Result<String, String> {
    if !output.status.success() {
        return Err(format!(
            "{what} failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    let line = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if line.is_empty() {
        return Err(format!("{what} printed nothing"));
    }
    Ok(line)
}

fn tree_of(git_dir: &Path, commit: &str) -> Result<String, String> {
    let rev = format!("{commit}^{{tree}}");
    let output = run(
        git(git_dir).args(["rev-parse", "--verify", &rev]),
        "tree lookup",
    )?;
    stdout_line(&output, "tree lookup")
}

fn merge_base(git_dir: &Path, a: &str, b: &str) -> Result<String, String> {
    let output = run(git(git_dir).args(["merge-base", a, b]), "merge-base")?;
    stdout_line(&output, "merge-base").map_err(|_| format!("{b} shares no history with {a}"))
}

fn merge_tree(
    git_dir: &Path,
    base: Option<&str>,
    ours: &str,
    theirs: &str,
) -> Result<Merge, String> {
    let mut command = git(git_dir);
    command.args(["merge-tree", "--write-tree", "--name-only", "-z"]);
    if let Some(base) = base {
        command.arg(format!("--merge-base={base}"));
    }
    command.args([ours, theirs]);
    let output = run(&mut command, "merge-tree")?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    match output.status.code() {
        Some(0) => {
            let tree = stdout.split('\0').next().unwrap_or_default().trim();
            if matches!(tree.len(), 40 | 64) && tree.bytes().all(|b| b.is_ascii_hexdigit()) {
                Ok(Merge::Clean(tree.to_string()))
            } else {
                Err("merge-tree reported success without a tree".into())
            }
        }
        Some(1) => crate::merge_requests::helpers::merge_tree_conflict_paths(&stdout)
            .map(Merge::Conflict)
            .ok_or_else(|| "merge-tree returned no usable conflict record".into()),
        _ => Err(format!(
            "merge-tree failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )),
    }
}

fn commit_tree(
    git_dir: &Path,
    tree: &str,
    parent: &str,
    message: &str,
    identity: &CandidateIdentity,
) -> Result<String, String> {
    let date = format!("@{} +0000", identity.timestamp);
    let mut command = git(git_dir);
    command
        .args(["commit-tree", tree, "-p", parent, "-m", message])
        .env("GIT_AUTHOR_NAME", &identity.name)
        .env("GIT_AUTHOR_EMAIL", &identity.email)
        .env("GIT_AUTHOR_DATE", &date)
        .env("GIT_COMMITTER_NAME", &identity.name)
        .env("GIT_COMMITTER_EMAIL", &identity.email)
        .env("GIT_COMMITTER_DATE", &date);
    let output = run(&mut command, "commit-tree")?;
    stdout_line(&output, "commit-tree")
}

fn screen_member(
    git_dir: &Path,
    base: &str,
    tip: &str,
    member: &ScreenMember,
    identity: &CandidateIdentity,
) -> Result<MemberScreen, String> {
    let entry_id = member.entry_id.clone();
    let fork = merge_base(git_dir, base, &member.head_sha)?;
    let on_base = match merge_tree(git_dir, Some(&fork), base, &member.head_sha)? {
        Merge::Conflict(paths) => return Ok(MemberScreen::BaseConflict { entry_id, paths }),
        Merge::Clean(tree) => tree,
    };
    let tree = if tip == base {
        on_base
    } else {
        match merge_tree(git_dir, Some(&fork), tip, &member.head_sha)? {
            Merge::Conflict(paths) => return Ok(MemberScreen::Deferred { entry_id, paths }),
            Merge::Clean(tree) => tree,
        }
    };
    let message = format!(
        "merge queue member {}\n\nhead {}\n",
        member.entry_id, member.head_sha
    );
    let commit = commit_tree(git_dir, &tree, tip, &message, identity)?;
    Ok(MemberScreen::Included { entry_id, commit })
}

/// Screen `members` onto `base` in order. Fails only when the base itself
/// cannot be read; a head git cannot answer for is reported per member.
pub fn screen(
    git_dir: &Path,
    base: &str,
    members: &[ScreenMember],
    identity: &CandidateIdentity,
) -> Result<TextualCandidate, String> {
    let mut tip = base.to_string();
    let mut tree = tree_of(git_dir, base)?;
    let mut screened = Vec::with_capacity(members.len());
    for member in members {
        let outcome =
            screen_member(git_dir, base, &tip, member, identity).unwrap_or_else(|reason| {
                MemberScreen::Infrastructure {
                    entry_id: member.entry_id.clone(),
                    reason,
                }
            });
        if let MemberScreen::Included { commit, .. } = &outcome {
            tree = tree_of(git_dir, commit)?;
            tip = commit.clone();
        }
        screened.push(outcome);
    }
    Ok(TextualCandidate {
        base: base.to_string(),
        tip,
        tree,
        members: screened,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Repo {
        _dir: tempfile::TempDir,
        work: std::path::PathBuf,
    }

    impl Repo {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let work = dir.path().to_path_buf();
            let repo = Self { _dir: dir, work };
            repo.git(&["init", "-q", "-b", "main"]);
            repo
        }

        fn git(&self, args: &[&str]) -> String {
            let output = cairn_platform::env::git()
                .current_dir(&self.work)
                .args([
                    "-c",
                    "user.name=t",
                    "-c",
                    "user.email=t@t",
                    "-c",
                    "commit.gpgsign=false",
                ])
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        }

        fn commit(&self, file: &str, content: &str) -> String {
            std::fs::write(self.work.join(file), content).unwrap();
            self.git(&["add", file]);
            self.git(&["commit", "-q", "-m", file]);
            self.git(&["rev-parse", "HEAD"])
        }

        fn branch_from(&self, at: &str, name: &str) {
            self.git(&["checkout", "-q", "-b", name, at]);
        }

        fn show(&self, rev: &str, file: &str) -> String {
            self.git(&["show", &format!("{rev}:{file}")])
        }

        fn git_dir(&self) -> std::path::PathBuf {
            self.work.join(".git")
        }
    }

    fn member(entry_id: &str, head_sha: &str) -> ScreenMember {
        ScreenMember {
            entry_id: entry_id.into(),
            head_sha: head_sha.into(),
        }
    }

    #[test]
    fn screening_separates_base_conflicts_peer_conflicts_and_infrastructure() {
        let repo = Repo::new();
        let fork = repo.commit("a.txt", "1\n2\n3\n4\n5\n");
        repo.commit("b.txt", "base\n");
        let base = repo.commit("b.txt", "base advanced\n");

        repo.branch_from(&base, "x");
        let x = repo.commit("a.txt", "one\n2\n3\n4\n5\n");
        repo.branch_from(&base, "y");
        let y = repo.commit("a.txt", "1\n2\n3\n4\nfive\n");
        repo.branch_from(&base, "z");
        let z = repo.commit("a.txt", "uno\n2\n3\n4\n5\n");
        // Forked before the base advanced, and edits what the base edited.
        repo.branch_from(&fork, "w");
        let w = repo.commit("b.txt", "stale edit\n");

        let members = [
            member("x", &x),
            member("w", &w),
            member("z", &z),
            member("missing", "0123456789012345678901234567890123456789"),
            member("y", &y),
        ];
        let identity = CandidateIdentity {
            name: "Cairn merge queue".into(),
            email: "queue@cairn.invalid".into(),
            timestamp: 1_765_000_000,
        };
        let candidate = screen(&repo.git_dir(), &base, &members, &identity).unwrap();
        assert_eq!(candidate.included().collect::<Vec<_>>(), ["x", "y"]);
        assert!(matches!(
            &candidate.members[1],
            MemberScreen::BaseConflict { paths, .. } if paths == &["b.txt"]
        ));
        assert!(matches!(
            &candidate.members[2],
            MemberScreen::Deferred { paths, .. } if paths == &["a.txt"]
        ));
        assert!(matches!(
            &candidate.members[3],
            MemberScreen::Infrastructure { .. }
        ));
        assert_eq!(repo.show(&candidate.tip, "a.txt"), "one\n2\n3\n4\nfive");
        assert_eq!(repo.show(&candidate.tip, "b.txt"), "base advanced");
        assert_eq!(
            repo.git(&["rev-parse", &format!("{}~2", candidate.tip)]),
            base
        );

        let again = screen(&repo.git_dir(), &base, &members, &identity).unwrap();
        assert_eq!(again, candidate, "screening is deterministic");
    }
}
