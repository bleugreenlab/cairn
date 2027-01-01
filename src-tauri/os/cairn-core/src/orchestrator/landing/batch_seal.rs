use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use cairn_core_base::jj::{self, MergeTree, StoreGit, TreeEdit, TreeEntry};
use cairn_core_base::merge_batches::SealedMember;
use cairn_core_base::project_source_context::ProjectSourceContext;
use cairn_core_base::storage::LocalDb;

use super::request_branch::{project_store, sealing};
use super::{landing_settings_at, MergeRules, RegenerateRules};
use crate::orchestrator::base_advance::regenerate::{self, StalePath};
use crate::orchestrator::Orchestrator;

pub const MEMBER_TRAILER: &str = "Cairn-Batch-Member:";

#[derive(Default)]
pub struct SealRules {
    merge: MergeRules,
    regenerate: RegenerateRules,
}

impl SealRules {
    pub(super) fn at(
        config: &ProjectSourceContext,
        jj: &jj::JjEnv,
        store: &Path,
        revision: &str,
    ) -> Self {
        let settings = landing_settings_at(&config.source(), jj, store, revision);
        Self {
            merge: MergeRules::from_settings(&settings),
            regenerate: RegenerateRules::from_settings(&settings),
        }
    }

    pub fn regenerates(&self, path: &str) -> bool {
        self.regenerate.covers(path)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Squash {
    Clean { tree: String, stale: Vec<StalePath> },
    Conflicted { paths: Vec<String> },
}

pub fn squash_onto(
    git: &StoreGit,
    rules: &SealRules,
    onto: &str,
    head: &str,
) -> Result<Squash, String> {
    let merged = git.merge_baseline(onto, head)?;
    let mut edits = BTreeMap::new();
    let (mut stale, mut paths) = (Vec::new(), Vec::new());
    for (path, sides) in &merged.conflicts {
        if rules.regenerates(path) {
            stale.push(StalePath {
                path: path.clone(),
                blob: sides.theirs.as_ref().map(|entry| entry.oid.clone()),
            });
            edits.insert(
                path.clone(),
                sides.theirs.clone().map_or(TreeEdit::Delete, TreeEdit::Use),
            );
            continue;
        }
        let settled = match (&sides.base, &sides.ours, &sides.theirs) {
            (Some(base), Some(ours), Some(theirs)) if ours.mode == theirs.mode => {
                let text = |entry: &TreeEntry| git.output(&["cat-file", "blob", &entry.oid]);
                match rules.merge.kind_for(path) {
                    Some(_) => rules
                        .merge
                        .proven_merge(path, &text(base)?, &text(theirs)?, &text(ours)?)
                        .map(|content| TreeEdit::Write {
                            mode: theirs.mode,
                            bytes: content.into_bytes(),
                        }),
                    None => None,
                }
            }
            _ => None,
        };
        match settled {
            Some(edit) => {
                edits.insert(path.clone(), edit);
            }
            None => paths.push(path.clone()),
        }
    }
    if !paths.is_empty() {
        return Ok(Squash::Conflicted { paths });
    }
    Ok(Squash::Clean {
        tree: git.overlay_tree(&merged.tree, &edits)?,
        stale,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Residue {
    Gone,
    Present { without: String },
    Entangled { paths: Vec<String> },
}

pub fn residue(
    git: &StoreGit,
    sealed: &str,
    head: &str,
    fork: Option<&str>,
) -> Result<Residue, String> {
    let standing = tree_of(git, head)?;
    match git.merge_tree(sealed, head, &format!("{sealed}^"))? {
        MergeTree::Clean { tree: without } if without == standing => Ok(Residue::Gone),
        MergeTree::Clean { tree: without } => Ok(Residue::Present { without }),
        MergeTree::Conflicted { tree, paths } => {
            let gone = match fork {
                Some(fork) => {
                    let fork = tree_of(git, fork)?;
                    conflicts_hold_nothing(git, &tree, &paths, &standing, &fork)?
                }
                None => false,
            };
            Ok(if gone {
                Residue::Gone
            } else {
                Residue::Entangled { paths }
            })
        }
    }
}

// WHY: the base can rewrite the lines a removed change had touched, and the removal then conflicts
// although nothing of the change is left. A file that equals the batch's base holds nothing from the
// batch. A revert's message proves nothing, because a later commit can bring the change back.
fn conflicts_hold_nothing(
    git: &StoreGit,
    merged: &str,
    paths: &[String],
    standing: &str,
    fork: &str,
) -> Result<bool, String> {
    let mut kept = BTreeMap::new();
    for path in paths {
        let entry = git.tree_entry(standing, path)?;
        if entry != git.tree_entry(fork, path)? {
            return Ok(false);
        }
        kept.insert(path.clone(), entry.map_or(TreeEdit::Delete, TreeEdit::Use));
    }
    Ok(git.overlay_tree(merged, &kept)? == standing)
}

fn tree_of(git: &StoreGit, revision: &str) -> Result<String, String> {
    git.output(&["rev-parse", "--verify", &format!("{revision}^{{tree}}")])
        .map(|tree| tree.trim().to_owned())
}

#[derive(Debug, Clone)]
pub struct SealCandidate {
    pub member_id: String,
    pub head: String,
    pub title: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseConflict {
    pub member_id: String,
    pub base: String,
    pub paths: Vec<String>,
}

#[derive(Debug, Default)]
pub struct SealedBranch {
    pub base: String,
    pub head: String,
    pub sealed: Vec<SealedMember>,
    pub conflicts: Vec<BaseConflict>,
    pub deferred: Vec<String>,
    pub regenerations: Vec<i64>,
}

fn stack(
    git: &StoreGit,
    rules: &SealRules,
    base: &str,
    candidates: &[SealCandidate],
    date: &str,
) -> Result<(SealedBranch, Vec<StalePath>), String> {
    let mut branch = SealedBranch {
        base: base.to_owned(),
        head: base.to_owned(),
        ..SealedBranch::default()
    };
    let mut taken: BTreeMap<String, StalePath> = BTreeMap::new();
    for candidate in candidates {
        let onto_base = squash_onto(git, rules, base, &candidate.head)?;
        let squash = match onto_base {
            Squash::Conflicted { paths } => {
                branch.conflicts.push(BaseConflict {
                    member_id: candidate.member_id.clone(),
                    base: base.to_owned(),
                    paths,
                });
                continue;
            }
            clean if branch.head == base => clean,
            _ => squash_onto(git, rules, &branch.head, &candidate.head)?,
        };
        let Squash::Clean { tree, stale } = squash else {
            branch.deferred.push(candidate.member_id.clone());
            continue;
        };
        let message = format!(
            "{}\n\n{MEMBER_TRAILER} {}",
            candidate.title.trim(),
            candidate.member_id
        );
        branch.head = git.commit_tree(&tree, &branch.head, &message, date)?;
        branch.sealed.push(SealedMember {
            member_id: candidate.member_id.clone(),
            head: candidate.head.clone(),
            commit: branch.head.clone(),
        });
        taken.extend(stale.into_iter().map(|stale| (stale.path.clone(), stale)));
    }
    Ok((branch, taken.into_values().collect()))
}

fn now_date() -> String {
    format!("{} +0000", chrono::Utc::now().timestamp())
}

pub(super) fn base_tip(jj: &jj::JjEnv, store: &Path, target: &str) -> Result<String, String> {
    jj::default_base_commit(jj, store, target)?
        .ok_or_else(|| format!("the store has no `{target}`"))
}

pub async fn seal_batch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    target: &str,
    candidates: &[SealCandidate],
) -> Result<SealedBranch, String> {
    let (db, store_path) = project_store(orch, project_id).await?;
    let config = ProjectSourceContext::load_in(&db, &orch.config_dir, project_id).await?;
    let (mut sealed, stale, rules) = sealing(
        orch,
        project_id,
        branch,
        "seal a merge batch",
        |jj, store| {
            let base = base_tip(jj, store, target)?;
            let rules = SealRules::at(&config, jj, store, &base);
            let git = StoreGit::of(store)?;
            let (sealed, stale) = stack(&git, &rules, &base, candidates, &now_date())?;
            if !sealed.sealed.is_empty() {
                point_branch_at(jj, store, branch, &sealed.head)?;
            }
            Ok((sealed, stale, rules))
        },
    )
    .await?;
    if !sealed.sealed.is_empty() && !stale.is_empty() {
        let grouped = rules
            .regenerate
            .group(stale.iter().map(|taken| taken.path.as_str()))
            .ok_or_else(|| "the seal took a path no regeneration rule covers".to_owned())?;
        let grouped: Vec<_> = grouped
            .into_iter()
            .map(|(rule, paths)| {
                let taken = stale
                    .iter()
                    .filter(|taken| paths.contains(&taken.path))
                    .cloned()
                    .collect();
                (rule, taken)
            })
            .collect();
        sealed.regenerations = regenerate::record_install(
            &db,
            project_id,
            &store_path,
            branch,
            &grouped,
            &sealed.head,
            &sealed.base,
        )
        .await?;
    }
    Ok(sealed)
}

pub fn dispatch_regenerations(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    project_id: &str,
    ids: &[i64],
) {
    if !ids.is_empty() {
        regenerate::dispatch(orch, db, project_id, ids);
    }
}

fn point_branch_at(jj: &jj::JjEnv, store: &Path, branch: &str, commit: &str) -> Result<(), String> {
    match jj::bookmark_commit_checked(jj, store, branch)? {
        Some(current) if current == commit => {}
        Some(current) => {
            jj::install_default_landing(store, &[(branch, current.as_str(), commit)])?;
        }
        None => jj::create_bookmark_at_commit(store, branch, commit)?,
    }
    jj::export_git_verified(jj, store, true, "move a merge batch", &[(branch, commit)])
}

pub async fn append_tree(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    expected_head: &str,
    tree: &str,
    message: &str,
) -> Result<String, String> {
    sealing(
        orch,
        project_id,
        branch,
        "remove a change from a merge batch",
        |jj, store| {
            let current = jj::bookmark_commit_checked(jj, store, branch)?;
            if current.as_deref() != Some(expected_head) {
                return Err(format!(
                    "`{branch}` is at {current:?}, not the expected {expected_head}"
                ));
            }
            let commit =
                StoreGit::of(store)?.commit_tree(tree, expected_head, message, &now_date())?;
            point_branch_at(jj, store, branch, &commit)?;
            Ok(commit)
        },
    )
    .await
}

pub async fn base_conflicts(
    orch: &Orchestrator,
    project_id: &str,
    target: &str,
    heads: Vec<(String, String)>,
) -> Result<Vec<BaseConflict>, String> {
    let (db, store) = project_store(orch, project_id).await?;
    let config = ProjectSourceContext::load_in(&db, &orch.config_dir, project_id).await?;
    let jj = jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let target = target.to_owned();
    tokio::task::spawn_blocking(move || {
        let _lease = jj::StoreObjectLease::for_store(&store)?;
        let base = base_tip(&jj, &store, &target)?;
        let rules = SealRules::at(&config, &jj, &store, &base);
        let git = StoreGit::of(&store)?;
        let mut conflicts = Vec::new();
        for (member_id, head) in heads {
            if let Squash::Conflicted { paths } = squash_onto(&git, &rules, &base, &head)? {
                conflicts.push(BaseConflict {
                    member_id,
                    base: base.clone(),
                    paths,
                });
            }
        }
        Ok(conflicts)
    })
    .await
    .map_err(|error| format!("reading conflicts with the base failed: {error}"))?
}

pub async fn residues(
    orch: &Orchestrator,
    project_id: &str,
    head: &str,
    fork: Option<String>,
    sealed: Vec<(String, String)>,
) -> Result<Vec<(String, Residue)>, String> {
    let (_, store) = project_store(orch, project_id).await?;
    let head = head.to_owned();
    tokio::task::spawn_blocking(move || {
        let _lease = jj::StoreObjectLease::for_store(&store)?;
        let git = StoreGit::of(&store)?;
        sealed
            .into_iter()
            .map(|(member_id, commit)| {
                let residue = residue(&git, &commit, &head, fork.as_deref())?;
                Ok((member_id, residue))
            })
            .collect()
    })
    .await
    .map_err(|error| format!("reading what a batch still holds failed: {error}"))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::project_settings::{landing_from, parse_project_settings};

    const DATE: &str = "1700000000 +0000";

    struct Repo {
        _dir: tempfile::TempDir,
        git: StoreGit,
        empty: String,
    }

    impl Repo {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let made = cairn_platform::env::git()
                .args(["init", "-q", "--bare", "-b", "main"])
                .arg(dir.path())
                .status()
                .unwrap();
            assert!(made.success());
            let git = StoreGit::at(dir.path());
            let empty = git
                .output(&["hash-object", "-w", "-t", "tree", "/dev/null"])
                .unwrap()
                .trim()
                .to_owned();
            Self {
                _dir: dir,
                git,
                empty,
            }
        }

        fn root(&self, files: &[(&str, &str)]) -> String {
            let tree = self.edit(&self.empty, files);
            self.git
                .output(&[
                    "-c",
                    "user.name=t",
                    "-c",
                    "user.email=t@t",
                    "commit-tree",
                    &tree,
                    "-m",
                    "root",
                ])
                .unwrap()
                .trim()
                .to_owned()
        }

        fn edit(&self, tree: &str, files: &[(&str, &str)]) -> String {
            let edits = files
                .iter()
                .map(|(path, text)| {
                    let edit = TreeEdit::Write {
                        mode: 0o100644,
                        bytes: text.as_bytes().to_vec(),
                    };
                    (path.to_string(), edit)
                })
                .collect();
            self.git.overlay_tree(tree, &edits).unwrap()
        }

        fn on(&self, parent: &str, files: &[(&str, &str)], message: &str) -> String {
            let tree = self.edit(&self.tree(parent), files);
            self.git.commit_tree(&tree, parent, message, DATE).unwrap()
        }

        fn tree(&self, commit: &str) -> String {
            self.git
                .output(&["rev-parse", &format!("{commit}^{{tree}}")])
                .unwrap()
                .trim()
                .to_owned()
        }

        fn file(&self, revision: &str, path: &str) -> String {
            self.git
                .output(&["cat-file", "blob", &format!("{revision}:{path}")])
                .unwrap()
        }

        fn stack(&self, base: &str, heads: &[(&str, &str)]) -> (SealedBranch, Vec<StalePath>) {
            let candidates: Vec<_> = heads
                .iter()
                .map(|(id, head)| SealCandidate {
                    member_id: id.to_string(),
                    head: head.to_string(),
                    title: format!("Change {id}"),
                })
                .collect();
            stack(&self.git, &rules(), base, &candidates, DATE).unwrap()
        }
    }

    fn rules() -> SealRules {
        let (settings, _) = parse_project_settings(
            "landing:
  merge:
    - paths: [\"src/lib.rs\"]
      kind: ordered-set
  regenerate:
    - paths: [\"hack.toml\"]
      regenerate: make hack
      check: make check-hack
",
        )
        .unwrap();
        let settings = landing_from(&settings);
        SealRules {
            merge: MergeRules::from_settings(&settings),
            regenerate: RegenerateRules::from_settings(&settings),
        }
    }

    #[test]
    fn each_pull_request_becomes_one_commit_and_conflicts_are_told_apart() {
        let repo = Repo::new();
        let fork = repo.root(&[
            ("a", "1\n"),
            ("b", "1\n"),
            ("hack.toml", "0\n"),
            ("src/lib.rs", "mod a;\nmod z;\n"),
        ]);
        let main = repo.on(&fork, &[("b", "main\n")], "main moved");
        let lib = |name: &str| format!("mod a;\nmod {name};\nmod z;\n");
        let first = repo.on(&fork, &[("a", "wip\n")], "wip");
        let first = repo.on(
            &first,
            &[
                ("a", "first\n"),
                ("hack.toml", "1\n"),
                ("src/lib.rs", &lib("first")),
                ("m/NEXT_first.sql", "1"),
            ],
            "done",
        );
        let mate = repo.on(&fork, &[("a", "mate\n")], "mate");
        let stale = repo.on(&fork, &[("b", "stale\n")], "stale");
        let last = repo.on(
            &fork,
            &[
                ("hack.toml", "2\n"),
                ("src/lib.rs", &lib("last")),
                ("m/NEXT_last.sql", "1"),
            ],
            "last",
        );
        let (branch, taken) = repo.stack(
            &main,
            &[
                ("first", &first),
                ("mate", &mate),
                ("stale", &stale),
                ("last", &last),
            ],
        );

        let sealed: Vec<_> = branch.sealed.iter().map(|m| m.member_id.as_str()).collect();
        assert_eq!(sealed, ["first", "last"]);
        assert_eq!(branch.deferred, ["mate"]);
        assert_eq!(
            branch.conflicts,
            [BaseConflict {
                member_id: "stale".into(),
                base: main.clone(),
                paths: vec!["b".into()],
            }]
        );
        let commits = repo
            .git
            .output(&["rev-list", "--reverse", &format!("{main}..{}", branch.head)])
            .unwrap();
        let expected: Vec<_> = branch.sealed.iter().map(|m| m.commit.as_str()).collect();
        assert_eq!(commits.lines().collect::<Vec<_>>(), expected);
        assert_eq!(repo.file(&branch.head, "a"), "first\n");
        assert_eq!(repo.file(&branch.head, "b"), "main\n");
        let merged = repo.file(&branch.head, "src/lib.rs");
        assert!(
            merged.contains("mod first;") && merged.contains("mod last;"),
            "{merged}"
        );
        repo.file(&branch.head, "m/NEXT_first.sql");
        repo.file(&branch.head, "m/NEXT_last.sql");
        assert_eq!(
            taken.iter().map(|s| s.path.as_str()).collect::<Vec<_>>(),
            ["hack.toml"]
        );
    }

    #[test]
    fn a_removed_change_leaves_no_residue_and_a_standing_one_names_the_tree_without_it() {
        let repo = Repo::new();
        let fork = repo.root(&[("a", "1\n"), ("b", "1\n")]);
        let bad = repo.on(&fork, &[("a", "bad\n"), ("new", "bad\n")], "bad");
        let good = repo.on(&fork, &[("b", "good\n")], "good");
        let (branch, _) = repo.stack(&fork, &[("bad", &bad), ("good", &good)]);
        let sealed = branch.sealed[0].commit.clone();

        let main = repo.on(&fork, &[("c", "main\n")], "main");
        let carried = repo.on(
            &main,
            &[("a", "bad\n"), ("new", "bad\n"), ("b", "good\n")],
            "carried",
        );
        for (head, base) in [(&branch.head, &fork), (&carried, &main)] {
            let residue = |head: &str| residue(&repo.git, &sealed, head, Some(base)).unwrap();
            let Residue::Present { without } = residue(head) else {
                panic!("the change still stands at {head}");
            };
            assert_eq!(repo.file(&without, "a"), "1\n");
            assert_eq!(repo.file(&without, "b"), "good\n");
            repo.git
                .output(&["cat-file", "-e", &format!("{without}:new")])
                .unwrap_err();
            let removed = repo
                .git
                .commit_tree(&without, head, "remove", DATE)
                .unwrap();
            assert_eq!(residue(&removed), Residue::Gone);
        }
        let partly = repo.on(&branch.head, &[("a", "1\n")], "half a revert");
        assert!(matches!(
            residue(&repo.git, &sealed, &partly, Some(&fork)).unwrap(),
            Residue::Present { .. }
        ));
    }

    #[test]
    fn a_conflicting_removal_is_settled_by_the_files_and_never_by_a_message() {
        let repo = Repo::new();
        let fork = repo.root(&[("a", "1\n"), ("b", "1\n")]);
        let bad = repo.on(&fork, &[("a", "bad\n"), ("b", "bad\n")], "bad");
        let (branch, _) = repo.stack(&fork, &[("bad", &bad)]);
        let sealed = branch.sealed[0].commit.clone();
        let residue =
            |head: &str, fork: Option<&str>| residue(&repo.git, &sealed, head, fork).unwrap();
        let in_a = Residue::Entangled {
            paths: vec!["a".into()],
        };

        let named = format!("Revert\n\nThis reverts commit {sealed}.");
        let reverted = repo.on(&branch.head, &[("a", "1\n"), ("b", "1\n")], &named);
        assert_eq!(residue(&reverted, Some(&fork)), Residue::Gone);
        let back = repo.on(&reverted, &[("a", "bad, edited\n")], "follow-up");
        assert_eq!(
            residue(&back, Some(&fork)),
            in_a,
            "a revert, then the change again"
        );

        let main = repo.on(&fork, &[("a", "main\n")], "main rewrote the line");
        let carried = repo.on(&main, &[("c", "good\n")], "another member");
        assert_eq!(residue(&carried, Some(&main)), Residue::Gone);
        assert_eq!(residue(&carried, None), in_a, "nothing shows that it left");
        let half = repo.on(&carried, &[("b", "bad\n")], "half of it stays");
        assert_eq!(residue(&half, Some(&main)), in_a);
    }
}
