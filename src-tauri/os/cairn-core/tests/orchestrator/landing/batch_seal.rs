use cairn_core::config::project_settings::{landing_from, parse_project_settings};
use cairn_core::internal::orchestrator::base_advance::regenerate::StalePath;
use cairn_core::internal::orchestrator::landing::batch_seal::testing::{self, stack};
use cairn_core::internal::orchestrator::landing::batch_seal::{
    residue, BaseConflict, Residue, SealCandidate, SealRules, SealedBranch,
};
use cairn_core_base::jj::{StoreGit, TreeEdit};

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
    testing::rules(&landing_from(&settings))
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
    let residue = |head: &str, fork: Option<&str>| residue(&repo.git, &sealed, head, fork).unwrap();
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
