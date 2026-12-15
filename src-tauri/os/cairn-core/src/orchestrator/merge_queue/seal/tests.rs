use super::*;
use crate::orchestrator::merge_queue::scope::LaneProof;
use crate::orchestrator::merge_queue::screen::{screen, ScreenMember};
use crate::orchestrator::merge_queue::test_repo::Repo;

const PROTOCOL: &str = "src-tauri/os/cairn-common/src/executor_protocol.rs";
const CONSTANT: &str =
    "pub const EXECUTOR_PROTOCOL_VERSION: u32 = derived::EXECUTOR_PROTOCOL_VERSION;\n";
const CONFIG: &str = r#"landing:
  identifiers:
    migration: { kind: numbered-file, directory: src-tauri/turso_migrations }
    executor-protocol:
      kind: version-heading
      file: src-tauri/os/cairn-common/src/executor_protocol.rs
      anchor: EXECUTOR_PROTOCOL_VERSION
  regenerate:
    - paths: ["gen/**"]
      regenerate: bun run gen
      check: bun run gen:check
mergeQueue:
  barriers: [gen/lock]
"#;

struct Scripted(fn(&LandingRegenerateRule, &str) -> Result<RegeneratedPaths, String>);

impl CandidateRegenerator for Scripted {
    fn regenerate(
        &self,
        rule: &LandingRegenerateRule,
        commit: &str,
    ) -> Result<RegeneratedPaths, String> {
        (self.0)(rule, commit)
    }
}

fn never(_: &LandingRegenerateRule, _: &str) -> Result<RegeneratedPaths, String> {
    Err("no regeneration was expected".into())
}

fn identity() -> CandidateIdentity {
    CandidateIdentity {
        name: "Cairn merge queue".into(),
        email: "queue@cairn.invalid".into(),
        timestamp: 1_765_000_000,
    }
}

/// A base carrying the config, a bound migration, the protocol ledger and a
/// regenerable source.
fn base(repo: &Repo) -> String {
    let protocol = format!("/// Version 157 adds main's.\n{CONSTANT}");
    repo.commit_files(&[
        (".cairn/config.yaml", Some(CONFIG)),
        (
            "src-tauri/turso_migrations/0283_old.sql",
            Some("SELECT 1;\n"),
        ),
        (PROTOCOL, Some(protocol.as_str())),
        ("gen/source.txt", Some("source\n")),
    ])
}

/// A member's name and the files its branch writes (`None` deletes).
type Member<'a> = (&'a str, &'a [(&'a str, Option<&'a str>)]);

/// Screen `members` branched from `base`, and the scope the textual
/// candidate was admitted under.
fn screened(repo: &Repo, base: &str, members: &[Member<'_>]) -> (TextualCandidate, CandidateScope) {
    let heads: Vec<ScreenMember> = members
        .iter()
        .map(|(name, files)| {
            repo.branch_from(base, name);
            ScreenMember {
                entry_id: (*name).into(),
                head_sha: repo.commit_files(files),
            }
        })
        .collect();
    let candidate = screen(&repo.git_dir(), base, &heads, &identity()).unwrap();
    assert_eq!(candidate.included().count(), members.len());
    let config = ScopeConfig::in_tree(&GitTree::read(&repo.git_dir(), base).unwrap());
    let admitted = classify(
        &repo.git_dir(),
        base,
        &candidate.tip,
        config.as_ref(),
        config.as_ref(),
    )
    .unwrap();
    (candidate, admitted)
}

fn names(member: &SealedMember) -> Vec<&str> {
    let mut names: Vec<&str> = member
        .allocations
        .iter()
        .map(|allocation| allocation.name.as_str())
        .collect();
    names.sort();
    names
}

#[test]
fn members_bind_consecutively_in_member_order_and_reseal_identically() {
    let repo = Repo::new();
    let base = base(&repo);
    let heading =
        format!("/// Version 157 adds main's.\n///\n/// Version NEXT (cairn/2) a.\n{CONSTANT}");
    let (candidate, admitted) = screened(
        &repo,
        &base,
        &[
            (
                "b",
                &[
                    (
                        "src-tauri/turso_migrations/NEXT_b.sql",
                        Some("SELECT 'b';\n"),
                    ),
                    ("docs/b.md", Some("see NEXT_b.sql\n")),
                ],
            ),
            (
                "a",
                &[
                    (
                        "src-tauri/turso_migrations/NEXT_a.sql",
                        Some("SELECT 'a';\n"),
                    ),
                    (PROTOCOL, Some(heading.as_str())),
                ],
            ),
        ],
    );
    assert_eq!(admitted.proof, LaneProof::NoLanes);
    let sealed = seal(
        &repo.git_dir(),
        &candidate,
        &identity(),
        &admitted,
        &Scripted(never),
    )
    .unwrap();

    // Member order, not lexical order, decides the numbers.
    assert_eq!(names(&sealed.members[0]), ["0284_b"]);
    assert_eq!(names(&sealed.members[1]), ["0285_a", "Version 158"]);
    let tip = &sealed.candidate_sha;
    assert_eq!(
        repo.show(tip, "src-tauri/turso_migrations/0284_b.sql"),
        "SELECT 'b';"
    );
    assert_eq!(
        repo.show(tip, "src-tauri/turso_migrations/0285_a.sql"),
        "SELECT 'a';"
    );
    assert_eq!(repo.show(tip, "docs/b.md"), "see 0284_b.sql");
    assert!(repo
        .show(tip, PROTOCOL)
        .contains("/// Version 158 (cairn/2) a."));
    // Each member's own commit carries its own allocation.
    assert_eq!(
        repo.show(
            &sealed.members[0].commit,
            "src-tauri/turso_migrations/0284_b.sql"
        ),
        "SELECT 'b';"
    );
    assert_eq!(
        repo.git(&["rev-parse", &format!("{tip}~2")]),
        base,
        "one commit per member, nothing regenerated"
    );
    assert_eq!(
        sealed.tree_oid,
        repo.git(&["rev-parse", &format!("{tip}^{{tree}}")])
    );

    let again = seal(
        &repo.git_dir(),
        &candidate,
        &identity(),
        &admitted,
        &Scripted(never),
    )
    .unwrap();
    assert_eq!(again, sealed, "sealing is deterministic");
    let parsed: SealedCandidate = serde_json::from_str(&sealed.sealed_json()).unwrap();
    assert_eq!(parsed, sealed);
}

#[test]
fn a_regeneration_commits_inside_its_globs_and_is_refused_outside_them() {
    let repo = Repo::new();
    let base = base(&repo);
    let (candidate, admitted) = screened(
        &repo,
        &base,
        &[("g", &[("gen/source.txt", Some("edited\n"))])],
    );
    let seal_with =
        |regenerate: fn(&LandingRegenerateRule, &str) -> Result<RegeneratedPaths, String>| {
            seal(
                &repo.git_dir(),
                &candidate,
                &identity(),
                &admitted,
                &Scripted(regenerate),
            )
        };

    let sealed = seal_with(|rule, _| {
        assert_eq!(rule.paths, ["gen/**"]);
        Ok(BTreeMap::from([(
            "gen/out.txt".to_string(),
            Some(b"generated\n".to_vec()),
        )]))
    })
    .unwrap();
    assert_eq!(sealed.regenerations.len(), 1);
    assert_eq!(sealed.regenerations[0].commit, sealed.candidate_sha);
    assert_eq!(repo.show(&sealed.candidate_sha, "gen/out.txt"), "generated");

    assert_eq!(
        seal_with(|_, _| Ok(BTreeMap::from([("other.txt".to_string(), None)]))),
        Err(SealRefusal::RegenerationOutside {
            rule: vec!["gen/**".into()],
            paths: vec!["other.txt".into()],
        })
    );
    assert!(matches!(
        seal_with(|_, _| Err("no machine".into())),
        Err(SealRefusal::Regeneration { .. })
    ));
    match seal_with(|_, _| {
        Ok(BTreeMap::from([(
            "gen/lock".to_string(),
            Some(b"1".to_vec()),
        )]))
    }) {
        Err(SealRefusal::ScopeChanged { scope }) => assert!(scope.all_scope_barrier),
        other => panic!("a regenerated barrier path changes the scope: {other:?}"),
    }
}
