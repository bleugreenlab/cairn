use cairn_common::requests::{BodySegment, SegmentAuthor, SegmentPart};
use cairn_common::requests::{ContributionAuthorship, UpstreamContributionOpen};
use cairn_upstream::github::HeadPr;
use cairn_upstream::render;
use cairn_upstream::requests::open::*;

fn accepted() -> UpstreamContributionOpen {
    UpstreamContributionOpen {
        upstream_full_name: "jundot/omlx".into(),
        base_ref: "main".into(),
        base_sha: "a".repeat(40),
        origin_repository: "bleugreen/omlx".into(),
        head_branch: "cairn/12-prefill".into(),
        head_sha: "b".repeat(40),
        head_tree: "c".repeat(40),
        fork_ref_before: None,
        title: "Prefill".into(),
        title_sha256: render::sha256_hex("Prefill"),
        draft: false,
        github_account_id: 42,
        github_login: "bleugreen".into(),
        review_verdict_uri: "cairn://p/omlx/3/1/reviewer/verdict".into(),
        check_observations: vec![],
        contribution_check_observations: Default::default(),
        authorship: ContributionAuthorship {
            body_sha256: "1".repeat(64),
            segments: vec![BodySegment {
                part: SegmentPart::Field {
                    name: "tldr".into(),
                    required: true,
                },
                sha256: "2".repeat(64),
                author: None,
            }],
        },
        stack: None,
    }
}

#[test]
fn a_dependent_card_is_ready_only_stacked_on_a_dependency_that_stands() {
    use cairn_common::requests::{
        DependencyEvidence as Evidence, DependencyStanding as Standing, StackBinding,
        StackChoice as Choice,
    };
    let mut open = accepted();
    open.authorship.segments[0].author = Some(SegmentAuthor::Supply {
        event_id: "s".into(),
    });
    open.stack = Some(StackBinding {
        depends_on: 12,
        dependency_head: "e".repeat(40),
        review_last: 2,
        choice: Some(Choice::Stack),
        evidence: Evidence::Conflict,
        standing: Standing::Open,
    });
    assert!(refuse_unready(&open).is_ok());
    type Case = (&'static str, fn(&mut StackBinding), Option<&'static str>);
    let cases: Vec<Case> = vec![
        ("no choice", |s| s.choice = None, Some("choose to stack")),
        (
            "parked",
            |s| s.choice = Some(Choice::Wait),
            Some("waits for"),
        ),
        (
            "pending",
            |s| s.evidence = Evidence::Pending,
            Some("have not reported"),
        ),
        (
            "refuted",
            |s| s.evidence = Evidence::Refuted,
            Some("does not depend"),
        ),
        ("verified", |s| s.evidence = Evidence::Verified, None),
        (
            "moved",
            |s| {
                s.standing = Standing::Moved {
                    head: "f".repeat(40),
                }
            },
            Some("head moved"),
        ),
        (
            "merged",
            |s| s.standing = Standing::Merged,
            Some("has merged"),
        ),
        (
            "closed",
            |s| s.standing = Standing::Closed,
            Some("without merging"),
        ),
    ];
    for (case, mutate, refused) in cases {
        let mut changed = open.clone();
        mutate(changed.stack.as_mut().unwrap());
        match (refuse_unready(&changed), refused) {
            (Ok(()), None) => {}
            (Err(why), Some(expected)) => {
                assert!(why.contains(expected), "{case}: {why}");
                assert!(why.contains("jundot/omlx#12"), "{case}: {why}");
            }
            (ready, _) => panic!("{case}: {ready:?}"),
        }
    }

    let checkout = std::path::Path::new(".");
    assert!(still_stands(&open, &open.clone(), checkout).is_ok());
    let mut longer = open.clone();
    longer.stack.as_mut().unwrap().review_last = 3;
    assert!(still_stands(&open, &longer, checkout)
        .unwrap_err()
        .contains("stacks on"));
    let mut independent = open.clone();
    independent.stack = None;
    assert!(still_stands(&open, &independent, checkout).is_err());
}

#[tokio::test]
async fn same_tree_and_changed_command_do_not_reuse_contribution_observations() {
    let db = cairn_core_base::storage::migrated_test_db("contribution-observations.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
                VALUES('p','w','P','proj','/unused',1,1);",
    )
    .await
    .unwrap();
    let suite = "contribution:lint";
    let revision = cairn_config::project_source::ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: "config".into(),
    };
    let key = |head: &str, command: &str| {
        cairn_core::execution::check_identity::contribution_input_hash(
            head, suite, command, &revision,
        )
    };
    let original = key("head", "lint");
    let unrelated_edit = cairn_config::project_source::ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: "another-config".into(),
    };
    assert_eq!(
        original,
        cairn_core::execution::check_identity::contribution_input_hash(
            "head",
            suite,
            "lint",
            &unrelated_edit
        )
    );
    let amended = key("amend", "lint");
    let changed = key("head", "lint --all");
    for (id, head, hash, verdict, time) in [
        ("z-red", "head", &original, "failed", 1_i64),
        ("a-green", "head", &original, "passed", 2),
        ("amend-green", "amend", &amended, "passed", 3),
    ] {
        db.execute(
                "INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                    environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,
                    ran_at,duration_ms,cadence,output_tail,public_handle,check_semantics_id)
                 VALUES(?1,'p',?2,'same-tree',?3,?4,'env',0,?5,1,1,1,1,?6,1,'manual','',?1,?7)",
                cairn_db::turso::params![
                    id, head, suite, hash.as_str(), verdict, time,
                    cairn_checkenv::check_semantics_identity()
                ],
            )
            .await
            .unwrap();
        let (found, _, passed) = contribution_observation(&db, "p", suite, head, hash)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found, id);
        assert_eq!(passed, verdict == "passed");
        assert!(contribution_observation(&db, "p", suite, "head", &changed)
            .await
            .unwrap()
            .is_none());
        if head == "head" {
            assert!(contribution_observation(&db, "p", suite, "amend", &amended)
                .await
                .unwrap()
                .is_none());
        }
    }
}

#[test]
fn open_requires_every_contribution_check_and_binds_the_cut_head() {
    let mut open = accepted();
    open.authorship.segments[0].author = Some(SegmentAuthor::Supply {
        event_id: "s".into(),
    });
    open.contribution_check_observations = [("lint".into(), None), ("test".into(), None)].into();
    assert!(refuse_unready(&open).unwrap_err().contains("lint"));
    open.contribution_check_observations
        .insert("lint".into(), Some("lint-observation".into()));
    assert!(refuse_unready(&open).unwrap_err().contains("test"));
    open.contribution_check_observations
        .insert("test".into(), Some("test-observation".into()));
    assert!(refuse_unready(&open).is_ok());

    let mut moved = open.clone();
    moved.head_sha = "d".repeat(40);
    assert_eq!(moved.head_tree, open.head_tree);
    assert!(still_stands(&open, &moved, std::path::Path::new("."))
        .unwrap_err()
        .contains("cut branch moved"));

    let revision = cairn_config::project_source::ConfigRevision::WorkspaceCommit {
        project_id: "project".into(),
        sha: "a".repeat(40),
    };
    let key = |head: &str, command: &str| {
        cairn_core::execution::check_identity::contribution_input_hash(
            head,
            "contribution:lint",
            command,
            &revision,
        )
    };
    assert_ne!(key(&open.head_sha, "lint"), key(&moved.head_sha, "lint"));
    assert_ne!(
        key(&open.head_sha, "lint"),
        key(&open.head_sha, "lint --all")
    );
}

#[test]
fn a_required_field_left_unwritten_refuses_the_card() {
    let mut open = accepted();
    let why = refuse_unready(&open).unwrap_err();
    assert!(why.contains("`tldr`"), "{why}");
    open.authorship.segments[0].author = Some(SegmentAuthor::Supply {
        event_id: "s".into(),
    });
    assert!(refuse_unready(&open).is_ok());
    open.title = " ".into();
    assert!(refuse_unready(&open).is_err());
}

fn pr(head: &str, author: i64) -> HeadPr {
    HeadPr {
        number: 7,
        url: "https://github.com/jundot/omlx/pull/7".into(),
        title: "Prefill".into(),
        body: "Body.\r\n".into(),
        state: "open".into(),
        draft: false,
        merged: false,
        head_sha: head.into(),
        base_ref: "main".into(),
        author_id: author,
        author_login: "bleugreen".into(),
    }
}

#[test]
fn only_the_accepted_act_reconciles() {
    let mut open = accepted();
    open.authorship.body_sha256 = render::sha256_hex("Body.\n");
    assert!(ours(&[pr(&"b".repeat(40), 42)], &open).is_some());
    let mut retitled = pr(&"b".repeat(40), 42);
    retitled.title = "Something else".into();
    assert!(ours(&[retitled], &open).is_none());
    let mut rewritten = pr(&"b".repeat(40), 42);
    rewritten.body = "Another body.".into();
    assert!(ours(&[rewritten], &open).is_none());
    assert!(ours(&[pr(&"e".repeat(40), 42)], &open).is_none());
    assert!(ours(&[pr(&"b".repeat(40), 43)], &open).is_none());
    assert!(ours(&[pr(&"b".repeat(40), 42), pr(&"b".repeat(40), 42)], &open).is_none());
    assert!(ours(&[], &open).is_none());

    let mut elsewhere = pr(&"b".repeat(40), 42);
    elsewhere.base_ref = "release".into();
    assert_eq!(
        unlike(&elsewhere, &open).as_deref(),
        Some("it targets `release`, not `main`")
    );
    let mut drafted = pr(&"b".repeat(40), 42);
    drafted.draft = true;
    assert_eq!(unlike(&drafted, &open).as_deref(), Some("it is a draft"));
    open.draft = true;
    assert_eq!(
        unlike(&pr(&"b".repeat(40), 42), &open).as_deref(),
        Some("it is ready, not a draft")
    );
    assert!(ours(&[drafted], &open).is_some());
    open.draft = false;
    let mut closed = pr(&"b".repeat(40), 42);
    closed.state = "closed".into();
    assert!(ours(&[closed], &open).is_none());
    let mut merged = pr(&"b".repeat(40), 42);
    merged.merged = true;
    assert!(ours(&[merged], &open).is_none());
}

#[test]
fn the_remaining_branch_sentence_names_owner_branch_and_commit() {
    assert_eq!(
            remaining_branch("bleugreen", "cairn/12-prefill", &"f".repeat(40)),
            "`bleugreen:cairn/12-prefill` remains on the fork at ffffffffffff; Cairn does not delete it."
        );
}
