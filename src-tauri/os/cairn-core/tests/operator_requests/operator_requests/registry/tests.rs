use cairn_common::requests::{RequestKind, UpstreamContributionAct, UpstreamContributionOpen};
use cairn_core::operator_requests::registry::*;

fn contribution() -> UpstreamContributionAct {
    UpstreamContributionAct {
        act: cairn_common::requests::ContributionAct::Update,
        upstream_full_name: "jundot/omlx".into(),
        pr_number: 5780,
        origin_repository: "bleugreen/omlx".into(),
        head_ref: "refs/heads/perf/x".into(),
        expected_old: "a".repeat(40),
        new_head: Some("b".repeat(40)),
        new_tree: Some("c".repeat(40)),
        refspec: Some(format!("{}:refs/heads/perf/x", "b".repeat(40))),
        prior_branch_head: Some("d".repeat(40)),
        title: None,
        body: None,
        in_reply_to: None,
        thread_root: None,
        github_account_id: None,
    }
}

#[test]
fn each_follow_up_field_binds_its_own_digest() {
    use cairn_common::requests::{ContributionAct, ContributionAuthorship, ReplyKind, ReplyTarget};
    let kind = RequestKind::UpstreamContribution;
    let digest = |act: &UpstreamContributionAct| act_digest(kind, Some("t"), None, Some(act), None);
    let mut comment = contribution();
    comment.act = ContributionAct::Comment;
    comment.new_head = None;
    comment.new_tree = None;
    comment.refspec = None;
    comment.prior_branch_head = None;
    comment.body = Some(ContributionAuthorship {
        body_sha256: "1".repeat(64),
        segments: vec![segment(
            cairn_common::requests::SegmentPart::AgentPart,
            None,
        )],
    });
    comment.in_reply_to = Some(ReplyTarget {
        kind: ReplyKind::ReviewComment,
        id: 7,
    });
    comment.thread_root = Some(5);
    comment.github_account_id = Some(42);
    let mutations: Vec<fn(&mut UpstreamContributionAct)> = vec![
        |a| a.title = Some("Retitled".into()),
        |a| a.body.as_mut().unwrap().body_sha256 = "2".repeat(64),
        |a| a.body.as_mut().unwrap().segments[0].sha256 = "3".repeat(64),
        |a| a.in_reply_to.as_mut().unwrap().id = 8,
        |a| a.in_reply_to.as_mut().unwrap().kind = ReplyKind::IssueComment,
        |a| a.thread_root = Some(6),
        |a| a.github_account_id = Some(43),
        |a| a.body = None,
    ];
    for mutate in mutations {
        let mut changed = comment.clone();
        mutate(&mut changed);
        assert_ne!(digest(&changed), digest(&comment), "{changed:?}");
    }
}

#[test]
fn the_contribution_digest_binds_every_field() {
    let kind = RequestKind::UpstreamContribution;
    let base = contribution();
    let digest = |act: &UpstreamContributionAct| act_digest(kind, Some("t"), None, Some(act), None);
    let mutations: Vec<fn(&mut UpstreamContributionAct)> = vec![
        |a| a.act = cairn_common::requests::ContributionAct::Adopt,
        |a| a.upstream_full_name = "other/omlx".into(),
        |a| a.pr_number = 5781,
        |a| a.origin_repository = "other/fork".into(),
        |a| a.head_ref = "refs/heads/perf/y".into(),
        |a| a.expected_old = "e".repeat(40),
        |a| a.new_head = Some("e".repeat(40)),
        |a| a.new_tree = Some("e".repeat(40)),
        |a| a.refspec = Some("+x:refs/heads/perf/x".into()),
        |a| a.prior_branch_head = None,
    ];
    let UpstreamContributionAct { .. } = base.clone();
    assert_eq!(mutations.len(), 10);
    for mutate in mutations {
        let mut changed = base.clone();
        mutate(&mut changed);
        assert_ne!(digest(&changed), digest(&base), "{changed:?}");
    }
    assert_ne!(
        digest(&base),
        act_digest(kind, Some("t"), None, None, None),
        "an acceptance without its act binds nothing it could push"
    );
    assert_eq!(
        act_digest(RequestKind::Rebuild, None, None, None, None),
        act_digest(RequestKind::Rebuild, None, None, None, None)
    );
}

fn segment(
    part: cairn_common::requests::SegmentPart,
    author: Option<cairn_common::requests::SegmentAuthor>,
) -> cairn_common::requests::BodySegment {
    cairn_common::requests::BodySegment {
        part,
        sha256: "1".repeat(64),
        author,
    }
}

fn open() -> UpstreamContributionOpen {
    use cairn_common::requests::{SegmentAuthor, SegmentPart};
    UpstreamContributionOpen {
        upstream_full_name: "jundot/omlx".into(),
        base_ref: "main".into(),
        base_sha: "a".repeat(40),
        origin_repository: "bleugreen/omlx".into(),
        head_branch: "cairn/12-prefill".into(),
        head_sha: "b".repeat(40),
        head_tree: "c".repeat(40),
        fork_ref_before: Some("d".repeat(40)),
        title: "Prefill".into(),
        title_sha256: "2".repeat(64),
        draft: false,
        github_account_id: 42,
        github_login: "bleugreen".into(),
        review_verdict_uri: "cairn://p/omlx/3/1/reviewer/verdict".into(),
        check_observations: vec!["7".into()],
        contribution_check_observations: [("lint".into(), Some("9".into()))].into(),
        authorship: cairn_common::requests::ContributionAuthorship {
            body_sha256: "3".repeat(64),
            segments: vec![
                segment(
                    SegmentPart::AgentPart,
                    Some(SegmentAuthor::Contribution { id: "c1".into() }),
                ),
                segment(
                    SegmentPart::Field {
                        name: "tldr".into(),
                        required: true,
                    },
                    Some(SegmentAuthor::Supply {
                        event_id: "s1".into(),
                    }),
                ),
            ],
        },
        stack: None,
    }
}

#[test]
fn the_open_digest_binds_every_field_but_the_login() {
    use cairn_common::requests::{SegmentAuthor, SegmentPart};
    let kind = RequestKind::UpstreamContribution;
    let base = open();
    let digest =
        |act: &UpstreamContributionOpen| act_digest(kind, Some("t"), None, None, Some(act));
    let mutations: Vec<fn(&mut UpstreamContributionOpen)> = vec![
        |o| o.upstream_full_name = "other/omlx".into(),
        |o| o.base_ref = "dev".into(),
        |o| o.base_sha = "e".repeat(40),
        |o| o.origin_repository = "other/fork".into(),
        |o| o.head_branch = "cairn/13-other".into(),
        |o| o.head_sha = "e".repeat(40),
        |o| o.head_tree = "e".repeat(40),
        |o| o.fork_ref_before = None,
        |o| o.title = "Other".into(),
        |o| o.title_sha256 = "4".repeat(64),
        |o| o.draft = true,
        |o| o.github_account_id = 43,
        |o| o.review_verdict_uri = "cairn://p/omlx/3/1/reviewer/verdict?v=2".into(),
        |o| o.check_observations.push("8".into()),
        |o| {
            o.contribution_check_observations
                .insert("lint".into(), Some("10".into()));
        },
        |o| o.authorship.body_sha256 = "5".repeat(64),
        |o| o.authorship.segments[1].sha256 = "6".repeat(64),
        |o| {
            o.authorship.segments[1].part = SegmentPart::Field {
                name: "tldr".into(),
                required: false,
            }
        },
        |o| o.authorship.segments[1].author = Some(SegmentAuthor::Contribution { id: "s1".into() }),
        |o| o.authorship.segments[0].author = None,
        |o| o.authorship.segments.pop().map(drop).unwrap_or(()),
        |o| {
            o.stack = Some(cairn_common::requests::StackBinding {
                depends_on: 12,
                dependency_head: "f".repeat(40),
                review_last: 2,
                choice: Some(cairn_common::requests::StackChoice::Stack),
                evidence: cairn_common::requests::DependencyEvidence::Conflict,
                standing: cairn_common::requests::DependencyStanding::Open,
            })
        },
    ];
    let UpstreamContributionOpen { .. } = base.clone();
    assert_eq!(mutations.len(), 22);
    for mutate in mutations {
        let mut changed = base.clone();
        mutate(&mut changed);
        assert_ne!(digest(&changed), digest(&base), "{changed:?}");
    }
    let mut relabelled = base.clone();
    relabelled.github_login = "renamed".into();
    assert_eq!(digest(&relabelled), digest(&base));
    assert_ne!(
        digest(&base),
        act_digest(kind, Some("t"), None, None, None),
        "an acceptance without its open act binds nothing it could open"
    );
}

#[test]
fn earlier_acceptances_keep_their_bytes() {
    let update = serde_json::to_value(contribution()).unwrap();
    assert!(update.get("upstreamContributionOpen").is_none());
    let facts = cairn_common::requests::ActorFacts {
        document: serde_json::json!({}),
        running_version: None,
        main_commit: None,
        candidate_commit: None,
        base_commit: None,
        policy_project_id: None,
        drain: None,
        fenced_command: None,
        upstream_contribution: Some(contribution()),
        upstream_contribution_open: None,
    };
    let encoded = serde_json::to_string(&facts).unwrap();
    assert!(!encoded.contains("upstreamContributionOpen"), "{encoded}");
    let reread: cairn_common::requests::ActorFacts = serde_json::from_str(&encoded).unwrap();
    assert_eq!(serde_json::to_string(&reread).unwrap(), encoded);
    assert_eq!(
        act_digest(
            RequestKind::UpstreamContribution,
            Some("t"),
            None,
            Some(&contribution()),
            None
        )
        .unsalted_hex(),
        UPDATE_DIGEST
    );
}

const UPDATE_DIGEST: &str = "d3ccfce667fc58faba99ea79020041b68217ac8c004ee75974aff7649f0f1855";

#[test]
fn unknown_kind_names_the_closed_registry() {
    let error = definition("shell").unwrap_err();
    for name in REGISTERED_KINDS {
        assert!(error.contains(name));
    }
}
