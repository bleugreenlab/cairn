use cairn_common::requests::{
    BodySegment, ContributionAct, ReplyKind, ReplyTarget, RequestAcceptance, RequestAttemptOutcome,
    SegmentAuthor, SegmentPart, UpstreamContributionAct,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use serde_json::{json, Value};

use super::{pr_document, prose, read_pr, repo, settled, Filing};
use crate::github::cli::UpstreamRepo;
use crate::operator_requests::registry::{ActorFacts, ConsumerReport};
use crate::operator_requests::AcceptedRequestContext;
use crate::orchestrator::Orchestrator;
use crate::upstream_contributions::github::{self, Comment, WriteError};
use crate::upstream_contributions::render;

pub(crate) const REPLY_FIELD: &str = "reply";

pub(crate) const CREDENTIAL: &str = "operator gh login";

const VISIBILITY: &str = "This reply is posted on GitHub under your account, where upstream's \
     maintainers and anyone else can read it.";

const EXCERPT_LIMIT: usize = 600;

const ANCHORS: [(&str, ReplyKind); 3] = [
    ("discussion_r", ReplyKind::ReviewComment),
    ("issuecomment-", ReplyKind::IssueComment),
    ("pullrequestreview-", ReplyKind::Review),
];

pub(crate) fn parse_reply_url(
    url: &str,
    upstream: &str,
    number: i64,
) -> Result<ReplyTarget, String> {
    let refuse = || {
        format!(
            "`inReplyTo` must be the GitHub address of a review comment, comment or review on \
             {upstream}#{number}, as the activity message gives it \
             (https://github.com/{upstream}/pull/{number}#discussion_r…, #issuecomment-… or \
             #pullrequestreview-…); nothing was filed"
        )
    };
    let (page, anchor) = url.trim().split_once('#').ok_or_else(refuse)?;
    let expected = format!("https://github.com/{upstream}/pull/{number}");
    if !page.trim_end_matches('/').eq_ignore_ascii_case(&expected) {
        return Err(refuse());
    }
    let (kind, digits) = ANCHORS
        .iter()
        .find_map(|(prefix, kind)| anchor.strip_prefix(prefix).map(|digits| (*kind, digits)))
        .ok_or_else(refuse)?;
    let id = digits
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0 && digits.bytes().all(|b| b.is_ascii_digit()))
        .ok_or_else(refuse)?;
    Ok(ReplyTarget { kind, id })
}

pub(crate) async fn recorded(
    db: &LocalDb,
    contribution_id: &str,
    reply: &ReplyTarget,
    url: &str,
) -> Result<(), String> {
    let found = db
        .query_opt(
            "SELECT 1 FROM upstream_contribution_activity
              WHERE contribution_id = ?1 AND kind = ?2 AND github_id = ?3",
            (
                contribution_id.to_string(),
                reply.kind.as_str().to_string(),
                reply.id,
            ),
            |row| row.i64(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    if found.is_none() {
        return Err(format!(
            "{url} is not maintainer activity Cairn recorded on this pull request; reply only to \
             a comment an activity message named; nothing was filed"
        ));
    }
    Ok(())
}

fn reference_line(kind: ReplyKind, answered: &Comment) -> String {
    let what = match kind {
        ReplyKind::Review => "a review",
        ReplyKind::ReviewComment | ReplyKind::IssueComment => "a comment",
    };
    format!(
        "In reply to [{what} by {}]({}).",
        answered.author_login, answered.url
    )
}

pub(crate) fn render_reply(
    reference: Option<&str>,
    agent: &str,
    contribution: &str,
    operator: Option<&render::Value>,
    disclosure: Option<&render::Disclosure>,
) -> render::Rendered {
    let mut sections = Vec::new();
    if let Some(reference) = reference {
        sections.push(render::Section {
            part: SegmentPart::InReplyTo,
            text: reference.to_string(),
            author: None,
        });
    }
    match operator.filter(|value| !value.text.trim().is_empty()) {
        Some(value) => sections.push(render::Section {
            part: SegmentPart::Field {
                name: REPLY_FIELD.into(),
                required: false,
            },
            text: value.text.trim().to_string(),
            author: Some(SegmentAuthor::Supply {
                event_id: value.event_id.clone(),
            }),
        }),
        None if !agent.trim().is_empty() => sections.push(render::Section {
            part: SegmentPart::AgentPart,
            text: agent.trim().to_string(),
            author: Some(SegmentAuthor::Contribution {
                id: contribution.to_string(),
            }),
        }),
        None => {}
    }
    if let Some(disclosure) = disclosure {
        sections.push(render::Section {
            part: SegmentPart::Disclosure,
            text: disclosure.text.clone(),
            author: Some(SegmentAuthor::Config {
                sha256: disclosure.config_sha256.clone(),
            }),
        });
    }
    let mut body = sections
        .iter()
        .map(|section| section.text.as_str())
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    body.push('\n');
    let segments = sections
        .iter()
        .map(|section| BodySegment {
            part: section.part.clone(),
            sha256: match (&section.part, operator) {
                (SegmentPart::Field { .. }, Some(value)) => render::sha256_hex(&value.text),
                _ => render::sha256_hex(&section.text),
            },
            author: section.author.clone(),
        })
        .collect();
    let agent_drafts = [(REPLY_FIELD.to_string(), agent.trim().to_string())]
        .into_iter()
        .filter(|(_, text)| !text.is_empty())
        .collect();
    render::Rendered {
        body_sha256: render::sha256_hex(&body),
        body,
        segments,
        sections,
        agent_drafts,
    }
}

pub(crate) fn says_something(segments: &[BodySegment]) -> bool {
    segments.iter().any(|segment| {
        matches!(
            segment.part,
            SegmentPart::AgentPart | SegmentPart::Field { .. }
        )
    })
}

fn excerpt(text: &str) -> String {
    match text.char_indices().nth(EXCERPT_LIMIT) {
        Some((at, _)) => format!("{}…", &text[..at]),
        None => text.to_string(),
    }
}

struct Card {
    act: UpstreamContributionAct,
    body: String,
    document: Value,
}

async fn read_card(
    orch: &Orchestrator,
    written: &prose::Written,
    filing: &Filing,
) -> Result<Card, String> {
    let reply = filing
        .reply
        .clone()
        .ok_or("this comment names no comment it answers")?;
    let repo = repo(orch, filing).await?;
    let pr = read_pr(&repo, filing).await?;
    let upstream = UpstreamRepo::new(&repo.upstream)?;
    let answered = github::read_comment(&upstream, pr.number, &reply)
        .await
        .map_err(|error| match error {
            github::ReadError::NotFound => format!(
                "the {} this reply answers no longer exists on GitHub",
                reply.kind.as_str().replace('_', " ")
            ),
            github::ReadError::Unreachable(why) => format!(
                "GitHub could not be read for the comment this reply answers ({why}); the card \
                 can be accepted once GitHub answers"
            ),
        })?;
    if answered.id != reply.id || !answered.on(&repo.upstream, pr.number) {
        return Err(format!(
            "GitHub's {} {} is not on {}#{}",
            reply.kind.as_str().replace('_', " "),
            reply.id,
            repo.upstream,
            pr.number
        ));
    }
    let thread_root = (reply.kind == ReplyKind::ReviewComment)
        .then(|| answered.in_reply_to_id.unwrap_or(answered.id));
    let db = super::db(orch, filing).await?;
    let policy = super::open::policy(orch, &db, &filing.project_id, &repo.store)
        .await?
        .unwrap_or_default();
    let current = written.current();
    let values = written.values();
    let (agent, author) = written
        .draft
        .as_ref()
        .map(|draft| (draft.body.clone(), draft.contribution_id.clone()))
        .unwrap_or_default();
    let reference =
        (reply.kind != ReplyKind::ReviewComment).then(|| reference_line(reply.kind, &answered));
    let rendered = render_reply(
        reference.as_deref(),
        &agent,
        &author,
        values.get(REPLY_FIELD),
        prose::disclosure(&policy).as_ref(),
    );
    let account = github::operator_account(&upstream).await?;
    let sections = prose::sections_document(orch, &rendered.sections, &written.supplies).await;
    let supplied = current.get(REPLY_FIELD);
    let document = json!({
        "act": ContributionAct::Comment.as_str(),
        "pr": pr_document(&pr, &repo.upstream),
        "replyTo": {
            "kind": reply.kind.as_str(),
            "id": reply.id,
            "author": answered.author_login,
            "url": answered.url,
            "excerpt": excerpt(&answered.body),
            "threadRoot": thread_root,
        },
        "finalBody": rendered.body,
        "segments": sections,
        "fields": [{
            "name": REPLY_FIELD,
            "heading": "Reply",
            "obtain": "operator",
            "required": false,
            "value": supplied.map(|field| field.field.text.clone()),
            "suppliedAt": supplied.map(|field| field.supplied_at),
            "agentDraft": null,
        }],
        "account": {"login": account.login, "id": account.id},
        "notes": [VISIBILITY],
    });
    Ok(Card {
        act: UpstreamContributionAct {
            act: ContributionAct::Comment,
            upstream_full_name: repo.upstream.clone(),
            pr_number: filing.contribution.pr_number,
            origin_repository: repo.origin.clone(),
            head_ref: filing.head_ref(),
            expected_old: pr.head_sha.clone(),
            new_head: None,
            new_tree: None,
            refspec: None,
            prior_branch_head: None,
            title: None,
            body: Some(prose::authorship(&rendered)),
            in_reply_to: Some(reply),
            thread_root,
            github_account_id: Some(account.id),
        },
        body: rendered.body,
        document,
    })
}

pub(crate) async fn facts(
    orch: &Orchestrator,
    request_id: Option<&str>,
    filing: &Filing,
) -> Result<ActorFacts, String> {
    let written = prose::written(orch, request_id).await?;
    facts_from(orch, &written, filing).await
}

pub(crate) async fn facts_from(
    orch: &Orchestrator,
    written: &prose::Written,
    filing: &Filing,
) -> Result<ActorFacts, String> {
    let card = read_card(orch, written, filing).await?;
    Ok(ActorFacts {
        document: card.document,
        running_version: None,
        main_commit: None,
        candidate_commit: None,
        base_commit: None,
        policy_project_id: None,
        drain: None,
        fenced_command: None,
        upstream_contribution: Some(card.act),
        upstream_contribution_open: None,
    })
}

fn stands(accepted: &UpstreamContributionAct, now: &UpstreamContributionAct) -> Result<(), String> {
    if now.github_account_id != accepted.github_account_id {
        return Err("the GitHub account gh is signed in as changed".into());
    }
    if now.thread_root != accepted.thread_root {
        return Err("the review thread this reply answers changed".into());
    }
    let sha = |act: &UpstreamContributionAct| act.body.as_ref().map(|b| b.body_sha256.clone());
    if sha(now) != sha(accepted) {
        return Err("the reply no longer renders to what was accepted".into());
    }
    Ok(())
}

async fn current(
    orch: &Orchestrator,
    acceptance: &RequestAcceptance,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
) -> Result<Card, String> {
    let request = acceptance
        .request_ids
        .first()
        .ok_or("the acceptance names no request")?;
    let written = prose::written(orch, Some(request)).await?;
    let card = read_card(orch, &written, filing).await?;
    stands(accepted, &card.act)?;
    let says = card
        .act
        .body
        .as_ref()
        .is_some_and(|body| says_something(&body.segments));
    if !says {
        return Err("the reply is empty".into());
    }
    Ok(card)
}

pub(crate) async fn recheck(
    orch: &Orchestrator,
    acceptance: &RequestAcceptance,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
) -> Result<(), String> {
    current(orch, acceptance, filing, accepted)
        .await
        .map(drop)
        .map_err(|why| format!("{why}; nothing was posted. The card is current; accept again"))
}

fn ours<'a>(comments: &'a [Comment], accepted: &UpstreamContributionAct) -> Option<&'a Comment> {
    let body = accepted.body.as_ref()?;
    comments.iter().find(|comment| {
        Some(comment.author_id) == accepted.github_account_id
            && render::sha256_hex(&prose::lf_body(&comment.body)) == body.body_sha256
            && accepted
                .thread_root
                .is_none_or(|root| comment.in_reply_to_id == Some(root))
    })
}

fn report(outcome: RequestAttemptOutcome, extra: Value) -> ConsumerReport {
    let mut document = json!({"phase": "comment"});
    if let (Some(document), Value::Object(extra)) = (document.as_object_mut(), extra) {
        document.extend(extra);
    }
    settled(outcome, document)
}

fn posted(comment: &Comment, already: bool) -> ConsumerReport {
    report(
        RequestAttemptOutcome::Done,
        json!({"commentId": comment.id, "commentUrl": comment.url, "alreadyPosted": already}),
    )
}

pub(crate) async fn dispatch(
    orch: &Orchestrator,
    acceptance: &RequestAcceptance,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
) -> ConsumerReport {
    let failed = |why: String| report(RequestAttemptOutcome::Failed, json!({"error": why}));
    let card = match current(orch, acceptance, filing, accepted).await {
        Ok(card) => card,
        Err(why) => return failed(format!("{why}; nothing was posted")),
    };
    let upstream = match UpstreamRepo::new(&accepted.upstream_full_name) {
        Ok(upstream) => upstream,
        Err(why) => return failed(why),
    };
    let number = accepted.pr_number;
    let review_thread = accepted.thread_root.is_some();
    match github::thread_comments(&upstream, number, review_thread).await {
        Ok(existing) => {
            if let Some(comment) = ours(&existing, accepted) {
                return posted(comment, true);
            }
        }
        Err(why) => {
            return failed(format!(
                "GitHub could not be read before posting ({why}); nothing was posted"
            ))
        }
    }
    let input = match tempfile::NamedTempFile::new().and_then(|mut file| {
        std::io::Write::write_all(&mut file, json!({"body": card.body}).to_string().as_bytes())
            .map(|_| file)
    }) {
        Ok(file) => file,
        Err(error) => {
            return failed(format!(
                "the reply could not be staged ({error}); nothing was posted"
            ))
        }
    };
    let sent =
        github::post_comment(upstream.reply_post(number, accepted.thread_root, input.path())).await;
    drop(input);
    match sent {
        Ok(comment) => posted(&comment, false),
        Err(error) => {
            let listed = github::thread_comments(&upstream, number, review_thread).await;
            match (listed, error) {
                (Ok(listed), _) if ours(&listed, accepted).is_some() => {
                    posted(ours(&listed, accepted).expect("found above"), false)
                }
                (Ok(_), WriteError::Refused(why)) => failed(format!("{why}; nothing was posted")),
                (_, error) => report(
                    RequestAttemptOutcome::Inconclusive,
                    json!({"error": format!("{}; whether the reply was posted is not known", error.text())}),
                ),
            }
        }
    }
}

pub(crate) async fn verify(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
    mut report: ConsumerReport,
) -> Result<ConsumerReport, String> {
    if report.outcome == RequestAttemptOutcome::Failed {
        return Ok(report);
    }
    let upstream = UpstreamRepo::new(&accepted.upstream_full_name)?;
    let listed = github::thread_comments(
        &upstream,
        accepted.pr_number,
        accepted.thread_root.is_some(),
    )
    .await;
    let found = match &listed {
        Ok(listed) => ours(listed, accepted).cloned(),
        Err(_) => None,
    };
    let Some(comment) = found else {
        report.outcome = RequestAttemptOutcome::Inconclusive;
        if let Value::Object(document) = &mut report.document {
            document.insert(
                "verification".into(),
                json!(match listed {
                    Ok(_) =>
                        "GitHub does not list a reply with this body from this account".to_string(),
                    Err(why) => format!("GitHub could not be read to verify ({why})"),
                }),
            );
        }
        return Ok(report);
    };
    report.outcome = RequestAttemptOutcome::Done;
    if let Value::Object(document) = &mut report.document {
        document.insert("commentId".into(), json!(comment.id));
        document.insert("commentUrl".into(), json!(comment.url));
        document.remove("error");
    }
    let actor = cairn_common::identity::PrincipalRef::External {
        provider: "github".into(),
        namespace: "user".into(),
        id: comment.author_id.to_string(),
    };
    let db = super::db(orch, filing).await?;
    super::journal(
        &db,
        context.acceptance(),
        filing,
        Some(accepted.expected_old.clone()),
        None,
        "done",
        super::Recorded {
            title_sha256: None,
            body_sha256: accepted.body.as_ref().map(|body| body.body_sha256.clone()),
            observed_github_actor: Some(
                json!({"principal": actor, "login": comment.author_login, "comment": comment.url})
                    .to_string(),
            ),
        },
    )
    .await?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reply_names_a_comment_on_this_pull_request_only() {
        let parse = |url: &str| parse_reply_url(url, "jundot/omlx", 5780);
        let target = |kind, id| ReplyTarget { kind, id };
        assert_eq!(
            parse("https://github.com/jundot/omlx/pull/5780#discussion_r12").unwrap(),
            target(ReplyKind::ReviewComment, 12)
        );
        assert_eq!(
            parse("https://github.com/jundot/omlx/pull/5780#issuecomment-3").unwrap(),
            target(ReplyKind::IssueComment, 3)
        );
        assert_eq!(
            parse(" https://github.com/Jundot/omlx/pull/5780/#pullrequestreview-9 ").unwrap(),
            target(ReplyKind::Review, 9)
        );
        for refused in [
            "https://github.com/jundot/omlx/pull/578#discussion_r12",
            "https://github.com/other/omlx/pull/5780#discussion_r12",
            "https://github.com/jundot/omlx/pull/5780",
            "https://github.com/jundot/omlx/pull/5780#discussion_r",
            "https://github.com/jundot/omlx/pull/5780#discussion_r-4",
            "https://github.com/jundot/omlx/pull/5780#discussion_r1x",
            "https://github.com/jundot/omlx/pull/5780#commits",
            "12",
        ] {
            assert!(parse(refused).is_err(), "{refused}");
        }
    }

    fn answered() -> Comment {
        Comment {
            id: 3,
            author_id: 7,
            author_login: "jundot".into(),
            body: "Could you split this?".into(),
            url: "https://github.com/jundot/omlx/pull/5780#issuecomment-3".into(),
            in_reply_to_id: None,
            parent: None,
        }
    }

    #[test]
    fn the_operators_reply_replaces_the_agents_and_the_reference_is_bound() {
        let reference = reference_line(ReplyKind::IssueComment, &answered());
        assert_eq!(
            reference,
            "In reply to [a comment by jundot](https://github.com/jundot/omlx/pull/5780#issuecomment-3)."
        );
        let agent = render_reply(Some(&reference), "Split in 2 commits.", "c1", None, None);
        assert_eq!(agent.body, format!("{reference}\n\nSplit in 2 commits.\n"));
        assert_eq!(agent.segments[0].part, SegmentPart::InReplyTo);
        assert_eq!(
            agent.segments[1].author,
            Some(SegmentAuthor::Contribution { id: "c1".into() })
        );
        let operator = render::Value {
            event_id: "s1".into(),
            text: "Done, thanks.".into(),
        };
        let written = render_reply(None, "Split in 2 commits.", "c1", Some(&operator), None);
        assert_eq!(written.body, "Done, thanks.\n");
        assert_eq!(
            written.segments[0].author,
            Some(SegmentAuthor::Supply {
                event_id: "s1".into()
            })
        );
        assert_eq!(written.agent_drafts[REPLY_FIELD], "Split in 2 commits.");
        assert_ne!(written.body_sha256, agent.body_sha256);
        let empty = render_reply(Some(&reference), " ", "c1", None, None);
        assert!(!says_something(&empty.segments));
        assert!(says_something(&agent.segments));
    }

    #[test]
    fn only_this_accounts_reply_in_the_answered_thread_is_ours() {
        let rendered = render_reply(None, "Fixed.", "c1", None, None);
        let accepted = UpstreamContributionAct {
            act: ContributionAct::Comment,
            upstream_full_name: "jundot/omlx".into(),
            pr_number: 5780,
            origin_repository: "bleugreen/omlx".into(),
            head_ref: "refs/heads/perf/x".into(),
            expected_old: "a".repeat(40),
            new_head: None,
            new_tree: None,
            refspec: None,
            prior_branch_head: None,
            title: None,
            body: Some(prose::authorship(&rendered)),
            in_reply_to: Some(ReplyTarget {
                kind: ReplyKind::ReviewComment,
                id: 12,
            }),
            thread_root: Some(11),
            github_account_id: Some(42),
        };
        let reply = |author_id: i64, body: &str, root: Option<i64>| Comment {
            id: 20,
            author_id,
            author_login: "bleugreen".into(),
            body: body.into(),
            url: "u".into(),
            in_reply_to_id: root,
            parent: None,
        };
        assert!(ours(&[reply(42, "Fixed.\r\n", Some(11))], &accepted).is_some());
        assert!(ours(&[reply(43, "Fixed.\n", Some(11))], &accepted).is_none());
        assert!(ours(&[reply(42, "Fixed!\n", Some(11))], &accepted).is_none());
        assert!(ours(&[reply(42, "Fixed.\n", Some(12))], &accepted).is_none());
        assert!(ours(&[reply(42, "Fixed.\n", None)], &accepted).is_none());
    }
}
