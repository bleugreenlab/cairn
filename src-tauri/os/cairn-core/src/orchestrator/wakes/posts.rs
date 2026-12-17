//! Posts on the fact log.
//!
//! A post and a comment are each minted as one fact log row where their
//! `posts` or `post_comments` row is written, and minting is all this module
//! does on the write path. Who a row reaches is the log worker's decision, by
//! the rules every source shares: the registry names the fields that address
//! recipients (`post_created.camp` and `.mentions`, `post_commented.postAuthor`,
//! `.camp` and `.mentions`), a Posts watch is an ordinary `{fact: post_created}`
//! consumer, and jurisdiction, the actor's own home, one wake per recipient
//! per row, and coalescing are the index lane's.
//!
//! A camp post stores its camp's canonical URI as `camp`, and a comment on one
//! stores its post's camp the same way, so the lane reaches the camp's
//! members (woken for a camp, told passively for base camp) just as it does
//! a camp notice.
//!
//! **A row stores addresses, never recipients.** An author is stored as the
//! home URI its principal names and a mention as the canonical URI the text
//! wrote; the job each reaches is resolved at delivery
//! ([`super::addressed`]), so a thread that rotated to a new session receives
//! on the new one.
//!
//! **The wake carries the writing.** The row holds no body. The wake renders
//! the post or comment from its canonical record ([`render_post_wake`]), and
//! so does a route reading `post_created.text`, which the lane hydrates from
//! the same renderer.
//!
//! **`addressed` says whether the post named anyone.** It is true when the
//! post goes to a camp, or its `mentions` include a home (a node, task or
//! thread URI, or a qualified `project/thread`) or a camp, whose members the
//! lane reaches as it does a camp post. An issue URI does not count:
//! the issue's watchers get their own wake, but such a post named no thread.
//! Post, diff, chat and file URIs are citations. The test reads the URI's
//! shape and resolves no job, so delivery still resolves late.

use std::collections::BTreeMap;

use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_uri::CairnResource;
use serde_json::Value;

use crate::models::{Post, PostComment};
use crate::orchestrator::Orchestrator;
use crate::resource_support::posts::find_post_comment;
use crate::resource_support::posts::render_comment;
use crate::resource_support::posts::render_post;
use crate::resource_support::posts::PostContext;
use crate::resource_support::posts::PostForm;
use crate::routes::{Mint, RouteFact};
use cairn_core_base::storage::{LocalDb, RowExt};

/// The fact source a new post is minted on.
pub const POST_CREATED: &str = "post_created";
/// The fact source a new comment is minted on.
pub const POST_COMMENTED: &str = "post_commented";

/// A post's canonical URI, which its `post_created` row records as its subject.
pub(crate) fn post_uri(post_id: i64) -> String {
    format!("cairn://posts/{post_id}")
}

/// The home a stored principal names, when it has one a wake could reach.
/// Only an agent has a home to resume; a human or external author has none.
fn principal_home(principal: &PrincipalRef) -> Option<String> {
    let PrincipalRef::Agent { node, .. } = principal else {
        return None;
    };
    cairn_uri::parse_uri(node).map(|home| home.to_uri())
}

fn first_line(text: &str) -> &str {
    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default()
}

async fn project_key(db: &LocalDb, project_id: Option<&str>) -> Option<String> {
    db.query_opt_text(
        "SELECT key FROM projects WHERE id = ?1",
        (project_id?.to_string(),),
    )
    .await
    .ok()
    .flatten()
}

struct PostFact {
    source: &'static str,
    record_ref: String,
    record_id: i64,
    fields: BTreeMap<String, Value>,
    summary: String,
    author: PrincipalRef,
    appearance: AppearanceSnapshot,
    project_id: Option<String>,
    project_key: Option<String>,
}

/// Mint one post fact and return the canonical URI of its event row, or
/// `None` when the log already holds it.
async fn mint_post_fact(
    orch: &Orchestrator,
    fact: PostFact,
    actor_job_id: Option<&str>,
) -> Result<Option<String>, String> {
    let id = crate::routes::mint(
        orch,
        Mint {
            fact: RouteFact {
                source: fact.source.to_string(),
                identity: fact.record_ref.clone(),
                fields: fact.fields,
                origin: cairn_core_base::issues::authorship::IssueAuthorship::new(
                    fact.author,
                    fact.appearance,
                )
                .ok(),
                summary: Some(fact.summary),
                route_provenance: None,
            },
            record_ref: fact.record_ref,
            record_id: Some(fact.record_id.to_string()),
            project_id: fact.project_id.as_deref(),
            presence: crate::routes::log::operator_presence().await,
            actor_job_id,
        },
    )
    .await?;
    Ok(id.map(|id| match fact.project_key.as_deref() {
        Some(key) => cairn_uri::build_project_event_uri(key, id),
        None => cairn_uri::build_workspace_event_uri(id),
    }))
}

/// Mint a `post_created` fact for a post whose row is already committed.
///
/// Best-effort by contract: the `posts` row is the durable content boundary, so
/// a mint failure is reported to the caller and never unwrites the post.
/// `actor_job_id` is the job that wrote it, whose own home the post never wakes.
pub async fn mint_post_created(
    orch: &Orchestrator,
    post: &Post,
    actor_job_id: Option<&str>,
) -> Result<Option<String>, String> {
    let db = &orch.db.local;
    let uri = post_uri(post.id);
    let key = project_key(db, post.project_id.as_deref()).await;
    let mut text = post.content.clone();
    if let Some(title) = &post.title {
        text.push('\n');
        text.push_str(title);
    }
    let mentions = crate::routes::structural_mentions(db, &text).await;
    let names_an_audience = mentions.iter().any(|mention| {
        cairn_uri::parse_uri(mention).is_some_and(|resource| {
            super::names_home(&resource) || matches!(resource, CairnResource::ProjectCamp { .. })
        })
    });
    let camp = crate::posts::post_camp_uri(orch, post).await;
    let mut fields = BTreeMap::from([
        ("postUri".to_string(), Value::String(uri.clone())),
        (
            "addressed".to_string(),
            Value::Bool(camp.is_some() || names_an_audience),
        ),
        (
            "scope".to_string(),
            Value::String(match (&post.project_id, &key) {
                (None, _) => "workspace".to_string(),
                (Some(_), Some(key)) => key.clone(),
                (Some(id), None) => id.clone(),
            }),
        ),
        (
            "mentions".to_string(),
            Value::Array(mentions.into_iter().map(Value::String).collect()),
        ),
    ]);
    if let Some(key) = &key {
        fields.insert("project".into(), Value::String(key.clone()));
    }
    if let Some(author) = principal_home(&post.author) {
        fields.insert("author".into(), Value::String(author));
    }
    // The author's issue coordinate also covers delegated tasks. Only the
    // direct parent-thread edge owns the post; do not climb issue ancestry.
    let issue = match principal_home(&post.author)
        .as_deref()
        .and_then(cairn_uri::parse_uri)
    {
        Some(CairnResource::Node {
            project, number, ..
        })
        | Some(CairnResource::Task {
            project, number, ..
        }) => Some((project, number)),
        _ => None,
    };
    let mut owning_thread = None;
    if let Some((project, number)) = issue {
        let owning_db = orch.db.for_project(&project).await;
        let owner = owning_db
            .query_opt(
                "SELECT t.name, p.key, (SELECT tp.name FROM threads tp WHERE tp.id = t.parent_thread_id)
               FROM issues i JOIN projects p ON p.id = i.project_id
             LEFT JOIN threads t ON t.id = i.parent_thread_id
             WHERE p.key = ?1 AND i.number = ?2",
                (project.clone(), number),
                |row| {
                    Ok((
                        match row.opt_text(0)? {
                            Some(name) => Some(cairn_db::lineage::thread_home(name, row.opt_text(2)?)),
                            None => None,
                        },
                        row.text(1)?,
                    ))
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        if let Some((thread, key)) = owner {
            fields.insert(
                "authorIssue".into(),
                Value::String(cairn_uri::build_issue_uri(&key, number)),
            );
            owning_thread = thread.map(|home| cairn_uri::build_thread_uri(&key, &home));
        }
    }
    fields.insert(
        "hasOwningThread".into(),
        Value::Bool(owning_thread.is_some()),
    );
    if let Some(thread) = owning_thread {
        fields.insert("owningThread".into(), Value::String(thread));
    }
    if let Some(title) = &post.title {
        fields.insert("title".into(), Value::String(title.clone()));
    }
    if let Some(camp) = camp {
        fields.insert("camp".into(), Value::String(camp));
    }
    mint_post_fact(
        orch,
        PostFact {
            source: POST_CREATED,
            record_ref: uri,
            record_id: post.id,
            fields,
            summary: post
                .title
                .clone()
                .unwrap_or_else(|| first_line(&post.content).to_string()),
            author: post.author.clone(),
            appearance: post.appearance.clone(),
            project_id: post.project_id.clone(),
            project_key: key,
        },
        actor_job_id,
    )
    .await
}

/// Mint a `post_commented` fact for a comment whose row is already committed.
/// Same contract as [`mint_post_created`]. The comment takes its post's scope.
pub async fn mint_post_commented(
    orch: &Orchestrator,
    post: &Post,
    comment: &PostComment,
    actor_job_id: Option<&str>,
) -> Result<Option<String>, String> {
    let db = &orch.db.local;
    let uri = cairn_uri::build_post_comment_uri(post.id, comment.id);
    let key = project_key(db, post.project_id.as_deref()).await;
    let mentions = crate::routes::structural_mentions(db, &comment.content).await;
    let mut fields = BTreeMap::from([
        ("postUri".to_string(), Value::String(post_uri(post.id))),
        ("commentUri".to_string(), Value::String(uri.clone())),
        (
            "mentions".to_string(),
            Value::Array(mentions.into_iter().map(Value::String).collect()),
        ),
    ]);
    if let Some(key) = &key {
        fields.insert("project".into(), Value::String(key.clone()));
    }
    if let Some(author) = principal_home(&comment.author) {
        fields.insert("author".into(), Value::String(author));
    }
    if let Some(author) = principal_home(&post.author) {
        fields.insert("postAuthor".into(), Value::String(author));
    }
    if let Some(camp) = crate::posts::post_camp_uri(orch, post).await {
        fields.insert("camp".into(), Value::String(camp));
    }
    mint_post_fact(
        orch,
        PostFact {
            source: POST_COMMENTED,
            record_ref: uri,
            record_id: comment.id,
            fields,
            summary: format!(
                "Comment on {}: {}",
                post.title.as_deref().unwrap_or("Untitled"),
                first_line(&comment.content)
            ),
            author: comment.author.clone(),
            appearance: comment.appearance.clone(),
            project_id: post.project_id.clone(),
            project_key: key,
        },
        actor_job_id,
    )
    .await
}

/// The body a post wake carries: the writing itself, not an errand.
///
/// A post is short and a wake exists to be classified, ignorable or not, so
/// sending a recipient somewhere else to read five words costs it a whole read
/// to learn nothing. The post, or the comment under its post's title, is
/// rendered through the same renderer `cairn://posts/{id}` uses, bounded by
/// [`PostForm::Wake`], with the canonical URI kept as the pointer past the
/// bound.
///
/// `None` when `record_ref` names no post or comment that still exists, so the
/// caller keeps its reference-only header rather than printing a lie.
pub(crate) async fn render_post_wake(db: &LocalDb, record_ref: &str) -> Option<String> {
    let (post_id, comment_id) = match cairn_uri::parse_uri(record_ref)? {
        CairnResource::Post { id } => (id, None),
        CairnResource::PostComment {
            post_id,
            comment_id,
        } => (post_id, Some(comment_id)),
        _ => return None,
    };
    let post = db.get_post(post_id).await.ok()??;
    // The wake form names no scope, so no camp needs resolving.
    let context = PostContext::resolve(db, None, std::slice::from_ref(&post)).await;
    match comment_id {
        None => Some(render_post(&post, &context, PostForm::Wake)),
        Some(comment_id) => {
            let comment = find_post_comment(db, post_id, comment_id).await.ok()??;
            Some(format!(
                "On [{}](cairn://posts/{post_id}):\n\n{}",
                post.title.as_deref().unwrap_or("Untitled"),
                render_comment(&comment, &context, PostForm::Wake)
            ))
        }
    }
}
