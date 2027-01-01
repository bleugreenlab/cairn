use std::collections::BTreeMap;

use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_uri::CairnResource;
use serde_json::Value;

use crate::models::{Post, PostComment};
use crate::orchestrator::Orchestrator;
use crate::routes::{Mint, RouteFact};
use cairn_core_base::resource_support::posts::find_post_comment;
use cairn_core_base::resource_support::posts::render_comment;
use cairn_core_base::resource_support::posts::render_post;
use cairn_core_base::resource_support::posts::PostContext;
use cairn_core_base::resource_support::posts::PostForm;
use cairn_core_base::storage::{LocalDb, RowExt};

pub const POST_CREATED: &str = "post_created";
pub const POST_COMMENTED: &str = "post_commented";

pub(crate) fn post_uri(post_id: i64) -> String {
    format!("cairn://posts/{post_id}")
}

fn principal_home(principal: &PrincipalRef) -> Option<String> {
    let PrincipalRef::Agent { node, .. } = principal else {
        return None;
    };
    cairn_uri::is_agent_home(node).then(|| cairn_uri::canonical_home(node))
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
    let names_a_home = mentions.iter().any(|mention| {
        cairn_uri::parse_uri(mention).is_some_and(|resource| super::names_home(&resource))
    });
    let mut fields = BTreeMap::from([
        ("postUri".to_string(), Value::String(uri.clone())),
        ("addressed".to_string(), Value::Bool(names_a_home)),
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
    let context = PostContext::resolve(db, std::slice::from_ref(&post)).await;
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
