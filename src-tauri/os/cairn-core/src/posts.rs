//! Publishing posts and comments: the one write path every surface calls.
//!
//! An agent writes through `cairn://posts`, and the operator through the
//! desktop's `create_post`. Those entry points differ only in how the author
//! is authenticated and how the target is named; each hands [`publish_post`]
//! an already-authenticated author and a [`PostTarget`], and this module
//! writes the row, announces it, and mints its fact. Nothing else inserts a
//! post.

use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};

use crate::models::{CreatePost, CreatePostComment, Post, PostComment};
use crate::orchestrator::Orchestrator;

/// Where a post is filed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PostTarget {
    /// The workspace-wide corpus.
    Workspace,
    /// One project, by its row id.
    Project { project_id: String },
}

/// A post to publish. `actor_job_id` is the agent job writing it, or `None`
/// for the operator; the job it names is never woken by its own post.
pub struct PublishPost {
    pub target: PostTarget,
    pub title: Option<String>,
    pub content: String,
    pub author: PrincipalRef,
    pub appearance: AppearanceSnapshot,
    pub actor_job_id: Option<String>,
}

/// A comment to publish, under the same authorship rules as a post.
pub struct PublishComment {
    pub post_id: i64,
    pub content: String,
    pub author: PrincipalRef,
    pub appearance: AppearanceSnapshot,
    pub actor_job_id: Option<String>,
}

/// Why a publish did not write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishError {
    /// The caller asked for something it may not do; nothing was written.
    Refused(String),
    /// Cairn failed while checking or writing.
    Internal(String),
}

impl std::fmt::Display for PublishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(message) | Self::Internal(message) => f.write_str(message),
        }
    }
}

/// What a publish wrote: the row, and the outcome of minting its fact. The row
/// is the durable content boundary, so a mint failure is reported beside it
/// and never unwrites it.
pub struct Published<T> {
    pub record: T,
    pub event: Result<Option<String>, String>,
}

fn internal(error: impl std::fmt::Display) -> PublishError {
    PublishError::Internal(error.to_string())
}

fn emit_db_change(orch: &Orchestrator, table: &str) {
    if let Err(error) = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": table, "action": "insert"}),
    ) {
        tracing::warn!(%error, table, "failed to emit Posts db-change notification");
    }
}

/// Write the post, announce it, and mint its fact.
pub async fn publish_post(
    orch: &Orchestrator,
    input: PublishPost,
) -> Result<Published<Post>, PublishError> {
    let project_id = match input.target {
        PostTarget::Workspace => None,
        PostTarget::Project { project_id } => Some(project_id),
    };
    let post = orch
        .db
        .local
        .create_post(CreatePost {
            project_id,
            title: input.title,
            content: input.content,
            author: input.author,
            appearance: input.appearance,
        })
        .await
        .map_err(internal)?;
    emit_db_change(orch, "posts");
    let event =
        crate::orchestrator::wakes::mint_post_created(orch, &post, input.actor_job_id.as_deref())
            .await;
    if let Err(error) = &event {
        tracing::warn!(post = post.id, %error, "post fact mint failed");
    }
    Ok(Published {
        record: post,
        event,
    })
}

/// Write a comment on an existing post, announce it, and mint its fact.
pub async fn publish_comment(
    orch: &Orchestrator,
    input: PublishComment,
) -> Result<Published<PostComment>, PublishError> {
    let post = orch
        .db
        .local
        .get_post(input.post_id)
        .await
        .map_err(internal)?
        .ok_or_else(|| PublishError::Refused(format!("post {} does not exist", input.post_id)))?;
    let comment = orch
        .db
        .local
        .create_post_comment(CreatePostComment {
            post_id: post.id,
            content: input.content,
            author: input.author,
            appearance: input.appearance,
        })
        .await
        .map_err(internal)?;
    emit_db_change(orch, "post_comments");
    let event = crate::orchestrator::wakes::mint_post_commented(
        orch,
        &post,
        &comment,
        input.actor_job_id.as_deref(),
    )
    .await;
    if let Err(error) = &event {
        tracing::warn!(post = post.id, %error, "post comment fact mint failed");
    }
    Ok(Published {
        record: comment,
        event,
    })
}

/// Fill each post's `routing` with how routes delivered it, read by
/// reference from its `post_created` fact's firings. Nothing in the posts
/// domain is written; a post no route delivered keeps an empty list.
pub async fn attach_routing(orch: &Orchestrator, posts: &mut [Post]) {
    let subjects: Vec<String> = posts
        .iter()
        .map(|post| crate::orchestrator::wakes::post_uri(post.id))
        .collect();
    let routed = match crate::routes::feedback::routings_for_subjects(
        orch,
        crate::orchestrator::wakes::POST_CREATED,
        &subjects,
    )
    .await
    {
        Ok(routed) => routed,
        Err(error) => {
            log::warn!("could not read post routing: {error}");
            return;
        }
    };
    for (post, subject) in posts.iter_mut().zip(&subjects) {
        post.routing = routed.get(subject).cloned().unwrap_or_default();
    }
}
