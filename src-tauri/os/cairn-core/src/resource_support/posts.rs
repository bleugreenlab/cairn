//! The one post and comment renderer every surface shares.

use std::collections::HashMap;

use crate::models::{Post, PostComment};
use crate::orchestrator::Orchestrator;
use cairn_common::identity::display::PrincipalAliases;
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_uri::build_project_posts_uri;

/// What one rendering pass resolves before it renders anything: how principals
/// are named on this installation, and what the scopes it encountered are
/// called.
///
/// Both are render-time projections of stored ids, never a stored byte — a post
/// keeps the `PrincipalRef` and the `projects` row id it was written with, and
/// `format=json` still returns exactly those. Resolved once for a whole page
/// rather than once per post, so a hundred posts read each registry once.
pub struct PostContext {
    aliases: PrincipalAliases,
    /// `projects.id` → that project's key. Left empty when no post in the pass
    /// carries a scope, since there is then nothing to name.
    project_keys: HashMap<String, String>,
    /// Camp id → that camp's current slug, for the camp posts in the pass.
    camps: HashMap<String, String>,
}

impl PostContext {
    /// `orch`, when given, is where a camp post's camp is read from: the
    /// database that owns its project, which for a team project is not `db`.
    pub async fn resolve(db: &LocalDb, orch: Option<&Orchestrator>, posts: &[Post]) -> Self {
        let project_keys = if posts.iter().any(|post| post.project_id.is_some()) {
            db.query_all("SELECT id, key FROM projects", (), |row| {
                Ok((row.text(0)?, row.text(1)?))
            })
            .await
            .unwrap_or_default()
            .into_iter()
            .collect()
        } else {
            HashMap::new()
        };
        Self {
            aliases: cairn_core_base::identity::display::principal_aliases(db).await,
            project_keys,
            camps: crate::posts::camps_for_posts(orch, db, posts)
                .await
                .into_iter()
                .map(|(id, camp)| (id, camp.slug))
                .collect(),
        }
    }

    /// How a post's scope reads: the readable word for the workspace-wide
    /// corpus, or the project's key linked to that project's own collection,
    /// followed for a camp post by the camp's slug linked to the camp.
    ///
    /// A scope whose project row this database cannot resolve renders as the id
    /// it actually holds — the same honesty an unresolved principal gets, since
    /// a wrong name is worse than a raw id. So does an unresolved camp.
    pub fn scope(&self, project_id: Option<&str>, camp_id: Option<&str>) -> String {
        let Some(project_id) = project_id else {
            return "workspace".to_string();
        };
        let key = self.project_keys.get(project_id);
        let project = match key {
            Some(key) => format!("[{key}]({})", build_project_posts_uri(key)),
            None => project_id.to_string(),
        };
        let Some(camp_id) = camp_id else {
            return project;
        };
        match (key, self.camps.get(camp_id)) {
            (Some(key), Some(slug)) => format!(
                "{project} · camp [{slug}]({})",
                cairn_uri::build_project_camp_uri(key, slug)
            ),
            _ => format!("{project} · camp {camp_id}"),
        }
    }

    /// How an author reads on a surface with no tooltip to demote the canonical
    /// identity into: the readable label followed by the identity it stands for
    /// — for an agent, the node home URI a reader can go read. The run that
    /// wrote the row is provenance rather than identity and stays in
    /// `format=json`.
    pub fn author(&self, principal: &PrincipalRef, appearance: &AppearanceSnapshot) -> String {
        self.aliases
            .display(Some(principal), Some(appearance))
            .inline()
    }
}

/// How much of a body the wake form carries before it stops and points at the
/// canonical URI for the rest. Posts are short by nature; the bound is the
/// ceiling that keeps one long one from crowding a resume prompt, not the
/// expected length.
pub const WAKE_BODY_CHARS: usize = 2000;

/// What a surface asks of the one post renderer.
///
/// The two forms differ in what their reader already has. Someone reading
/// `cairn://posts` went looking and wants the whole filing — the body entire,
/// the scope it is filed under, when it was written. Someone woken by a post did
/// not go looking: they were handed it, and owe it only enough attention to
/// decide whether to go read it. So the wake form carries the writing, who wrote
/// it, and its address, and leaves the rest to the read that address invites.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PostForm {
    /// A surface read on purpose.
    Read,
    /// A post carried into a prompt by an attention push.
    Wake,
}

impl PostForm {
    pub fn bound(self) -> Option<usize> {
        match self {
            PostForm::Read => None,
            PostForm::Wake => Some(WAKE_BODY_CHARS),
        }
    }
}

/// A body as a surface will print it: whole when `bound` is `None`, otherwise
/// cut at `bound` characters with the canonical URI as the pointer to the rest.
///
/// Truncation never paraphrases. A bounded surface owes its reader the author's
/// own opening words and an address for the remainder, not a summary nobody
/// wrote.
pub fn within(content: &str, bound: Option<usize>, uri: &str) -> String {
    let Some(bound) = bound else {
        return content.to_string();
    };
    if content.chars().count() <= bound {
        return content.to_string();
    }
    let head: String = content.chars().take(bound).collect();
    format!("{head}…\n\n[truncated at {bound} characters — read {uri} for the rest]")
}

/// One post, rendered the same way wherever it is read — the workspace corpus,
/// a project projection, a home's feed, or the wake that carries it to a
/// subscriber. [`PostForm`] is the only thing a surface varies.
pub fn render_post(post: &Post, context: &PostContext, form: PostForm) -> String {
    let uri = format!("cairn://posts/{}", post.id);
    let title = post.title.as_deref().unwrap_or("Untitled");
    let author = context.author(&post.author, &post.appearance);
    let body = within(&post.content, form.bound(), &uri);
    match form {
        // Handed to a recipient who did not go looking: the author's words,
        // attributed and quoted, so they never read as the deliverer's.
        PostForm::Wake => format!(
            "[{title}]({uri})\n\n{}\n",
            cairn_attention::message_render::render_quoted_authored(&author, &body)
        ),
        PostForm::Read => format!(
            "## [{title}]({uri})\n\n{body}\n\n- Author: {author}\n- Scope: {}\n- Created: {}\n",
            context.scope(post.project_id.as_deref(), post.camp_id.as_deref()),
            crate::clock::age(post.created_at)
        ),
    }
}

/// One comment, rendered the same way wherever it is read — under its post, or
/// in the wake that carries it to the author.
pub fn render_comment(comment: &PostComment, context: &PostContext, form: PostForm) -> String {
    let uri = format!("cairn://posts/{}", comment.post_id);
    let author = context.author(&comment.author, &comment.appearance);
    let body = within(&comment.content, form.bound(), &uri);
    match form {
        PostForm::Wake => format!(
            "Comment {}\n\n{}\n",
            comment.id,
            cairn_attention::message_render::render_quoted_authored(&author, &body)
        ),
        PostForm::Read => format!(
            "### Comment {}\n\n{body}\n\n- Author: {author}\n- Created: {}\n- Parent: {uri}\n",
            comment.id,
            crate::clock::age(comment.created_at)
        ),
    }
}

/// One comment on one post, or `None` when either is gone or the comment
/// belongs to a different post.
pub async fn find_post_comment(
    db: &LocalDb,
    post_id: i64,
    comment_id: i64,
) -> Result<Option<PostComment>, String> {
    Ok(db
        .list_post_comments(post_id)
        .await
        .map_err(|error| format!("Failed to read post comments: {error}"))?
        .into_iter()
        .find(|comment| comment.id == comment_id))
}
