use std::collections::HashMap;

use crate::storage::{LocalDb, RowExt};
use cairn_common::identity::display::PrincipalAliases;
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_db::models::{Post, PostComment};
use cairn_uri::build_project_posts_uri;

pub struct PostContext {
    aliases: PrincipalAliases,
    project_keys: HashMap<String, String>,
}

impl PostContext {
    pub async fn resolve(db: &LocalDb, posts: &[Post]) -> Self {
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
            aliases: crate::identity::display::principal_aliases(db).await,
            project_keys,
        }
    }

    pub fn scope(&self, project_id: Option<&str>) -> String {
        let Some(project_id) = project_id else {
            return "workspace".to_string();
        };
        match self.project_keys.get(project_id) {
            Some(key) => format!("[{key}]({})", build_project_posts_uri(key)),
            None => project_id.to_string(),
        }
    }

    pub fn author(&self, principal: &PrincipalRef, appearance: &AppearanceSnapshot) -> String {
        self.aliases
            .display(Some(principal), Some(appearance))
            .inline()
    }
}

pub const WAKE_BODY_CHARS: usize = 2000;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PostForm {
    Read,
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

pub fn render_post(post: &Post, context: &PostContext, form: PostForm) -> String {
    let uri = format!("cairn://posts/{}", post.id);
    let title = post.title.as_deref().unwrap_or("Untitled");
    let author = context.author(&post.author, &post.appearance);
    let body = within(&post.content, form.bound(), &uri);
    match form {
        PostForm::Wake => format!(
            "[{title}]({uri})\n\n{}\n",
            cairn_attention::message_render::render_quoted_authored(&author, &body)
        ),
        PostForm::Read => format!(
            "## [{title}]({uri})\n\n{body}\n\n- Author: {author}\n- Scope: {}\n- Created: {}\n",
            context.scope(post.project_id.as_deref()),
            cairn_platform::clock::age(post.created_at)
        ),
    }
}

pub fn render_comment(comment: &PostComment, context: &PostContext, form: PostForm) -> String {
    let uri = format!("cairn://posts/{}", comment.post_id);
    let author = context.author(&comment.author, &comment.appearance);
    let body = within(&comment.content, form.bound(), &uri);
    match form {
        PostForm::Wake => format!(
            "[Comment {}]({})\n\n{}\n",
            comment.id,
            cairn_uri::build_post_comment_uri(comment.post_id, comment.id),
            cairn_attention::message_render::render_quoted_authored(&author, &body)
        ),
        PostForm::Read => format!(
            "### Comment {}\n\n{body}\n\n- Author: {author}\n- Created: {}\n- Parent: {uri}\n",
            comment.id,
            cairn_platform::clock::age(comment.created_at)
        ),
    }
}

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
