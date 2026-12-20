use super::{DbError, DbResult, LocalDb, RowExt};
use crate::models::{CreatePost, CreatePostComment, Post, PostComment};
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use turso::params;

fn decode_identity(
    principal: String,
    appearance: String,
) -> DbResult<(PrincipalRef, AppearanceSnapshot)> {
    let principal = serde_json::from_str(&principal)
        .map_err(|error| DbError::internal(format!("invalid post principal: {error}")))?;
    let appearance = serde_json::from_str(&appearance)
        .map_err(|error| DbError::internal(format!("invalid post appearance: {error}")))?;
    Ok((principal, appearance))
}

pub(super) const POST_COLUMNS: &str =
    "id, project_id, title, content, author_principal_json, appearance_snapshot_json, created_at";

const POST_COLUMNS_P: &str = "p.id, p.project_id, p.title, p.content, p.author_principal_json, p.appearance_snapshot_json, p.created_at";

// WHY: routes::predicate::scope_exclusion must admit the same rows for a project-less
// or own-project home, and no test compares the two.
pub(super) fn visible_to_project(param: u8) -> String {
    format!("(project_id IS NULL OR project_id = ?{param})")
}

#[derive(Clone, Copy, Debug)]
pub enum PostScope<'a> {
    Corpus,
    VisibleTo(&'a str),
    Project(&'a str),
}

pub(super) fn map_post(row: &turso::Row) -> DbResult<Post> {
    let (author, appearance) = decode_identity(row.text(4)?, row.text(5)?)?;
    Ok(Post {
        id: row.i64(0)?,
        project_id: row.opt_text(1)?,
        title: row.opt_text(2)?,
        content: row.text(3)?,
        author,
        appearance,
        author_display: None,
        routing: Vec::new(),
        created_at: row.i64(6)?,
    })
}

fn map_comment(row: &turso::Row) -> DbResult<PostComment> {
    let (author, appearance) = decode_identity(row.text(3)?, row.text(4)?)?;
    Ok(PostComment {
        id: row.i64(0)?,
        post_id: row.i64(1)?,
        content: row.text(2)?,
        author,
        appearance,
        author_display: None,
        created_at: row.i64(5)?,
    })
}

impl LocalDb {
    pub async fn create_post(&self, input: CreatePost) -> DbResult<Post> {
        let principal = serde_json::to_string(&input.author)
            .map_err(|error| DbError::internal(error.to_string()))?;
        let appearance = serde_json::to_string(&input.appearance)
            .map_err(|error| DbError::internal(error.to_string()))?;
        self.write(|conn| {
            let input = input.clone();
            let principal = principal.clone();
            let appearance = appearance.clone();
            Box::pin(async move {
                let mut rows = conn.query(
                    format!(
                        "INSERT INTO posts(project_id, title, content, author_principal_json, appearance_snapshot_json)
                         VALUES (?1, ?2, ?3, ?4, ?5)
                         RETURNING {POST_COLUMNS}"
                    ),
                    params![input.project_id, input.title, input.content, principal, appearance]).await?;
                let row = rows.next().await?.ok_or_else(|| DbError::internal("created post was not returned"))?;
                map_post(&row)
            })
        }).await
    }

    pub async fn get_post(&self, id: i64) -> DbResult<Option<Post>> {
        self.query_opt(
            format!("SELECT {POST_COLUMNS} FROM posts WHERE id = ?1"),
            (id,),
            map_post,
        )
        .await
    }

    pub async fn post_is_visible_to(&self, id: i64, project_id: &str) -> DbResult<bool> {
        self.query_opt(
            format!(
                "SELECT 1 FROM posts WHERE id = ?1 AND {}",
                visible_to_project(2)
            ),
            params![id, project_id.to_string()],
            |row| row.i64(0),
        )
        .await
        .map(|row| row.is_some())
    }

    pub async fn list_posts(
        &self,
        scope: PostScope<'_>,
        offset: usize,
        limit: Option<usize>,
    ) -> DbResult<Vec<Post>> {
        let limit = super::sql_limit(limit);
        let offset = i64::try_from(offset).unwrap_or(i64::MAX);
        match scope {
            PostScope::Project(project_key) => {
                self.query_all(
                    format!(
                        "SELECT {POST_COLUMNS_P}
                     FROM posts p JOIN projects project ON project.id = p.project_id
                     WHERE project.key = ?1 ORDER BY p.id DESC LIMIT ?2 OFFSET ?3"
                    ),
                    params![project_key.to_lowercase(), limit, offset],
                    map_post,
                )
                .await
            }
            PostScope::VisibleTo(project_id) => {
                self.query_all(
                    format!(
                        "SELECT {POST_COLUMNS} FROM posts WHERE {}
                     ORDER BY id DESC LIMIT ?2 OFFSET ?3",
                        visible_to_project(1)
                    ),
                    params![project_id.to_string(), limit, offset],
                    map_post,
                )
                .await
            }
            PostScope::Corpus => {
                self.query_all(
                    format!("SELECT {POST_COLUMNS} FROM posts ORDER BY id DESC LIMIT ?1 OFFSET ?2"),
                    (limit, offset),
                    map_post,
                )
                .await
            }
        }
    }

    pub async fn create_post_comment(&self, input: CreatePostComment) -> DbResult<PostComment> {
        let principal = serde_json::to_string(&input.author)
            .map_err(|error| DbError::internal(error.to_string()))?;
        let appearance = serde_json::to_string(&input.appearance)
            .map_err(|error| DbError::internal(error.to_string()))?;
        self.write(|conn| {
            let input = input.clone();
            let principal = principal.clone();
            let appearance = appearance.clone();
            Box::pin(async move {
                let mut rows = conn.query(
                    "INSERT INTO post_comments(post_id, content, author_principal_json, appearance_snapshot_json)
                     SELECT ?1, ?2, ?3, ?4 WHERE EXISTS (SELECT 1 FROM posts WHERE id = ?1)
                     RETURNING id, post_id, content, author_principal_json, appearance_snapshot_json, created_at",
                    params![input.post_id, input.content, principal, appearance]).await?;
                let row = rows.next().await?.ok_or_else(|| DbError::internal(format!("post {} does not exist", input.post_id)))?;
                map_comment(&row)
            })
        }).await
    }

    pub async fn list_post_comments(&self, post_id: i64) -> DbResult<Vec<PostComment>> {
        self.query_all("SELECT id, post_id, content, author_principal_json, appearance_snapshot_json, created_at FROM post_comments WHERE post_id = ?1 ORDER BY id", (post_id,), map_comment).await
    }

    pub async fn list_project_post_timeline(
        &self,
        project_id: &str,
        limit: usize,
    ) -> DbResult<(Vec<Post>, Vec<PostComment>)> {
        let limit = i64::try_from(limit.min(200)).unwrap_or(200);
        let project_id = project_id.to_string();
        self.read(move |conn| {
            let project_id = project_id.clone();
            Box::pin(async move {
                let window = visible_to_project(1);
                let mut rows = conn
                    .query(
                        &format!(
                            "SELECT {POST_COLUMNS} FROM posts WHERE {window}
                             ORDER BY id DESC LIMIT ?2"
                        ),
                        params![project_id.clone(), limit],
                    )
                    .await?;
                let mut posts = Vec::new();
                while let Some(row) = rows.next().await? {
                    posts.push(map_post(&row)?);
                }
                let mut rows = conn
                    .query(
                        &format!(
                            "SELECT id, post_id, content, author_principal_json, appearance_snapshot_json, created_at
                             FROM post_comments
                             WHERE post_id IN (
                                 SELECT id FROM posts WHERE {window}
                                 ORDER BY id DESC LIMIT ?2
                             )
                             ORDER BY id"
                        ),
                        params![project_id, limit],
                    )
                    .await?;
                let mut comments = Vec::new();
                while let Some(row) = rows.next().await? {
                    comments.push(map_comment(&row)?);
                }
                Ok((posts, comments))
            })
        })
        .await
    }
}
