use cairn_core::internal::resource_support::posts::{
    find_post_comment, render_comment, render_post, PostContext, PostForm,
};

use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::paging::{ReadLimits, RecordPage};
use cairn_core_base::storage::{LocalDb, PostScope};

const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 100;

fn value<'a>(params: &'a [QueryParam], key: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|param| param.key == key)
        .map(|param| param.value.as_str())
}

struct PostsQuery {
    offset: usize,
    limit: Option<usize>,
    json: bool,
}

fn options(params: &[QueryParam]) -> Result<PostsQuery, String> {
    for param in params {
        if param.key == "search" {
            return Err("search is not a key of the posts resources; use \
                 search({items:[{query:\"...\", kind:\"post\"}]}), with scope:\"workspace\" \
                 to reach every project"
                .into());
        }
        if !matches!(param.key.as_str(), "offset" | "limit" | "format") {
            return Err(format!("Unsupported posts query parameter: {}", param.key));
        }
    }
    let limit = value(params, "limit")
        .map(str::parse::<usize>)
        .transpose()
        .map_err(|_| "posts limit must be a positive integer".to_string())?;
    if limit == Some(0) {
        return Err("posts limit must be a positive integer".into());
    }
    let offset = value(params, "offset")
        .map(str::parse::<usize>)
        .transpose()
        .map_err(|_| "posts offset must be a whole number".to_string())?
        .unwrap_or(0);
    let json = match value(params, "format") {
        None => false,
        Some("json") => true,
        Some(_) => return Err("posts format must be json".into()),
    };
    Ok(PostsQuery {
        offset,
        limit,
        json,
    })
}

async fn corpus_window(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<Option<String>, String> {
    if !request
        .run_id
        .as_deref()
        .is_some_and(|run_id| !run_id.is_empty())
    {
        return Ok(None);
    }
    let (run, _) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await?;
    // WHY: posts are workspace-private and never sync, so the scope id comes
    // from the local database `create_post` stamped it from, not the routed one.
    cairn_core_base::run_context::project_id_by_key(&orch.db.local, &run.project_key)
        .await
        .map(Some)
}

pub(super) async fn read_corpus(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    corpus_page(orch, request, params, limits)
        .await
        .map(|page| page.body)
}

pub(super) async fn corpus_page(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RecordPage, String> {
    match corpus_window(orch, request).await {
        Ok(Some(project_id)) => {
            posts_page(
                &orch.db.local,
                PostScope::VisibleTo(&project_id),
                params,
                limits,
            )
            .await
        }
        Ok(None) => posts_page(&orch.db.local, PostScope::Corpus, params, limits).await,
        Err(error) => Err(format!(
            "Failed to read posts: this request carries a run identity Cairn cannot resolve to a \
             project, so the corpus window it may see is unknown. A read is not widened to the \
             whole workspace on an unknown window. ({error})"
        )),
    }
}

pub(super) async fn read_posts(
    db: &LocalDb,
    scope: PostScope<'_>,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    posts_page(db, scope, params, limits)
        .await
        .map(|page| page.body)
}

pub(super) async fn posts_page(
    db: &LocalDb,
    scope: PostScope<'_>,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RecordPage, String> {
    let query = options(params)?;
    let limit = limits.limit(query.limit, DEFAULT_LIMIT, Some(MAX_LIMIT));
    let mut posts = db
        .list_posts(
            scope,
            query.offset,
            limit.and_then(|limit| limit.checked_add(1)),
        )
        .await
        .map_err(|error| format!("Failed to read posts: {error}"))?;
    let more = limit.is_some_and(|limit| posts.len() > limit);
    if let Some(limit) = limit {
        posts.truncate(limit);
    }
    let shown = posts.len();
    let (body, unit_ends) = if query.json {
        let body = serde_json::to_string(&posts).map_err(|error| error.to_string())?;
        (body, None)
    } else if posts.is_empty() {
        ("# Posts\n\nNo posts found.".to_string(), Some(Vec::new()))
    } else {
        let context = PostContext::resolve(db, &posts).await;
        let mut body = "# Posts\n\n".to_string();
        let mut ends = Vec::with_capacity(shown);
        for (index, post) in posts.iter().enumerate() {
            if index > 0 {
                body.push('\n');
            }
            body.push_str(&render_post(post, &context, PostForm::Read));
            ends.push(cairn_core::internal::resource_support::paging::record_end(
                &body,
            ));
        }
        (body, Some(ends))
    };
    Ok(RecordPage {
        body,
        noun: "posts",
        offset: query.offset,
        limit,
        shown,
        total: None,
        more,
        prelude_lines: None,
        unit_ends,
        continue_at: None,
    })
}

pub(super) async fn dated_post_rows(
    conn: &cairn_db::storage::TrackedConnection,
    ids: Vec<i64>,
    comment: bool,
) -> cairn_db::storage::DbResult<Vec<(i64, String)>> {
    use crate::status::{dated_fact, label};
    use cairn_db::storage::RowExt;
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let (table, noun) = if comment {
        ("post_comments", "Comment")
    } else {
        ("posts", "Post")
    };
    let binds = cairn_db::sql::placeholders(ids.len());
    let mut rows = conn
        .query(
            &format!(
                "SELECT id, substr(author_principal_json, 1, 8192), created_at
           FROM {table} WHERE id IN ({binds})"
            ),
            ids.into_iter()
                .map(cairn_db::turso::Value::Integer)
                .collect::<Vec<_>>(),
        )
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        let author = serde_json::from_str::<cairn_common::identity::PrincipalRef>(&row.text(1)?)
            .map(|principal| {
                let alias = cairn_common::identity::display::PrincipalAliases::default();
                let display = alias.display(Some(&principal), None);
                label(&display.label)
            })
            .unwrap_or_else(|_| "unavailable".into());
        out.push((
            row.i64(0)?,
            dated_fact(
                format!("{noun} · author {author}"),
                "written",
                row.opt_i64(2)?,
            ),
        ));
    }
    Ok(out)
}

pub async fn read_post(
    db: &LocalDb,
    orch: Option<&Orchestrator>,
    id: i64,
    params: &[QueryParam],
) -> Result<String, String> {
    let PostsQuery { json, .. } = match options(params) {
        Ok(value) => value,
        Err(error) => return Err(error),
    };
    let post = match db.get_post(id).await {
        Ok(Some(post)) => post,
        Ok(None) => return Err(format!("Post {id} not found.")),
        Err(error) => return Err(format!("Failed to read post: {error}")),
    };
    let comments = match db.list_post_comments(id).await {
        Ok(comments) => comments,
        Err(error) => return Err(format!("Failed to read post comments: {error}")),
    };
    if json {
        return Ok(serde_json::json!({"post": post, "comments": comments}).to_string());
    }
    let context = PostContext::resolve(db, std::slice::from_ref(&post)).await;
    let mut post = post;
    if let Some(orch) = orch {
        cairn_core::posts::attach_routing(orch, std::slice::from_mut(&mut post)).await;
    }
    let routing: String = post
        .routing
        .iter()
        .map(|routed| {
            format!(
                "- Routed by {}: {} (event {})\n",
                routed.route,
                routed.citations.join(", "),
                routed.event
            )
        })
        .collect();
    let mut output = format!("# {}\n\n{}\n\n- Post: cairn://posts/{id}\n- Scope: {}\n- Author: {}\n- Created: {}\n{routing}\n## Comments\n",
        post.title.as_deref().unwrap_or("Untitled"), post.content,
        context.scope(post.project_id.as_deref()),
        context.author(&post.author, &post.appearance), cairn_core::internal::clock::age(post.created_at));
    if comments.is_empty() {
        output.push_str("\nNo comments.\n");
    }
    for comment in comments {
        output.push('\n');
        output.push_str(&render_comment(&comment, &context, PostForm::Read));
    }
    Ok(output)
}

pub(super) async fn read_post_comment(
    db: &LocalDb,
    post_id: i64,
    comment_id: i64,
) -> Result<String, String> {
    let post = match db.get_post(post_id).await {
        Ok(Some(post)) => post,
        Ok(None) => return Err(format!("Post {post_id} not found.")),
        Err(error) => return Err(format!("Failed to read post: {error}")),
    };
    let comment = match find_post_comment(db, post_id, comment_id).await {
        Ok(Some(comment)) => comment,
        Ok(None) => {
            return Err(format!(
                "Comment {comment_id} not found on cairn://posts/{post_id}."
            ))
        }
        Err(error) => return Err(error),
    };
    let context = PostContext::resolve(db, std::slice::from_ref(&post)).await;
    Ok(format!(
        "# On [{}](cairn://posts/{post_id})\n\n{}",
        post.title.as_deref().unwrap_or("Untitled"),
        render_comment(&comment, &context, PostForm::Read)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceTransport, VerificationMethod, VerificationRecord,
        VerificationStatus, VerificationStrength,
    };
    use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
    use cairn_core::models::{CreatePost, CreatePostComment};

    const NODE: &str = "cairn://p/cairn/4198/1/builder";
    const RUN: &str = "d575806b-1a4d-4a1e-9b0e-2f3c4d5e6f70";
    const PROJECT: &str = "00ace0d0-24a5-4700-83ba-cc719c63f43c";

    fn agent() -> (PrincipalRef, AppearanceSnapshot) {
        let author = PrincipalRef::Agent {
            node: NODE.to_string(),
            run_id: Some(RUN.to_string()),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::NodeSession,
            VerificationStatus::Verified,
            None,
            None,
            Some(RUN.to_string()),
            None,
            VerificationStrength::new("session-bound").unwrap(),
            900,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::ResourcePatch,
            Address::Resource {
                node: NODE.to_string(),
            },
            verification,
            900,
            None,
        )
        .unwrap();
        let appearance = AppearanceSnapshot::new(author.clone(), evidence, vec![], None).unwrap();
        (author, appearance)
    }

    async fn fixture() -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("posts-rendering.db").await;
        db.execute_script(format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('{PROJECT}', 'default', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);"
        ))
        .await
        .unwrap();
        db
    }

    async fn post(db: &LocalDb, project_id: Option<&str>, title: &str) -> i64 {
        let (author, appearance) = agent();
        db.create_post(CreatePost {
            project_id: project_id.map(str::to_string),
            title: Some(title.to_string()),
            content: format!("{title} body"),
            author,
            appearance,
        })
        .await
        .unwrap()
        .id
    }

    #[tokio::test]
    async fn the_json_projection_keeps_the_epoch_a_number() {
        let db = fixture().await;
        let id = post(&db, Some(PROJECT), "Machine").await;
        let created_at = db.get_post(id).await.unwrap().unwrap().created_at;

        let json = read_post(
            &db,
            None,
            id,
            &[QueryParam {
                key: "format".into(),
                value: "json".into(),
            }],
        )
        .await
        .unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["post"]["createdAt"], created_at);
    }

    #[tokio::test]
    async fn a_single_post_resolves_its_comments_while_json_stays_lossless() {
        let db = fixture().await;
        let id = post(&db, Some(PROJECT), "Scoped").await;
        let (author, appearance) = agent();
        db.create_post_comment(CreatePostComment {
            post_id: id,
            content: "a reply".to_string(),
            author,
            appearance,
        })
        .await
        .unwrap();

        let params = vec![QueryParam {
            key: "format".into(),
            value: "json".into(),
        }];
        let json: serde_json::Value =
            serde_json::from_str(&read_post(&db, None, id, &params).await.unwrap()).unwrap();
        assert_eq!(json["post"]["author"]["run_id"], RUN);
        assert_eq!(json["post"]["projectId"], PROJECT);
        assert_eq!(json["comments"][0]["author"]["run_id"], RUN);
    }
}
