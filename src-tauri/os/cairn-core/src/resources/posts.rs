//! `cairn://posts` — the workspace post corpus, and the windows onto it.
//!
//! Scope is a relevance tag, not a confidentiality boundary. It decides what an
//! UNADDRESSED read of the whole corpus is worth showing — the same judgement
//! that decides which feeds a post lands in, which project timelines render it,
//! and which homes it may wake. It is not an ACL: a post named deliberately
//! stays readable from anywhere, exactly as another project's issues do.
//! [`read_corpus`] applies the window; [`read_posts`] with
//! [`PostScope::Project`] and [`read_post`] are the addressed surfaces, and
//! neither narrows by caller.

use std::collections::HashMap;

use super::paging::{ReadLimits, RecordPage};
use crate::mcp::types::McpCallbackRequest;
use crate::models::{Post, PostComment};
use crate::orchestrator::Orchestrator;
use crate::storage::{LocalDb, PostScope, RowExt};
use cairn_common::identity::display::PrincipalAliases;
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::query::QueryParam;
use cairn_uri::build_project_posts_uri;

/// The page a model-facing read of a posts collection gets without `limit`,
/// and the most it gets with one.
const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 100;

fn value<'a>(params: &'a [QueryParam], key: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|param| param.key == key)
        .map(|param| param.value.as_str())
}

/// A posts read: its page (`offset` posts skipped, at most `limit` shown),
/// and whether `format=json` was asked for.
struct PostsQuery {
    offset: usize,
    /// The requested `limit` (never zero); the read's [`ReadLimits`] decide
    /// what an absent one means.
    limit: Option<usize>,
    json: bool,
}

fn options(params: &[QueryParam]) -> Result<PostsQuery, String> {
    for param in params {
        if param.key == "search" {
            return Err(
                "search is not a key of the posts resources; ranked search lives at \
                 cairn://p/PROJECT/search?q=...&kind=post, or cairn://search?q=...&kind=post \
                 across the workspace"
                    .into(),
            );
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

/// What one rendering pass resolves before it renders anything: how principals
/// are named on this installation, and what the scopes it encountered are
/// called.
///
/// Both are render-time projections of stored ids, never a stored byte — a post
/// keeps the `PrincipalRef` and the `projects` row id it was written with, and
/// `format=json` still returns exactly those. Resolved once for a whole page
/// rather than once per post, so a hundred posts read each registry once.
pub(crate) struct PostContext {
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
    pub(crate) async fn resolve(db: &LocalDb, orch: Option<&Orchestrator>, posts: &[Post]) -> Self {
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
    fn scope(&self, project_id: Option<&str>, camp_id: Option<&str>) -> String {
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
    pub(crate) fn author(
        &self,
        principal: &PrincipalRef,
        appearance: &AppearanceSnapshot,
    ) -> String {
        self.aliases
            .display(Some(principal), Some(appearance))
            .inline()
    }
}

/// How much of a body the wake form carries before it stops and points at the
/// canonical URI for the rest. Posts are short by nature; the bound is the
/// ceiling that keeps one long one from crowding a resume prompt, not the
/// expected length.
const WAKE_BODY_CHARS: usize = 2000;

/// What a surface asks of the one post renderer.
///
/// The two forms differ in what their reader already has. Someone reading
/// `cairn://posts` went looking and wants the whole filing — the body entire,
/// the scope it is filed under, when it was written. Someone woken by a post did
/// not go looking: they were handed it, and owe it only enough attention to
/// decide whether to go read it. So the wake form carries the writing, who wrote
/// it, and its address, and leaves the rest to the read that address invites.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PostForm {
    /// A surface read on purpose.
    Read,
    /// A post carried into a prompt by an attention push.
    Wake,
}

impl PostForm {
    fn bound(self) -> Option<usize> {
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
fn within(content: &str, bound: Option<usize>, uri: &str) -> String {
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
pub(crate) fn render_post(post: &Post, context: &PostContext, form: PostForm) -> String {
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
pub(crate) fn render_comment(
    comment: &PostComment,
    context: &PostContext,
    form: PostForm,
) -> String {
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

/// The project whose window a caller of `cairn://posts` reads the corpus
/// through, or `None` when the caller stands in no project at all.
///
/// An agent stands in exactly one project, so its corpus is the workspace-wide
/// posts plus its own project's — the same window `list_project_post_timeline`
/// renders for the desktop and the same rule wake routing applies at delivery.
/// A request carrying no run identity is the operator's own (the desktop app and
/// `cairn read` from a shell carry no `CAIRN_RUN_ID`); an operator holds no
/// project jurisdiction, so there is no other project's post to leave out and
/// the whole corpus is theirs.
///
/// Fail-closed on identity: a request that DOES claim a run must resolve to a
/// project or the read errors. Degrading an unresolvable agent identity to the
/// unfiltered corpus would make a broken run row indistinguishable from an
/// operator, which is precisely the direction that must never be guessed. A run
/// that resolves always carries a project — [`lookup_run_routed`] reaches its
/// project through an inner join on `jobs.project_id` — so "resolved but
/// project-less" is not a reachable state and is not special-cased into one.
///
/// [`lookup_run_routed`]: crate::mcp::handlers::run_context::lookup_run_routed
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
    let (run, _) = crate::mcp::handlers::run_context::lookup_run_routed(&orch.db, request).await?;
    // A post's scope is a `projects` row in the LOCAL database — posts are
    // workspace-private and do not sync — so the id the window compares against
    // must come from the same database `create_post` stamped it from, not from
    // the (possibly team) replica that owns the run's rows. Same derivation the
    // feed uses, for the same reason.
    crate::mcp::handlers::run_context::project_id_by_key(&orch.db.local, &run.project_key)
        .await
        .map(Some)
}

/// `cairn://posts` — the corpus as the caller may see it.
pub(super) async fn read_corpus(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    params: &[QueryParam],
    limits: ReadLimits,
) -> String {
    corpus_page(orch, request, params, limits)
        .await
        .map_or_else(|error| error, |page| page.body)
}

/// [`read_corpus`] as a page of posts the read view continues in posts.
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
                Some(orch),
                PostScope::VisibleTo(&project_id),
                params,
                limits,
            )
            .await
        }
        Ok(None) => {
            posts_page(
                &orch.db.local,
                Some(orch),
                PostScope::Corpus,
                params,
                limits,
            )
            .await
        }
        Err(error) => Err(format!(
            "Failed to read posts: this request carries a run identity Cairn cannot resolve to a \
             project, so the corpus window it may see is unknown. A read is not widened to the \
             whole workspace on an unknown window. ({error})"
        )),
    }
}

pub(super) async fn read_posts(
    db: &LocalDb,
    orch: Option<&Orchestrator>,
    scope: PostScope<'_>,
    params: &[QueryParam],
    limits: ReadLimits,
) -> String {
    posts_page(db, orch, scope, params, limits)
        .await
        .map_or_else(|error| error, |page| page.body)
}

/// One page of a posts collection, newest first. A limited page reads one post
/// past itself so the footer can say whether more follow, without counting the
/// scope; an unlimited one is every post past `offset`.
pub(super) async fn posts_page(
    db: &LocalDb,
    orch: Option<&Orchestrator>,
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
        let body = serde_json::to_string(&posts).unwrap_or_else(|error| error.to_string());
        (body, None)
    } else if posts.is_empty() {
        ("# Posts\n\nNo posts found.".to_string(), Some(Vec::new()))
    } else {
        let context = PostContext::resolve(db, orch, &posts).await;
        let mut body = "# Posts\n\n".to_string();
        let mut ends = Vec::with_capacity(shown);
        for (index, post) in posts.iter().enumerate() {
            if index > 0 {
                body.push('\n');
            }
            body.push_str(&render_post(post, &context, PostForm::Read));
            ends.push(super::paging::record_end(&body));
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
    })
}

pub(crate) async fn read_post(
    db: &LocalDb,
    orch: Option<&Orchestrator>,
    id: i64,
    params: &[QueryParam],
) -> String {
    let PostsQuery { json, .. } = match options(params) {
        Ok(value) => value,
        Err(error) => return error,
    };
    let post = match db.get_post(id).await {
        Ok(Some(post)) => post,
        Ok(None) => return format!("Post {id} not found."),
        Err(error) => return format!("Failed to read post: {error}"),
    };
    let comments = match db.list_post_comments(id).await {
        Ok(comments) => comments,
        Err(error) => return format!("Failed to read post comments: {error}"),
    };
    if json {
        return serde_json::json!({"post": post, "comments": comments}).to_string();
    }
    let context = PostContext::resolve(db, orch, std::slice::from_ref(&post)).await;
    let mut post = post;
    if let Some(orch) = orch {
        crate::posts::attach_routing(orch, std::slice::from_mut(&mut post)).await;
    }
    // How routes delivered the post, by reference to their firings; a post no
    // route delivered says nothing rather than claiming it was not relevant.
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
        context.scope(post.project_id.as_deref(), post.camp_id.as_deref()),
        context.author(&post.author, &post.appearance), crate::clock::age(post.created_at));
    if comments.is_empty() {
        output.push_str("\nNo comments.\n");
    }
    for comment in comments {
        output.push('\n');
        output.push_str(&render_comment(&comment, &context, PostForm::Read));
    }
    output
}

/// One comment on one post, or `None` when either is gone or the comment
/// belongs to a different post.
pub(crate) async fn find_post_comment(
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

/// `cairn://posts/{id}/comments/{cid}` — one comment, under the header of the
/// post it answers, so a cited comment reads with its context.
pub(super) async fn read_post_comment(db: &LocalDb, post_id: i64, comment_id: i64) -> String {
    let post = match db.get_post(post_id).await {
        Ok(Some(post)) => post,
        Ok(None) => return format!("Post {post_id} not found."),
        Err(error) => return format!("Failed to read post: {error}"),
    };
    let comment = match find_post_comment(db, post_id, comment_id).await {
        Ok(Some(comment)) => comment,
        Ok(None) => return format!("Comment {comment_id} not found on cairn://posts/{post_id}."),
        Err(error) => return error,
    };
    let context = PostContext::resolve(db, None, std::slice::from_ref(&post)).await;
    format!(
        "# On [{}](cairn://posts/{post_id})\n\n{}",
        post.title.as_deref().unwrap_or("Untitled"),
        render_comment(&comment, &context, PostForm::Read)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{CreatePost, CreatePostComment};
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceTransport, VerificationMethod, VerificationRecord,
        VerificationStatus, VerificationStrength,
    };

    const NODE: &str = "cairn://p/cairn/4198/1/builder";
    const RUN: &str = "d575806b-1a4d-4a1e-9b0e-2f3c4d5e6f70";
    /// A project row id, in the shape the scope column actually holds.
    const PROJECT: &str = "00ace0d0-24a5-4700-83ba-cc719c63f43c";

    /// The principal and appearance an agent's own post is stamped with — the
    /// same shape `mutations::dispatch::posts` mints from a live run.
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
        let db = crate::storage::migrated_test_db("posts-rendering.db").await;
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
            camp_id: None,
            title: Some(title.to_string()),
            content: format!("{title} body"),
            author,
            appearance,
        })
        .await
        .unwrap()
        .id
    }

    /// The epoch is what a machine consumer wants, so `format=json` keeps it
    /// numeric. Rendering for a person and projecting for a program are
    /// different jobs, and this change is only the first one.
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
        .await;
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["post"]["createdAt"], created_at);
    }

    /// One post and its comments resolve the same way the collection does, and
    /// `format=json` stays the lossless projection of what is persisted — the
    /// run id and the row-id scope included.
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
            serde_json::from_str(&read_post(&db, None, id, &params).await).unwrap();
        assert_eq!(json["post"]["author"]["run_id"], RUN);
        assert_eq!(json["post"]["projectId"], PROJECT);
        assert_eq!(json["comments"][0]["author"]["run_id"], RUN);
    }
}
