//! Symbol-navigation resource reads: node-scoped and project-scoped structural
//! code navigation, backed by the in-process ast-grep engine (`cairn_core::symbols`).
//!
//! The node-scoped resource (`cairn://p/proj/N/EXEC/NODE/symbols[/<symbol>]`)
//! resolves the same coordinate the node's `file:` reads do (its own branch,
//! else the base branch a branchless node such as a thread runs on, stamped
//! with the commit that answered); the project-scoped
//! fallback (`cairn://p/proj/symbols[/<symbol>]`) roots at the user's explicit
//! live checkout. Both parse files on demand with no language-server index.

use std::path::{Path, PathBuf};

use cairn_common::query::QueryParam;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::RowExt;
use cairn_core::symbols::nav::{query as symbol_query, NavProjection, SymbolOp};

use super::common::{load_node_job, parse_optional_usize_param, read_resource, NodeCoordinate};
use cairn_core::internal::resource_support::query::find_query_value;

/// Query parameters the symbol resources accept (the path segment carries the
/// symbol name). `op` selects the navigation op; `in` scopes to a glob subtree.
/// The grep modifier vocabulary (`-A`/`-B`/`-C`/`context` for context lines,
/// `head_limit`/`limit` for a row cap) shapes the location-list ops.
const SYMBOL_KEYS: &[&str] = &[
    "op",
    "in",
    "-A",
    "-B",
    "-C",
    "context",
    "head_limit",
    "limit",
];

pub(crate) async fn read_node_symbols(
    orch: &Orchestrator,
    node: NodeCoordinate<'_>,
    symbol: Option<&str>,
    params: &[QueryParam],
    reader: &cairn_core::internal::mcp::types::McpCallbackRequest,
) -> String {
    let NodeCoordinate {
        project,
        number,
        exec_seq,
        node_id,
    } = node;
    let db = orch.db.for_project(project).await;
    let job = match load_node_job(&db, project, number, exec_seq, node_id).await {
        Ok(job) => job,
        Err(error) => return error,
    };
    let job = match cairn_core::jobs::queries::get_job(&db, &job.id).await {
        Ok(job) => job,
        Err(error) => return format!("Error loading node job: {error}"),
    };
    let run_id = match latest_run_id_for_job(&db, &job.id).await {
        Ok(run_id) => run_id,
        Err(error) => return format!("instance unavailable — {error}"),
    };
    let request = cairn_core::internal::mcp::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: Some(run_id),
        tool: "read".into(),
        payload: serde_json::Value::Null,
        tool_use_id: None,
        origin: None,
    };
    // The same coordinate the node's own `file:` reads resolve: its branch, else
    // the base branch it runs on (a thread), else the project default.
    let resolution =
        match cairn_core::internal::mcp::handlers::branch::resolve_current_for_read(orch, &request)
            .await
        {
            Ok(resolution) => resolution,
            Err(error) => return format!("instance unavailable — {error}"),
        };
    // The node's synthetic request above resolves the coordinate; the object
    // limits follow the audience the read itself is for.
    let service =
        match cairn_core::internal::mcp::handlers::read::object_read::ObjectReadService::for_request(
            resolution.object_repository_path.clone(),
            resolution.commit_id.clone(),
            String::new(),
            reader,
        ) {
            Ok(service) => service,
            Err(error) => return error,
        };
    let Some(symbol) = symbol else {
        return "append a symbol name, e.g. `/IssueStatus`".to_string();
    };
    let (op, glob, projection) = match parse_query(params) {
        Ok(query) => query,
        Err(error) => return error,
    };
    let entries = match orch.project_overlays.entries(
        &resolution.project_id,
        &resolution.object_repository_path,
        &resolution.default_commit_id,
        service.commit_id(),
        "",
        service.limits(),
    ) {
        Ok(entries) => entries,
        Err(error) => return error.to_string(),
    };
    let entries = match cairn_core::symbols::walk::select_entries(
        entries,
        |entry| entry.path.as_str(),
        glob.as_deref(),
    ) {
        Ok(entries) => entries,
        Err(error) => return error,
    };
    let files = match orch.project_overlays.load_entries(
        &resolution.project_id,
        &resolution.object_repository_path,
        &entries,
        service.limits(),
    ) {
        Ok(files) => files,
        Err(error) => return error.to_string(),
    };
    let texts = files
        .into_iter()
        .filter_map(|(path, bytes)| String::from_utf8(bytes).ok().map(|text| (path, text)))
        .collect::<Vec<_>>();
    let body = cairn_core::symbols::nav::query_texts(&texts, op, symbol, None, &projection).body;
    if job.branch.is_some() {
        return body;
    }
    format!(
        "{}\n\n{body}",
        base_provenance(&resolution.rev, &resolution.commit_id)
    )
}

/// The line that tells a branchless node's reader which tree answered: the
/// base branch it runs on, not a worktree of its own.
fn base_provenance(rev: &str, commit_id: &str) -> String {
    let short = commit_id
        .get(..commit_id.len().min(12))
        .unwrap_or(commit_id);
    format!("answered from {rev} @ {short} (this node has no branch; it reads the base branch it runs on)")
}

pub(crate) async fn read_project_symbols(
    orch: &Orchestrator,
    project: &str,
    symbol: Option<&str>,
    params: &[QueryParam],
) -> String {
    let repo_path = {
        let routed_db = orch.db.for_project(project).await;
        let project_key = project.to_owned();
        match read_resource(&routed_db, move |conn| {
            Box::pin(async move { project_repo_path(conn, &project_key).await })
        })
        .await
        {
            Ok(path) => path,
            Err(error) => return error,
        }
    };
    let worktree = match repo_path {
        Some(path) if Path::new(&path).exists() => PathBuf::from(path),
        _ => {
            return "instance unavailable — the project's main checkout is unavailable".to_string()
        }
    };
    dispatch(&worktree, symbol, params)
}

async fn latest_run_id_for_job(
    db: &cairn_core::internal::storage::LocalDb,
    job_id: &str,
) -> Result<String, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(
            "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, id DESC LIMIT 1",
            (job_id.as_str(),),
        ).await?;
            rows.next()
                .await?
                .map(|row| row.text(0))
                .transpose()?
                .ok_or_else(|| {
                    cairn_core::internal::storage::DbError::internal("run for node job not found")
                })
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn project_repo_path(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
) -> Result<Option<String>, String> {
    let key = cairn_uri::canonical_project(project_key);
    let mut rows = conn
        .query(
            "SELECT repo_path FROM projects WHERE key = ?1 LIMIT 1",
            (key.as_str(),),
        )
        .await
        .map_err(|error| format!("Failed to load project: {error}"))?;
    match rows
        .next()
        .await
        .map_err(|error| format!("Failed to load project: {error}"))?
    {
        Some(row) => row
            .opt_text(0)
            .map_err(|error| format!("Failed to decode project: {error}")),
        None => Err(format!("No project found with key '{key}'")),
    }
}

fn parse_query(
    params: &[QueryParam],
) -> Result<(Option<SymbolOp>, Option<String>, NavProjection), String> {
    if let Some(unsupported) = params
        .iter()
        .find(|param| !SYMBOL_KEYS.contains(&param.key.as_str()))
    {
        return Err(format!(
            "Unsupported query parameter '{}' for symbol resources (supported: {})",
            unsupported.key,
            SYMBOL_KEYS.join(", ")
        ));
    }
    let glob = find_query_value(params, "in").map(str::to_string);
    let op = match find_query_value(params, "op") {
        None | Some("") => None,
        Some(name) => Some(SymbolOp::from_name(name).ok_or_else(|| format!("Unknown symbol op '{name}' (definition|references|callers|implementations; absent op = overview)"))?),
    };
    Ok((op, glob, build_projection(params)?))
}

fn dispatch(worktree: &Path, symbol: Option<&str>, params: &[QueryParam]) -> String {
    if let Some(unsupported) = params
        .iter()
        .find(|param| !SYMBOL_KEYS.contains(&param.key.as_str()))
    {
        return format!(
            "Unsupported query parameter '{}' for symbol resources (supported: {})",
            unsupported.key,
            SYMBOL_KEYS.join(", ")
        );
    }
    let glob = find_query_value(params, "in");
    let op = match find_query_value(params, "op") {
        None | Some("") => None,
        Some(name) => match SymbolOp::from_name(name) {
            Some(op) => Some(op),
            None => {
                return format!(
                    "Unknown symbol op '{name}' (definition|references|callers|implementations; absent op = overview)"
                )
            }
        },
    };
    let Some(symbol) = symbol else {
        return usage();
    };
    let proj = match build_projection(params) {
        Ok(proj) => proj,
        Err(error) => return error,
    };
    symbol_query(worktree, worktree, op, symbol, glob, &proj).body
}

/// Build the context/limit projection from query params, mirroring the grep
/// grammar's precedence: `-C`/`context` set both sides (`-C` wins), then
/// `-A`/`-B` override one side each; `head_limit` wins over its `limit` alias.
/// Returns the existing `Invalid integer for query parameter` message on a bad
/// value, matching the resource's "return the message string" convention.
fn build_projection(params: &[QueryParam]) -> Result<NavProjection, String> {
    let u = |key: &str| parse_optional_usize_param(params, key);
    let ctx = match (u("-C")?, u("context")?) {
        (Some(c), _) => Some(c),
        (None, c) => c,
    };
    let mut before = ctx.unwrap_or(0);
    let mut after = ctx.unwrap_or(0);
    if let Some(a) = u("-A")? {
        after = a;
    }
    if let Some(b) = u("-B")? {
        before = b;
    }
    let limit = match (u("head_limit")?, u("limit")?) {
        (Some(h), _) => Some(h),
        (None, l) => l,
    };
    Ok(NavProjection {
        before,
        after,
        limit,
    })
}

fn usage() -> String {
    "Structural symbol navigation. Append a symbol (`/IssueStatus`) with an op \
     (`?op=references`); ops: definition|references|callers|implementations \
     (absent op = overview: definition site + signature + reference count). \
     Scope with `?in=<glob>`. Add `-C=N` (or `-A`/`-B`/`context`) for context \
     lines and `head_limit=N` (alias `limit=N`) to cap rows, with the same \
     semantics as `?grep=`: the cap counts location rows, context does not \
     count against it, and a capped list ends with a line naming the true \
     total. This resource navigates a name you already have \
     — to discover one, read a file or directory with `?ast=<pattern>` or \
     `?grep=<regex>` first."
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn qp(key: &str, value: &str) -> QueryParam {
        QueryParam {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    #[test]
    fn bad_integer_returns_error_message() {
        build_projection(&[qp("-C", "abc")]).unwrap_err();
        assert!(base_provenance("main", "0123456789abcdef")
            .starts_with("answered from main @ 0123456789ab "));
    }
}
