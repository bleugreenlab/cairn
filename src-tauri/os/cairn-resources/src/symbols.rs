use std::path::{Path, PathBuf};

use cairn_common::query::QueryParam;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::symbols::engine::lang_for_path;
use cairn_core::symbols::nav::{query as symbol_query, query_bytes, NavProjection, SymbolOp};
use cairn_core_base::storage::RowExt;

use super::common::{load_node_job, parse_optional_usize_param, read_resource, NodeCoordinate};
use cairn_core::internal::resource_support::query::find_query_value;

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
    reader: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> Result<String, String> {
    let NodeCoordinate {
        project,
        number,
        exec_seq,
        node_id,
    } = node;
    let db = orch.db.for_project(project).await;
    let job = match load_node_job(&db, project, number, exec_seq, node_id).await {
        Ok(job) => job,
        Err(error) => return Err(error),
    };
    let job = match cairn_core_base::jobs::queries::get_job(&db, &job.id).await {
        Ok(job) => job,
        Err(error) => return Err(format!("Error loading node job: {error}")),
    };
    let run_id = match latest_run_id_for_job(&db, &job.id).await {
        Ok(run_id) => run_id,
        Err(error) => return Err(format!("instance unavailable — {error}")),
    };
    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: Some(run_id),
        tool: "read".into(),
        payload: serde_json::Value::Null,
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    let resolution =
        match cairn_core::internal::runs::branch::resolve_current_for_read(orch, &request).await {
            Ok(resolution) => resolution,
            Err(error) => return Err(format!("instance unavailable — {error}")),
        };
    let Some(symbol) = symbol else {
        return Ok("append a symbol name, e.g. `/IssueStatus`".to_string());
    };
    let (op, glob, projection) = match parse_query(params) {
        Ok(query) => query,
        Err(error) => return Err(error),
    };
    let overlays = orch.project_overlays().clone();
    let symbol = symbol.to_owned();
    let provenance = job
        .branch
        .is_none()
        .then(|| base_provenance(&resolution.rev, &resolution.commit_id));
    let limits = cairn_core_base::git::object_read::read_limits_for(reader);
    let body = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let entries = overlays
            .entries(
                &resolution.project_id,
                &resolution.object_repository_path,
                &resolution.default_commit_id,
                &resolution.commit_id,
                "",
                &limits,
            )
            .map_err(|error| error.to_string())?;
        let mut entries = cairn_core::symbols::walk::select_entries(
            entries,
            |entry| entry.path.as_str(),
            glob.as_deref(),
        )?;
        entries.retain(|entry| lang_for_path(Path::new(&entry.path)).is_some());
        let files = overlays
            .load_entries_shared(
                &resolution.project_id,
                &resolution.object_repository_path,
                &entries,
                &limits,
            )
            .map_err(|error| error.to_string())?;
        Ok(query_bytes(&files, op, &symbol, None, &projection).body)
    })
    .await
    .map_err(|error| error.to_string())??;
    let Some(provenance) = provenance else {
        return Ok(body);
    };
    Ok(format!("{provenance}\n\n{body}"))
}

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
) -> Result<String, String> {
    let repo_path = {
        let routed_db = orch.db.for_project(project).await;
        let project_key = project.to_owned();
        match read_resource(&routed_db, move |conn| {
            Box::pin(async move { project_repo_path(conn, &project_key).await })
        })
        .await
        {
            Ok(path) => path,
            Err(error) => return Err(error),
        }
    };
    let worktree = match repo_path {
        Some(path) if Path::new(&path).exists() => PathBuf::from(path),
        _ => {
            return Err(
                "instance unavailable — the project's main checkout is unavailable".to_string(),
            )
        }
    };
    let symbol = symbol.map(str::to_owned);
    let params = params.to_vec();
    tokio::task::spawn_blocking(move || dispatch(&worktree, symbol.as_deref(), &params))
        .await
        .map_err(|error| error.to_string())?
}

async fn latest_run_id_for_job(
    db: &cairn_core_base::storage::LocalDb,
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
                    cairn_core_base::storage::DbError::internal("run for node job not found")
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
    if let Some(glob) = &glob {
        cairn_core::symbols::walk::build_globset(glob)?;
    }
    let op = match find_query_value(params, "op") {
        None | Some("") => None,
        Some(name) => Some(SymbolOp::from_name(name).ok_or_else(|| format!("Unknown symbol op '{name}' (card|definition|references|callers|implementations; default: card)"))?),
    };
    Ok((op, glob, build_projection(params)?))
}

pub(super) fn dispatch(
    worktree: &Path,
    symbol: Option<&str>,
    params: &[QueryParam],
) -> Result<String, String> {
    let (op, glob, projection) = parse_query(params)?;
    let Some(symbol) = symbol else {
        return Ok(usage());
    };
    Ok(symbol_query(worktree, worktree, op, symbol, glob.as_deref(), &projection).body)
}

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
    "Structural symbol navigation. Append a symbol (`/IssueStatus`) for the default card: \
     definitions, implementations, callers, and references. Pick a focused op with \
     `?op=definition|references|callers|implementations`. \
     Scope with `?in=<glob>`. Add `-C=N` (or `-A`/`-B`/`context`) for context \
     lines and `head_limit=N` (alias `limit=N`) to cap location rows (default 10 per card section). \
     Context does not count against the cap. Capped sections report their total. This resource navigates a name you already have \
     — to discover one, use `search` with `query`, `pattern` or `ast` first."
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
    fn dispatch_defaults_to_card_and_applies_scope_and_section_limits() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("a.rs"),
            "fn target() {}\nfn first() { target(); }\nfn second() { target(); }\n",
        )
        .unwrap();
        std::fs::write(dir.path().join("b.rs"), "fn target() {}\n").unwrap();
        let bare = dispatch(
            dir.path(),
            Some("target"),
            &[qp("in", "a.rs"), qp("limit", "1")],
        )
        .unwrap();
        let explicit = dispatch(
            dir.path(),
            Some("target"),
            &[
                qp("in", "a.rs"),
                qp("op", "card"),
                qp("head_limit", "1"),
                qp("limit", "0"),
            ],
        )
        .unwrap();
        assert_eq!(bare, explicit);
        assert!(bare.contains("## Definitions\na.rs:1: fn target()"));
        assert!(bare.contains("## Callers\na.rs:2: fn first() { target(); }\n[showing 1 of 2"));
        assert!(bare.contains("## References\nNo results"));
        assert!(!bare.contains("## Implementations"));
        assert!(!bare.contains("b.rs"));
        let focused = dispatch(
            dir.path(),
            Some("target"),
            &[qp("in", "a.rs"), qp("op", "references")],
        )
        .unwrap();
        assert_eq!(
            focused,
            "a.rs\n1:fn target() {}\n2:fn first() { target(); }\n3:fn second() { target(); }"
        );
    }

    #[test]
    fn bad_integer_returns_error_message() {
        build_projection(&[qp("-C", "abc")]).unwrap_err();
        dispatch(Path::new("."), Some("Symbol"), &[qp("-C", "abc")]).unwrap_err();
        dispatch(Path::new("."), Some("Symbol"), &[qp("in", "[")]).unwrap_err();
        assert!(base_provenance("main", "0123456789abcdef")
            .starts_with("answered from main @ 0123456789ab "));
    }
}
