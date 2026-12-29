use cairn_db::turso::params;
use serde::Serialize;
use serde_json::Value;

use super::data::PAGE_ARTIFACT_TYPE;
use cairn_core_base::storage::{LocalDb, RowExt};

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PageSummary {
    pub name: String,
    pub title: String,
    pub description: Option<String>,
    pub thread_name: String,
    pub thread_id: String,
    #[serde(skip)]
    pub(crate) thread_home: cairn_uri::ThreadHome,
    pub version: i32,
    pub updated_at: String,
    pub uri: String,
    pub badge: Option<Value>,
    #[serde(skip)]
    pub(crate) artifact_id: String,
}

type PageIndexRow = (
    String,
    i32,
    String,
    i64,
    String,
    String,
    String,
    Option<String>,
);

#[derive(Debug, Clone, Default)]
pub struct PageIndexFilter {
    pub thread: Option<String>,
    pub search: Option<String>,
    pub limit: Option<usize>,
}

pub async fn list_project_pages(
    db: &LocalDb,
    project_id: &str,
    filter: &PageIndexFilter,
) -> Result<Vec<PageSummary>, String> {
    let project_id = project_id.to_string();
    let rows: Vec<PageIndexRow> = db
        .query_all(
            format!(
                "SELECT a.output_name, a.version, a.data, a.updated_at, t.id, t.name, a.id,
                        parent.name
                 FROM artifacts a
                 JOIN jobs j ON j.id = a.job_id
                 JOIN threads t ON t.id = j.thread_id
                 LEFT JOIN threads parent ON parent.id = t.parent_thread_id
                 WHERE t.project_id = ?1 AND {}
                   AND a.artifact_type = '{PAGE_ARTIFACT_TYPE}' AND a.output_name LIKE 'pages/%'
                 ORDER BY t.id, a.output_name, a.version DESC, a.created_at DESC",
                cairn_core::threads::SESSION_JOB_SHAPE
            ),
            params![project_id.as_str()],
            |row| {
                Ok((
                    row.text(0)?,
                    row.i64(1)? as i32,
                    row.text(2)?,
                    row.i64(3)?,
                    row.text(4)?,
                    row.text(5)?,
                    row.text(6)?,
                    row.opt_text(7)?,
                ))
            },
        )
        .await
        .map_err(|error| format!("Failed to load the Pages index: {error}"))?;
    let project_key = db
        .query_text(
            "SELECT key FROM projects WHERE id = ?1",
            params![project_id.as_str()],
        )
        .await
        .map_err(|error| format!("Failed to load project: {error}"))?
        .ok_or_else(|| format!("Unknown project: {project_id}"))?;

    let thread = filter
        .thread
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty());
    let search = filter
        .search
        .as_deref()
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty());
    let mut pages = Vec::new();
    let mut previous: Option<(String, String)> = None;
    for (output, version, data, updated_at, thread_id, thread_name, artifact_id, parent) in rows {
        let thread_home = cairn_db::lineage::thread_home(thread_name, parent);
        let thread_name = thread_home.path();
        let key = (thread_id.clone(), output.clone());
        if previous.as_ref() == Some(&key) {
            continue;
        }
        previous = Some(key);
        let data: Value = match serde_json::from_str(&data) {
            Ok(data) => data,
            Err(_) => continue,
        };
        if data.get("promoted").and_then(Value::as_bool) != Some(true) {
            continue;
        }
        if thread.is_some_and(|thread| thread != thread_name) {
            continue;
        }
        let name = output.trim_start_matches("pages/").to_string();
        let title = data
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or(&name)
            .to_string();
        let description = data
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_string);
        if let Some(search) = &search {
            let haystack = format!(
                "{name}\n{title}\n{}",
                description.as_deref().unwrap_or_default()
            )
            .to_lowercase();
            if !haystack.contains(search.as_str()) {
                continue;
            }
        }
        pages.push((
            updated_at,
            PageSummary {
                uri: cairn_uri::build_node_page_uri(
                    &project_key,
                    0,
                    0,
                    &thread_home.session_coordinate(),
                    &name,
                ),
                badge: super::data::PageBadge::declaration(&data),
                artifact_id,
                name,
                title,
                description,
                thread_name,
                thread_home,
                thread_id,
                version,
                updated_at: chrono::DateTime::from_timestamp(updated_at, 0)
                    .unwrap_or_default()
                    .to_rfc3339(),
            },
        ));
    }
    pages.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.uri.cmp(&b.1.uri)));
    let limit = filter.limit.unwrap_or(usize::MAX);
    Ok(pages
        .into_iter()
        .take(limit)
        .map(|(_, page)| page)
        .collect())
}
