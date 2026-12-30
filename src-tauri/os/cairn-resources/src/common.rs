use cairn_core::internal::resource_support::affordance::{action_spec, filter_specs, link_specs};
use cairn_core::internal::resource_support::node_owner::node_job_not_found_message;
use cairn_core::internal::resource_support::query::find_query_value;
use cairn_db::storage::address_lookup;
use cairn_db::turso::params;

use cairn_common::contract::{contract_for, ChangeMode, KeyType};
use cairn_common::query::QueryParam;
use cairn_common::read::{ActionSpec, AffordanceSpec, KeyInfo};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_uri::CairnResource;
use cairn_uri::ResourceKind;
use futures_util::future::BoxFuture;

#[derive(Debug, Clone, Copy)]
pub(crate) struct NodeCoordinate<'a> {
    pub(crate) project: &'a str,
    pub(crate) number: i32,
    pub(crate) exec_seq: i32,
    pub(crate) node_id: &'a str,
}

#[derive(Debug)]
pub(super) struct ProjectContext {
    pub(super) project_id: String,
    pub(super) project_key: String,
}

#[derive(Debug, Clone)]
pub(crate) struct ResourceJob {
    pub(super) id: String,
    pub(super) parent_job_id: Option<String>,
    pub(super) status: String,
    pub(super) completed_at: Option<i32>,
    pub(super) started_at: Option<i32>,
    pub(super) uri_segment: Option<String>,
    pub(super) delegated: bool,
}

#[derive(Debug, Clone)]
pub(super) struct ResourceArtifact {
    pub(super) data: String,
    pub(super) output_name: Option<String>,
    artifact_type: String,
    pub(super) updated_at: i64,
    pub(super) version: i64,
}

impl ResourceArtifact {
    pub(super) fn schema_name(&self) -> Option<&str> {
        self.output_name
            .as_deref()
            .filter(|name| !name.is_empty())
            .or(Some(self.artifact_type.as_str()))
            .filter(|name| !name.is_empty())
    }
}

#[derive(Debug, Clone)]
pub(super) struct ResourceActionRun {
    pub(super) id: String,
    pub(super) status: String,
    #[allow(dead_code)]
    pub(super) uri_segment: Option<String>,
    pub(super) created_at: i64,
    pub(super) started_at: Option<i64>,
    pub(super) completed_at: Option<i64>,
}

pub(super) const JOB_COLUMNS: &str = "
    id, parent_job_id, status, completed_at, started_at, uri_segment,
    parent_tool_use_id IS NOT NULL
";

const ARTIFACT_COLUMNS: &str = "data, output_name, artifact_type, updated_at, version";

pub(super) fn storage_error(context: &str, error: DbError) -> String {
    format!("{context}: {error}")
}

// WHY: `f` runs statements only and returns owned data. The engine cannot
// interrupt a transaction parked between statements, so work done inside `f`
// escapes the pool's read bound and holds checkpoints off.
#[track_caller]
pub(crate) fn read_resource<'s, T: Send + 'static>(
    db: &'s LocalDb,
    f: impl for<'a> FnOnce(&'a TrackedConnection) -> BoxFuture<'a, Result<T, String>> + Send + 's,
) -> impl std::future::Future<Output = Result<T, String>> + 's {
    let read = db.read(move |conn| {
        let body = f(conn);
        Box::pin(async move { DbResult::Ok(body.await) })
    });
    async move {
        read.await
            .map_err(|error| storage_error("Database error", error))?
    }
}

pub(super) fn job_status_icon(status: &str) -> &'static str {
    match status {
        "complete" => "✓",
        "running" => "◐",
        "failed" => "✗",
        "blocked" => "◼",
        "pending" => "○",
        _ => "?",
    }
}

pub(super) fn resource_job_from_row(row: &cairn_db::turso::Row) -> DbResult<ResourceJob> {
    Ok(ResourceJob {
        id: row.text(0)?,
        parent_job_id: row.opt_text(1)?,
        status: row.text(2)?,
        completed_at: row.opt_i64(3)?.map(|value| value as i32),
        started_at: row.opt_i64(4)?.map(|value| value as i32),
        uri_segment: row.opt_text(5)?,
        delegated: row.i64(6)? != 0,
    })
}

fn resource_artifact_from_row(row: &cairn_db::turso::Row) -> DbResult<ResourceArtifact> {
    Ok(ResourceArtifact {
        data: row.text(0)?,
        output_name: row.opt_text(1)?,
        artifact_type: row.text(2)?,
        updated_at: row.i64(3)?,
        version: row.i64(4)?,
    })
}

pub(super) async fn lookup_project_by_key(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
) -> Result<ProjectContext, String> {
    let key = cairn_uri::canonical_project(project_key);
    address_lookup::PROJECT_BY_KEY
        .fetch_one(conn, (key.as_str(),))
        .await
        .map_err(|error| storage_error("Failed to load project", error))?
        .map(|row| {
            Ok::<_, DbError>(ProjectContext {
                project_id: row.text(0)?,
                project_key: row.text(1)?,
            })
        })
        .transpose()
        .map_err(|error| storage_error("Failed to decode project", error))?
        .ok_or_else(|| format!("No project found with key '{}'", key))
}

pub(super) async fn issue_id_for_number(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    number: i32,
) -> Option<String> {
    address_lookup::issue_id(conn, project_id, i64::from(number))
        .await
        .ok()
        .flatten()
}

pub(super) async fn resolve_issue_id(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    number: i32,
) -> Result<(ProjectContext, String), String> {
    let project_ctx = lookup_project_by_key(conn, project_key).await?;
    let issue_id = issue_id_for_number(conn, &project_ctx.project_id, number)
        .await
        .ok_or_else(|| format!("Issue {}/{} not found", project_key, number))?;
    Ok((project_ctx, issue_id))
}

pub(super) async fn visible_job_node_segment(
    conn: &cairn_db::storage::TrackedConnection,
    job: &ResourceJob,
) -> String {
    if let Some(segment) = job
        .uri_segment
        .as_deref()
        .filter(|segment| !segment.is_empty())
    {
        return segment.to_string();
    }

    let _ = conn;
    job.id.clone()
}

pub(super) fn artifact_affordance_spec_with_schema(
    kind: ResourceKind,
    addressed_name: Option<&str>,
    borrowed_from: Option<&str>,
    schema: &serde_json::Value,
    current: Option<&CairnResource>,
) -> Option<AffordanceSpec> {
    let contract = contract_for(kind)?;
    let props = schema.get("properties").and_then(|p| p.as_object())?;
    if props.is_empty() {
        return None;
    }
    let required: Vec<&str> = schema
        .get("required")
        .and_then(|r| r.as_array())
        .map(|arr| arr.iter().filter_map(|v| v.as_str()).collect())
        .unwrap_or_default();

    let mut ordered: Vec<&str> = Vec::new();
    for key in &required {
        if props.contains_key(*key) && !ordered.contains(key) {
            ordered.push(key);
        }
    }
    for key in props.keys() {
        if !ordered.contains(&key.as_str()) {
            ordered.push(key.as_str());
        }
    }

    let schema_key = |name: &str| KeyInfo {
        key: name.to_string(),
        ty: props
            .get(name)
            .and_then(|p| p.get("type"))
            .and_then(|t| t.as_str())
            .map(schema_type_label)
            .unwrap_or(KeyType::Str.as_str())
            .to_string(),
        note: String::new(),
        aliases: Vec::new(),
    };

    let example_uri = match addressed_name {
        Some(name) => format!("cairn:~/{name}"),
        None => "cairn:~/<name>".to_string(),
    };
    let target_uri = current.map(|resource| resource.to_uri());
    let payload = schema_example_payload(props, &ordered);
    let create_label = contract
        .mutation(ChangeMode::Create)
        .map(|spec| spec.label)
        .unwrap_or("write artifact");
    let mut actions = vec![ActionSpec {
        authority: Default::default(),
        label: create_label.to_string(),
        mode: ChangeMode::Create.as_str().to_string(),
        uri_template: example_uri.clone(),
        uri: target_uri.clone(),
        required: ordered
            .iter()
            .filter(|key| required.contains(*key))
            .map(|key| schema_key(key))
            .collect(),
        optional: ordered
            .iter()
            .filter(|key| !required.contains(*key))
            .map(|key| schema_key(key))
            .collect(),
        example: format!(
            "write({{changes:[{{target:\"{example_uri}\",mode:\"create\",payload:{payload}}}]}})"
        ),
        warning: None,
        guidance: addressed_name.zip(borrowed_from).map(|(name, output)| {
            format!(
                "; `{name}` is not an artifact this node declares: this creates a new artifact under that name, validated against the schema of the node's declared output artifact `{output}`. It does not end the turn or satisfy the output contract; that is `cairn:~/{output}`"
            )
        }),
    }];

    if let Some(mut spec) = contract
        .mutation(ChangeMode::Patch)
        .and_then(|patch| action_spec(patch.label, contract, patch, current))
    {
        spec.uri_template = example_uri.clone();
        spec.uri = target_uri.clone();
        actions.push(spec);
    }

    Some(AffordanceSpec {
        facts: Default::default(),
        kind: kind.slug().to_string(),
        name: contract.name.to_string(),
        links: link_specs(contract, current),
        filters: filter_specs(contract),
        actions,
    })
}

#[cfg(test)]
fn artifact_affordance_with_schema(
    kind: ResourceKind,
    addressed_name: Option<&str>,
    borrowed_from: Option<&str>,
    schema: &serde_json::Value,
) -> Option<String> {
    artifact_affordance_spec_with_schema(kind, addressed_name, borrowed_from, schema, None)
        .map(|spec| cairn_core::internal::resource_support::affordance::render_affordance(&spec))
}

fn schema_type_label(json_type: &str) -> &'static str {
    match json_type {
        "string" => KeyType::Str.as_str(),
        "boolean" => KeyType::Bool.as_str(),
        "number" | "integer" => KeyType::Int.as_str(),
        "array" => KeyType::Array(&KeyType::Any).as_str(),
        "object" => KeyType::Object.as_str(),
        _ => KeyType::Str.as_str(),
    }
}

fn schema_placeholder(json_type: Option<&str>) -> &'static str {
    match json_type {
        Some("number") | Some("integer") => "0",
        Some("boolean") => "true",
        Some("array") => "[...]",
        Some("object") => "{...}",
        _ => "\"...\"",
    }
}

fn schema_example_payload(
    props: &serde_json::Map<String, serde_json::Value>,
    ordered: &[&str],
) -> String {
    let pairs: Vec<String> = ordered
        .iter()
        .map(|name| {
            let ty = props
                .get(*name)
                .and_then(|p| p.get("type"))
                .and_then(|t| t.as_str());
            format!("{name}:{}", schema_placeholder(ty))
        })
        .collect();
    format!("{{{}}}", pairs.join(","))
}

pub(super) async fn get_todo_progress(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Option<String> {
    let mut rows = conn
        .query("SELECT status FROM todos WHERE job_id = ?1", (job_id,))
        .await
        .ok()?;

    let mut total = 0usize;
    let mut completed = 0usize;
    while let Ok(Some(row)) = rows.next().await {
        let status = row.text(0).ok()?;
        total += 1;
        if status == "completed" {
            completed += 1;
        }
    }

    (total > 0).then(|| format!("{completed}/{total} todos"))
}

pub(super) async fn find_job_by_id(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Option<ResourceJob> {
    let sql = format!("SELECT {JOB_COLUMNS} FROM jobs WHERE id = ?1 LIMIT 1");
    let mut rows = conn.query(sql.as_str(), params![job_id]).await.ok()?;
    resource_job_from_row(&rows.next().await.ok()??).ok()
}

#[track_caller]
pub(crate) fn load_node_job<'s>(
    db: &'s LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
) -> impl std::future::Future<Output = Result<ResourceJob, String>> + 's {
    let (project_key, node_name) = (project_key.to_owned(), node_name.to_owned());
    read_resource(db, move |conn| {
        Box::pin(
            async move { find_node_job(conn, &project_key, number, exec_seq, &node_name).await },
        )
    })
}

#[track_caller]
pub(super) fn load_task_job<'s>(
    db: &'s LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
) -> impl std::future::Future<Output = Result<(ResourceJob, ResourceJob), String>> + 's {
    let (project_key, node_name, task_name) = (
        project_key.to_owned(),
        node_name.to_owned(),
        task_name.to_owned(),
    );
    read_resource(db, move |conn| {
        Box::pin(async move {
            find_task_job(conn, &project_key, number, exec_seq, &node_name, &task_name).await
        })
    })
}

pub(crate) async fn find_node_job(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
) -> Result<ResourceJob, String> {
    if let cairn_uri::NodeAddress::Node { .. } =
        cairn_uri::NodeAddress::new(number, exec_seq, node_name)
    {
        let (_, issue_id) = resolve_issue_id(conn, project_key, number).await?;
        let job_id = match get_execution_id_for_seq(conn, &issue_id, exec_seq).await {
            Some(execution) => address_lookup::node_job_id(conn, &execution, node_name)
                .await
                .map_err(|error| error.to_string())?,
            None => None,
        }
        .ok_or_else(|| node_job_not_found_message(project_key, number, exec_seq, node_name))?;
        return find_job_by_id(conn, &job_id)
            .await
            .ok_or_else(|| node_job_not_found_message(project_key, number, exec_seq, node_name));
    }
    let job_id = cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
        conn,
        project_key,
        number,
        exec_seq,
        node_name,
        None,
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| node_job_not_found_message(project_key, number, exec_seq, node_name))?;
    find_job_by_id(conn, &job_id)
        .await
        .ok_or_else(|| node_job_not_found_message(project_key, number, exec_seq, node_name))
}

pub(crate) async fn node_branch(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Result<Option<String>, String> {
    let mut rows = conn
        .query("SELECT branch FROM jobs WHERE id = ?1 LIMIT 1", (job_id,))
        .await
        .map_err(|error| format!("Failed to load node branch: {error}"))?;
    let Some(row) = rows
        .next()
        .await
        .map_err(|error| format!("Failed to load node branch: {error}"))?
    else {
        return Ok(None);
    };
    Ok(row
        .opt_text(0)
        .ok()
        .flatten()
        .filter(|value| !value.is_empty()))
}

pub(super) async fn find_task_job(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
) -> Result<(ResourceJob, ResourceJob), String> {
    let parent_job = find_node_job(conn, project_key, number, exec_seq, node_name).await?;
    let mut generations = cairn_uri::task_path_segments(task_name);
    let first = generations.next().unwrap_or(task_name);
    let mut task_job = find_task_by_name(conn, &parent_job.id, first).await?;
    for segment in generations {
        task_job = find_task_by_name(conn, &task_job.id, segment).await?;
    }
    Ok((parent_job, task_job))
}

pub(super) async fn has_artifact_for_job(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> bool {
    match conn
        .query(
            "SELECT id FROM artifacts WHERE job_id = ?1 LIMIT 1",
            (job_id,),
        )
        .await
    {
        Ok(mut rows) => matches!(rows.next().await, Ok(Some(_))),
        Err(_) => false,
    }
}

pub(super) async fn has_terminal_for_job(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> bool {
    match conn
        .query(
            "SELECT id FROM job_terminals WHERE job_id = ?1 LIMIT 1",
            (job_id,),
        )
        .await
    {
        Ok(mut rows) => matches!(rows.next().await, Ok(Some(_))),
        Err(_) => false,
    }
}

pub(super) async fn get_direct_artifact_for_job(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Option<ResourceArtifact> {
    let head = cairn_db::storage::address_lookup::ARTIFACT_LATEST_FOR_JOB.sql;
    let sql = format!("SELECT {ARTIFACT_COLUMNS} FROM artifacts WHERE id = ({head})");
    let mut rows = conn.query(sql.as_str(), (job_id,)).await.ok()?;
    rows.next()
        .await
        .ok()
        .flatten()
        .and_then(|row| resource_artifact_from_row(&row).ok())
}

pub(super) async fn get_named_artifact_for_job(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    output_name: &str,
) -> Option<ResourceArtifact> {
    let head = cairn_db::storage::address_lookup::ARTIFACT_HEAD.sql;
    let sql = format!("SELECT {ARTIFACT_COLUMNS} FROM artifacts WHERE id = ({head})");
    let mut rows = conn
        .query(sql.as_str(), params![job_id, output_name])
        .await
        .ok()?;
    rows.next()
        .await
        .ok()
        .flatten()
        .and_then(|row| resource_artifact_from_row(&row).ok())
}

pub(super) async fn list_named_artifacts_for_job(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Vec<ResourceArtifact> {
    let sql = format!(
        "
        SELECT {ARTIFACT_COLUMNS}
        FROM (
            SELECT {ARTIFACT_COLUMNS},
                   ROW_NUMBER() OVER (
                       PARTITION BY output_name
                       ORDER BY version DESC
                   ) AS name_rank
            FROM artifacts
            WHERE job_id = ?1
        ) ranked
        WHERE name_rank = 1
        ORDER BY output_name
        "
    );
    let mut artifacts = Vec::new();
    if let Ok(mut rows) = conn.query(sql.as_str(), (job_id,)).await {
        while let Ok(Some(row)) = rows.next().await {
            if let Ok(artifact) = resource_artifact_from_row(&row) {
                artifacts.push(artifact);
            }
        }
    }
    artifacts
}

async fn find_task_by_name(
    conn: &cairn_db::storage::TrackedConnection,
    parent_job_id: &str,
    task_name: &str,
) -> Result<ResourceJob, String> {
    let task_id = address_lookup::task_job_id(conn, parent_job_id, task_name)
        .await
        .map_err(|error| storage_error("Failed to load task", error))?;
    match task_id {
        Some(task_id) => find_job_by_id(conn, &task_id)
            .await
            .ok_or_else(|| format!("Task '{}' not found", task_name)),
        None => Err(format!("Task '{}' not found", task_name)),
    }
}

async fn get_execution_id_for_seq(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
    exec_seq: i32,
) -> Option<String> {
    address_lookup::execution_id(conn, issue_id, i64::from(exec_seq))
        .await
        .ok()
        .flatten()
}

pub(super) async fn find_job_by_node_name(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
    node_name: &str,
    exec_seq: i32,
) -> Option<ResourceJob> {
    let exec_id = get_execution_id_for_seq(conn, issue_id, exec_seq).await?;
    let job_id = address_lookup::node_job_id(conn, &exec_id, node_name)
        .await
        .ok()
        .flatten()?;
    find_job_by_id(conn, &job_id).await
}

pub(super) async fn find_action_run_by_node_name(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
    node_name: &str,
    exec_seq: i32,
) -> Option<ResourceActionRun> {
    let exec_id = get_execution_id_for_seq(conn, issue_id, exec_seq).await?;
    let mut rows = conn
        .query(
            "
            SELECT id, status, uri_segment, created_at, started_at, completed_at
            FROM action_runs
            WHERE execution_id = ?1
              AND uri_segment = ?2
            LIMIT 1
            ",
            params![exec_id.as_str(), node_name],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok().flatten()?;
    Some(ResourceActionRun {
        id: row.text(0).ok()?,
        status: row.text(1).ok()?,
        uri_segment: row.opt_text(2).ok()?,
        created_at: row.i64(3).ok()?,
        started_at: row.opt_i64(4).ok()?,
        completed_at: row.opt_i64(5).ok()?,
    })
}

pub(crate) async fn resolve_node_owner_id(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
) -> Result<String, String> {
    let (project_key, node_name) = (project_key.to_owned(), node_name.to_owned());
    read_resource(db, move |conn| {
        Box::pin(async move {
            let (_, issue_id) = resolve_issue_id(conn, &project_key, number).await?;
            if let Some(job) = find_job_by_node_name(conn, &issue_id, &node_name, exec_seq).await {
                return Ok(job.id);
            }
            if let Some(action_run) =
                find_action_run_by_node_name(conn, &issue_id, &node_name, exec_seq).await
            {
                return Ok(action_run.id);
            }
            Err(format!(
                "Node '{}' not found for issue {}/{}",
                node_name, project_key, number
            ))
        })
    })
    .await
}

pub(super) fn reject_query_params(resource_name: &str, params: &[QueryParam]) -> Option<String> {
    (!params.is_empty()).then(|| {
        format!(
            "Query parameters are not supported on {} resources: {}",
            resource_name,
            params
                .iter()
                .map(|param| param.key.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )
    })
}

pub(super) fn parse_optional_i64_param(
    params: &[QueryParam],
    key: &str,
) -> Result<Option<i64>, String> {
    find_query_value(params, key)
        .map(|value| {
            value
                .parse::<i64>()
                .map_err(|_| format!("Invalid integer for query parameter '{key}': {value}"))
        })
        .transpose()
}

pub(super) fn parse_optional_usize_param(
    params: &[QueryParam],
    key: &str,
) -> Result<Option<usize>, String> {
    find_query_value(params, key)
        .map(|value| {
            value
                .parse::<usize>()
                .map_err(|_| format!("Invalid integer for query parameter '{key}': {value}"))
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::resource_support::affordance::{
        affordance_for_kind, affordance_from_spec, affordance_spec_for_kind,
        pointer_affordance_block,
    };
    use cairn_core::internal::resource_support::home::{
        resolve_home_relative_against, resolve_home_suffix,
    };

    #[tokio::test]
    async fn read_resource_is_attributed_to_its_caller() {
        let db = cairn_core_base::storage::migrated_test_db("read-resource-caller.db").await;
        let line = line!() + 1;
        let read = read_resource(&db, |_conn| {
            Box::pin(std::future::pending::<Result<(), String>>())
        });
        let mut read = std::pin::pin!(read);
        assert!(futures_util::poll!(read.as_mut()).is_pending());
        let held = db.overdue_holders(
            std::time::Duration::ZERO,
            std::time::Duration::from_secs(60),
        );
        assert_eq!(held.len(), 1, "{held:?}");
        assert_eq!(
            (held[0].caller.file(), held[0].caller.line()),
            (file!(), line)
        );
    }

    #[tokio::test]
    async fn job_loaders_return_with_no_connection_live() {
        let db = cairn_core_base::storage::migrated_test_db("job-loaders-release.db").await;
        load_node_job(&db, "nope", 1, 1, "builder")
            .await
            .unwrap_err();
        assert_eq!(db.live_connections(), 0);
        load_task_job(&db, "nope", 1, 1, "builder", "review")
            .await
            .unwrap_err();
        assert_eq!(db.live_connections(), 0);
    }

    #[test]
    fn home_queue_always_names_the_runner_queue() {
        for home in [
            "cairn://p/cairn",
            "cairn://p/cairn/t/execution",
            "cairn://p/cairn/t/execution/task/t1",
            "cairn://p/cairn/7546/1/builder",
            "cairn://p/cairn/7546/1/builder/task/t1",
        ] {
            assert_eq!(
                resolve_home_relative_against(home, "cairn:~/queue").as_deref(),
                Some("cairn://p/cairn/queue")
            );
        }
    }

    #[test]
    fn attachments_resolve_against_the_homes_conversation_anchor() {
        for (home, expected) in [
            (
                "cairn://p/cairn/4647/1/builder",
                "cairn://p/cairn/4647/attachments",
            ),
            (
                "cairn://p/cairn/t/harness",
                "cairn://p/cairn/t/harness/attachments",
            ),
            ("cairn://p/cairn", "cairn://p/cairn/attachments"),
        ] {
            assert_eq!(
                resolve_home_relative_against(home, "cairn:~/attachments"),
                Some(expected.to_string()),
                "from {home}"
            );
            assert_eq!(
                resolve_home_relative_against(home, "cairn:~/attachments/3"),
                Some(format!("{expected}/3")),
                "from {home}"
            );
        }
    }

    #[test]
    fn project_relative_targets_resolve_from_any_run_home() {
        for home in ["cairn://p/cairn/4488/2/builder", "cairn://p/cairn"] {
            assert_eq!(
                resolve_home_relative_against(home, "cairn:@"),
                Some("cairn://p/cairn".to_string())
            );
            assert_eq!(
                resolve_home_relative_against(home, "cairn:@/issues?status=active"),
                Some("cairn://p/cairn/issues?status=active".to_string())
            );
            assert_eq!(
                resolve_home_relative_against(home, "cairn:@4321"),
                Some("cairn://p/cairn/4321".to_string())
            );
        }
    }

    #[test]
    fn project_relative_resolution_requires_a_canonical_project_home() {
        assert_eq!(
            resolve_home_relative_against("cairn://posts", "cairn:@"),
            None
        );
    }

    #[test]
    fn task_home_diff_projects_to_the_owning_node() {
        let home = "cairn://p/cairn/2691/1/builder/task/review";
        assert_eq!(
            resolve_home_suffix(home, "diff"),
            "cairn://p/cairn/2691/1/builder/diff"
        );
        assert_eq!(
            resolve_home_suffix(home, "diff?view=check"),
            "cairn://p/cairn/2691/1/builder/diff?view=check"
        );
        assert_eq!(
            resolve_home_suffix(home, "messages"),
            "cairn://p/cairn/2691/1/builder/task/review/messages"
        );
    }

    #[test]
    fn node_home_diff_stays_on_the_node() {
        assert_eq!(
            resolve_home_suffix("cairn://p/cairn/2691/1/builder", "diff?view=patch"),
            "cairn://p/cairn/2691/1/builder/diff?view=patch"
        );
    }

    #[test]
    fn a_block_with_no_fuller_form_has_no_pointer() {
        let affordance = cairn_common::read::Affordance::text(
            cairn_common::read::SegmentKind::Web,
            "## Web page\n- `full`\n",
        );
        assert!(pointer_affordance_block(&affordance).is_none());
    }

    #[test]
    fn a_schema_aware_artifact_points_at_its_own_full_block() {
        let schema = serde_json::json!({
            "type": "object",
            "required": ["title"],
            "properties": {
                "title": { "type": "string" },
                "scratch": { "type": "string" }
            }
        });
        let address = "cairn://p/cairn/42/1/builder/board";
        let spec = artifact_affordance_spec_with_schema(
            ResourceKind::NodeArtifact,
            Some("board"),
            None,
            &schema,
            None,
        )
        .expect("schema with properties yields a spec");
        let schema_affordance = affordance_from_spec(spec, address);
        assert_eq!(
            pointer_affordance_block(&schema_affordance).as_deref(),
            Some("\u{2014} ref: cairn://p/cairn/42/1/builder/board?affordance=full")
        );

        let static_spec =
            affordance_spec_for_kind(ResourceKind::NodeArtifact, None).expect("a contract");
        let static_affordance = affordance_from_spec(static_spec, address);
        assert_eq!(
            static_affordance.block,
            affordance_for_kind(ResourceKind::NodeArtifact)
        );
        assert_eq!(
            pointer_affordance_block(&static_affordance).as_deref(),
            Some("\u{2014} ref: cairn://help?kind=node-artifact")
        );

        let requested = cairn_common::read::Affordance {
            full_requested: true,
            ..static_affordance
        };
        assert!(pointer_affordance_block(&requested).is_none());
    }

    #[test]
    fn artifact_affordance_uses_schema_keys_not_generic_example() {
        let schema = serde_json::json!({
            "type": "object",
            "required": ["title"],
            "properties": {
                "title": { "type": "string" },
                "scratch": { "type": "string" },
                "action_items": { "type": "array" }
            }
        });
        let block = artifact_affordance_with_schema(
            ResourceKind::NodeArtifact,
            Some("board"),
            None,
            &schema,
        )
        .expect("a schema with properties yields a block");

        assert!(block.contains("target:\"cairn:~/board\""));
        assert!(block.contains("required `title(str)`"));

        let payload = block
            .split_once("mode:\"create\",payload:{")
            .and_then(|(_, rest)| rest.split_once('}'))
            .map(|(inner, _)| inner)
            .expect("create example must contain a payload object");
        assert!(payload.contains("title:"));
        assert!(
            !payload.contains("content:"),
            "schema-aware create example must not document undeclared keys: {payload}"
        );
        let declared = ["title", "scratch", "action_items"];
        for field in payload.split(',') {
            let key = field.split(':').next().unwrap_or("").trim();
            assert!(
                declared.contains(&key),
                "create example key `{key}` is not a schema property: {payload}"
            );
        }
    }

    #[test]
    fn artifact_affordance_falls_back_without_properties() {
        let schema = serde_json::json!({ "type": "object" });
        assert!(artifact_affordance_with_schema(
            ResourceKind::NodeArtifact,
            Some("board"),
            None,
            &schema
        )
        .is_none());
    }

    #[test]
    fn undeclared_artifact_offer_names_the_schema_it_borrows() {
        let schema = serde_json::json!({
            "type": "object",
            "required": ["title"],
            "properties": { "title": { "type": "string" } }
        });
        let borrowed = artifact_affordance_spec_with_schema(
            ResourceKind::NodeArtifact,
            Some("board"),
            Some("plan"),
            &schema,
            None,
        )
        .expect("a schema with properties yields a spec");
        let create = &borrowed.actions[0];
        create
            .guidance
            .as_deref()
            .expect("borrowed offer carries guidance");
    }
}
