use cairn_common::query::QueryParam;
use cairn_common::read::{Affordance, BodyFormat};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::resource_support::query::find_query_value;
use cairn_core_base::resource_support::sql_policy;
use cairn_core_base::resource_support::values::RenderedResource;
use cairn_core_base::threads::db_store::ThreadStore;
use cairn_core_base::threads::namespace::SqlSource;
use cairn_uri::CairnResource;

use super::sql_projection::{parse_db_sql_projection_with, DbSqlFormat};
use super::sql_read::{
    agent_sql_read, produce_sql_resource, sql_read_failure, wants_json, SqlResourceMode,
};

pub(crate) async fn require_installation_read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &str,
) -> Result<(), String> {
    use cairn_core_base::run_context::InstallationReadAccess;

    let reason = match orch.installation_read_access(request).await {
        Ok(
            InstallationReadAccess::DesktopOperator
            | InstallationReadAccess::BrowserOperator
            | InstallationReadAccess::PersonalWorkspace,
        ) => {
            return Ok(());
        }
        Ok(InstallationReadAccess::Project { .. }) => {
            "This caller represents a team project, not the installation operator.".to_owned()
        }
        Ok(InstallationReadAccess::EnrolledRemoteClient) => {
            "This read is not available through the enrolled remote client command surface."
                .to_owned()
        }
        Err(reason) => reason,
    };
    Err(format!(
        "{resource} is a cross-project record reserved for the installation operator. {reason}"
    ))
}

async fn app_row_read_is_enrolled_page(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<bool, String> {
    use cairn_common::protocol::DispatchOrigin;
    use cairn_core_base::run_context::{project_installation_read_access, InstallationReadAccess};

    if let Some(DispatchOrigin::EnrolledRemoteClient {
        page_project_id: Some(project_id),
        ..
    }) = &request.origin
    {
        if project_installation_read_access(&orch.db, project_id).await?
            == InstallationReadAccess::PersonalWorkspace
        {
            return Ok(true);
        }
        return Err(
            "This page belongs to a team project and cannot read the application database.".into(),
        );
    }
    require_installation_read(orch, request, "cairn://db").await?;
    Ok(false)
}

pub(super) async fn produce_db_sql_resource(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    params: &[QueryParam],
    affordance: Option<Affordance>,
) -> RenderedResource {
    let mode = match app_row_read_is_enrolled_page(orch, request).await {
        Ok(true) => SqlResourceMode::EnrolledPageApp,
        Ok(false) => SqlResourceMode::App,
        Err(reason) => return RenderedResource::failed(reason, affordance),
    };
    let read = agent_sql_read(orch, request, params).await;
    produce_sql_resource(
        orch.db.local.as_ref(),
        params,
        affordance,
        "cairn://db",
        mode,
        read,
        ReadLimits::for_request(request),
    )
    .await
}

pub(crate) async fn open_thread_store(
    orch: &Orchestrator,
    project: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<ThreadStore, String> {
    let routed = orch.db.for_project(project).await;
    let thread_id = crate::threads::resolve_thread_id(&routed, project, home)
        .await?
        .ok_or_else(|| format!("Thread '{}' not found in {project}", home.path()))?;
    ThreadStore::open(&routed, &thread_id).await
}

pub(super) async fn produce_thread_db_resource(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    home: &cairn_uri::ThreadHome,
    params: &[QueryParam],
    affordance: Option<Affordance>,
) -> RenderedResource {
    let json = wants_json(params);
    if let Some(sql) = find_query_value(params, "sql") {
        if let Err(refusal) = sql_policy::refuse_retired_rulings(sql) {
            return sql_read_failure(refusal, json, affordance);
        }
    }
    let db = match open_thread_store(orch, project, home).await {
        Ok(db) => db,
        Err(error) => return sql_read_failure(error, json, affordance),
    };
    let read = agent_sql_read(orch, request, params).await;
    let mut rendered = produce_sql_resource(
        &db,
        params,
        affordance,
        &cairn_uri::build_thread_db_uri(project, home),
        SqlResourceMode::Thread,
        read,
        ReadLimits::for_request(request),
    )
    .await;
    if !rendered.failed
        && find_query_value(params, "sql").is_none()
        && find_query_value(params, "table").is_none()
    {
        match thread_db_grant_overview(orch, &db, project, home).await {
            Ok(grants) if json => {
                if let Ok(mut document) =
                    serde_json::from_str::<serde_json::Value>(&rendered.content)
                {
                    document["grants"] = serde_json::json!(grants);
                    rendered.content = document.to_string();
                }
            }
            Ok(grants) if !grants.is_empty() => {
                rendered.content.push_str("\n\n## Write grants\n");
                for grant in grants {
                    let tables = grant["tables"].as_array().unwrap();
                    let tables = tables
                        .iter()
                        .map(|table| {
                            let missing = table["missing"].as_bool().unwrap_or(false);
                            format!(
                                "{}{}",
                                table["name"].as_str().unwrap_or_default(),
                                if missing { " (missing)" } else { "" }
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    rendered.content.push_str(&format!(
                        "\n- {}: {}; granted {} by {}; {} writes; last writer: {}\n",
                        grant["issue"].as_str().unwrap_or_default(),
                        tables,
                        grant["grantedAtLocal"].as_str().unwrap_or_default(),
                        grant["grantedBy"].as_str().unwrap_or_default(),
                        grant["writeCount"],
                        grant["lastWriter"].as_str().unwrap_or("none"),
                    ));
                }
            }
            Ok(_) => {}
            Err(error) if json => {
                if let Ok(mut document) =
                    serde_json::from_str::<serde_json::Value>(&rendered.content)
                {
                    document["grantsError"] = serde_json::json!(error);
                    rendered.content = document.to_string();
                }
            }
            Err(error) => rendered.content.push_str(&format!(
                "\n\n## Write grants\n\nUnable to inspect write grants: {error}\n"
            )),
        }
    }
    rendered
}

async fn thread_db_grant_overview(
    orch: &Orchestrator,
    store: &ThreadStore,
    project: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<Vec<serde_json::Value>, String> {
    let routed = orch.db.for_project(project).await;
    let thread_id = crate::threads::resolve_thread_id(&routed, project, home)
        .await?
        .ok_or_else(|| format!("Thread '{}' not found in {project}", home.path()))?;
    let project_id = routed
        .query_one(
            "SELECT project_id FROM threads WHERE id = ?1",
            (thread_id.clone(),),
            |row| Ok(row.get::<String>(0)?),
        )
        .await
        .map_err(|error| error.to_string())?;
    let grants = crate::thread_db_grants::live_on_thread(&orch.db.local, &project_id, &thread_id)
        .await
        .map_err(|error| error.to_string())?;
    thread_db_grant_documents(store, grants)
        .await
        .map_err(|error| error.to_string())
}

pub(super) async fn thread_db_grant_documents(
    store: &ThreadStore,
    grants: Vec<crate::thread_db_grants::DbGrant>,
) -> cairn_core_base::storage::DbResult<Vec<serde_json::Value>> {
    if grants.is_empty() {
        return Ok(Vec::new());
    }
    let scope = store.scope();
    store.db.read(move |conn| {
        let grants = grants.clone();
        Box::pin(async move {
        let mut result = Vec::with_capacity(grants.len());
        for grant in grants {
            let mut tables = Vec::with_capacity(grant.tables.len());
            for table in &grant.tables {
                let mut rows = scope.query(
                    conn,
                    "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1 COLLATE NOCASE",
                    (table.clone(),),
                ).await?;
                let missing = rows.next().await?.is_none();
                tables.push(serde_json::json!({"name": table, "missing": missing}));
            }
            let ids = serde_json::json!(grant.table_grant_ids.values().collect::<Vec<_>>()).to_string();
            let mut rows = scope.query(
                conn,
                "SELECT count(*) OVER (), node FROM _cairn_grant_writes WHERE grant_id IN (SELECT value FROM json_each(?1)) ORDER BY id DESC LIMIT 1",
                (ids,),
            ).await?;
            let (count, last_writer) = match rows.next().await? {
                Some(row) => (row.get::<i64>(0)?, row.get::<Option<String>>(1)?),
                None => (0, None),
            };
            result.push(serde_json::json!({
                "id": grant.id,
                "issue": grant.issue_uri,
                "tables": tables,
                "grantedAt": grant.granted_at,
                "grantedAtLocal": cairn_platform::clock::stamp(grant.granted_at),
                "grantedBy": grant.granted_by,
                "writeCount": count,
                "lastWriter": last_writer,
            }));
        }
        Ok(result)
    })}).await
}

pub(super) async fn produce_thread_db_schema_resource(
    orch: &Orchestrator,
    project: &str,
    home: &cairn_uri::ThreadHome,
    affordance: Option<Affordance>,
) -> RenderedResource {
    let db = match open_thread_store(orch, project, home).await {
        Ok(db) => db,
        Err(error) => return RenderedResource::failed(error, affordance),
    };
    match cairn_core_base::resource_support::sql_schema::render_source(&db).await {
        Ok(source) => RenderedResource::line(BodyFormat::Text, source, affordance, None, None),
        Err(error) => RenderedResource::failed(
            format!("Failed to inspect database schema: {error}"),
            affordance,
        ),
    }
}

pub(super) async fn produce_db_rows_resource(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    row: (&str, Option<&str>),
    params: &[QueryParam],
    affordance: Option<Affordance>,
    limits: ReadLimits,
) -> RenderedResource {
    use crate::db_rows::{produce, RowPointers, Store};
    let mut pointers = RowPointers::default();
    let mut rendered = match resource {
        CairnResource::ThreadDbTable { project, home, .. }
        | CairnResource::ThreadDbRow { project, home, .. } => {
            let root = cairn_uri::build_thread_db_uri(project, home);
            let db = match open_thread_store(orch, project, home).await {
                Ok(db) => db,
                Err(error) => return RenderedResource::failed(error, affordance),
            };
            let store = Store {
                db: &db,
                root,
                writable: true,
            };
            produce(
                &store,
                row,
                params,
                resource,
                affordance,
                limits,
                &mut pointers,
            )
            .await
        }
        _ => {
            if let Err(reason) = app_row_read_is_enrolled_page(orch, request).await {
                return RenderedResource::failed(reason, affordance);
            }
            let store = Store {
                db: orch.db.local.as_ref(),
                root: "cairn://db".to_string(),
                writable: false,
            };
            produce(
                &store,
                row,
                params,
                resource,
                affordance,
                limits,
                &mut pointers,
            )
            .await
        }
    };
    if !pointers.spellings.is_empty() || pointers.incomplete {
        let home = match resource {
            CairnResource::ThreadDbRow { project, home, .. } => {
                Some(cairn_uri::build_thread_uri(project, home))
            }
            _ => None,
        };
        let project = if let Some(id) = pointers.project_id.take() {
            orch.db
                .local
                .read(move |conn| {
                    Box::pin(async move {
                        let mut rows = conn
                            .query("SELECT key FROM projects WHERE id = ?1", (id,))
                            .await?;
                        let key = match rows.next().await? {
                            Some(row) => Some(row.get::<String>(0)?),
                            None => None,
                        };
                        Ok(key)
                    })
                })
                .await
                .ok()
                .flatten()
                .map(|key| format!("cairn://p/{key}"))
        } else {
            None
        };
        rendered.content.push_str(
            &crate::status::pointer_suffix(
                orch,
                request,
                home.as_deref(),
                project.as_deref(),
                pointers,
            )
            .await,
        );
    }
    rendered
}

pub(super) async fn produce_dev_db_sql_resource(
    params: &[QueryParam],
    affordance: Option<Affordance>,
    limits: ReadLimits,
) -> RenderedResource {
    use crate::dev_instances;

    if find_query_value(params, "sql").is_none() {
        return RenderedResource::line(
            BodyFormat::Markdown,
            dev_instances::render_listing().await,
            affordance,
            None,
            None,
        );
    }
    let projection = match parse_db_sql_projection_with(params, &["at"], "cairn://dev/db", limits) {
        Ok(projection) => projection,
        Err(error) => return RenderedResource::failed(error, affordance),
    };
    if projection.format == DbSqlFormat::Json {
        return RenderedResource::failed(
            "cairn://dev/db does not support format=json; query cairn://db on the selected dev instance directly"
                .to_string(),
            affordance,
        );
    }
    let instance = match dev_instances::resolve_instance(find_query_value(params, "at")).await {
        Ok(instance) => instance,
        Err(error) => return RenderedResource::failed(error.message(), affordance),
    };
    match dev_instances::query_db(
        &instance,
        &projection.sql,
        projection.offset,
        projection.limit,
        projection.allow_scan,
    )
    .await
    {
        Ok(body) => RenderedResource::line(BodyFormat::Markdown, body, affordance, None, None),
        Err(error) => RenderedResource::failed(error, affordance),
    }
}

pub(super) async fn produce_dev_collection_resource(
    affordance: Option<Affordance>,
) -> RenderedResource {
    RenderedResource::line(
        BodyFormat::Markdown,
        crate::dev_instances::render_collection().await,
        affordance,
        None,
        None,
    )
}

pub(super) async fn produce_dev_pid_resource(
    params: &[QueryParam],
    affordance: Option<Affordance>,
) -> RenderedResource {
    match crate::dev_instances::render_pids(find_query_value(params, "at")).await {
        Ok(body) => RenderedResource::line(BodyFormat::Markdown, body, affordance, None, None),
        Err(error) => RenderedResource::failed(error, affordance),
    }
}
