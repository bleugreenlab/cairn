use cairn_db::turso::params;
use cairn_uri::{build_node_page_uri, build_node_uri, CairnResource, NodeAddress};
use serde_json::Value;

use super::data::{output_name, validate, validate_page_name, DEFAULT_ENTRY, PAGE_ARTIFACT_TYPE};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::bundle::compose;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageAddress {
    pub project: String,
    pub number: i32,
    pub exec_seq: i32,
    pub node_id: String,
    pub name: String,
}

impl PageAddress {
    pub fn from_resource(resource: &CairnResource) -> Option<Self> {
        match resource {
            CairnResource::NodePage {
                project,
                number,
                exec_seq,
                node_id,
                name,
            }
            | CairnResource::NodePageLog {
                project,
                number,
                exec_seq,
                node_id,
                name,
            } => Some(Self {
                project: project.clone(),
                number: *number,
                exec_seq: *exec_seq,
                node_id: node_id.clone(),
                name: name.clone(),
            }),
            _ => None,
        }
    }

    pub fn parse(uri: &str) -> Result<Self, String> {
        let refusal = || {
            format!("`{uri}` is not a canonical page URI (cairn://p/PROJECT/t/THREAD/pages/NAME)")
        };
        let resource = cairn_uri::parse_uri(uri.trim()).ok_or_else(refusal)?;
        let resource = cairn_uri::delegate_thread_descendant(resource)?;
        match resource {
            CairnResource::NodePage { .. } => Self::from_resource(&resource).ok_or_else(refusal),
            _ => Err(refusal()),
        }
    }

    pub(crate) fn uri(&self) -> String {
        build_node_page_uri(
            &self.project,
            self.number,
            self.exec_seq,
            &self.node_id,
            &self.name,
        )
    }

    pub(crate) fn home_uri(&self) -> String {
        build_node_uri(&self.project, self.number, self.exec_seq, &self.node_id)
    }

    pub(crate) fn thread_home(&self) -> Option<cairn_uri::ThreadHome> {
        match NodeAddress::new(self.number, self.exec_seq, &self.node_id) {
            NodeAddress::Thread { home } => Some(home),
            NodeAddress::Node { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageOwner {
    Thread { thread_id: String },
    Node { job_id: String },
}

impl PageOwner {
    fn scope(&self) -> (String, String) {
        match self {
            Self::Thread { thread_id } => (
                format!(
                    "j.thread_id = ?1 AND {}",
                    cairn_core::threads::SESSION_JOB_SHAPE
                ),
                thread_id.clone(),
            ),
            Self::Node { job_id } => ("a.job_id = ?1".to_string(), job_id.clone()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PageRow {
    pub id: String,
    pub job_id: String,
    pub version: i32,
    pub parent_version_id: Option<String>,
    pub data: Value,
    pub created_at: i64,
    pub updated_at: i64,
}

const ROW_COLUMNS: &str =
    "a.id, a.job_id, a.version, a.parent_version_id, a.data, a.created_at, a.updated_at";

fn page_row(row: &cairn_db::turso::Row) -> DbResult<PageRow> {
    let data = row.text(4)?;
    Ok(PageRow {
        id: row.text(0)?,
        job_id: row.text(1)?,
        version: row.i64(2)? as i32,
        parent_version_id: row.opt_text(3)?,
        data: serde_json::from_str(&data)
            .map_err(|error| DbError::Row(format!("stored page data is not JSON: {error}")))?,
        created_at: row.i64(5)?,
        updated_at: row.i64(6)?,
    })
}

async fn resolve_owner_conn(
    conn: &cairn_db::storage::TrackedConnection,
    address: &PageAddress,
) -> DbResult<Result<PageOwner, String>> {
    match address.thread_home() {
        Some(thread) => {
            match cairn_core::internal::threads::thread_id_for_coordinate_conn(
                conn,
                &address.project,
                &thread,
            )
            .await
            {
                Ok(thread_id) => Ok(Ok(PageOwner::Thread { thread_id })),
                Err(DbError::Internal(message)) => Ok(Err(message)),
                Err(error) => Err(error),
            }
        }
        None => Ok(
            cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
                conn,
                &address.project,
                address.number,
                address.exec_seq,
                &address.node_id,
                None,
            )
            .await?
            .map(|job_id| PageOwner::Node { job_id })
            .ok_or_else(|| format!("No node found at {}", address.home_uri())),
        ),
    }
}

async fn page_row_conn(
    conn: &cairn_db::storage::TrackedConnection,
    owner: &PageOwner,
    name: &str,
    version: Option<i32>,
) -> DbResult<Option<PageRow>> {
    let (clause, scope) = owner.scope();
    let output = output_name(name);
    let sql = format!(
        "SELECT {ROW_COLUMNS} FROM artifacts a JOIN jobs j ON j.id = a.job_id
         WHERE {clause} AND a.artifact_type = '{PAGE_ARTIFACT_TYPE}' AND a.output_name = ?2 {}
         ORDER BY a.version DESC, a.created_at DESC LIMIT 1",
        if version.is_some() {
            "AND a.version = ?3"
        } else {
            ""
        }
    );
    let mut rows = match version {
        Some(version) => conn.query(&sql, params![scope, output, version]).await?,
        None => conn.query(&sql, params![scope, output]).await?,
    };
    rows.next().await?.map(|row| page_row(&row)).transpose()
}

pub async fn load_page(
    db: &LocalDb,
    address: &PageAddress,
    version: Option<i32>,
) -> Result<Option<(PageOwner, PageRow)>, String> {
    let address = address.clone();
    db.read(move |conn| {
        let address = address.clone();
        Box::pin(async move {
            let owner = match resolve_owner_conn(conn, &address).await? {
                Ok(owner) => owner,
                Err(message) => return Ok(Err(message)),
            };
            let row = page_row_conn(conn, &owner, &address.name, version).await?;
            Ok(Ok(row.map(|row| (owner, row))))
        })
    })
    .await
    .map_err(|error| format!("Failed to load page: {error}"))?
}

pub async fn named_artifact_for_job(
    db: &LocalDb,
    job_id: &str,
    output_name: &str,
) -> Result<Option<cairn_core::models::Artifact>, String> {
    if let Some(name) = output_name.strip_prefix("pages/") {
        let (job, name) = (job_id.to_string(), name.to_string());
        let newest = db
            .read(move |conn| {
                let (job, name) = (job.clone(), name.clone());
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            &format!(
                                "SELECT j.thread_id FROM jobs j
                                 WHERE j.id = ?1 AND j.thread_id IS NOT NULL
                                   AND {}",
                                cairn_core::threads::SESSION_JOB_SHAPE
                            ),
                            params![job.as_str()],
                        )
                        .await?;
                    let Some(thread_id) = rows.next().await?.map(|row| row.text(0)).transpose()?
                    else {
                        return Ok(None);
                    };
                    let owner = PageOwner::Thread { thread_id };
                    Ok(page_row_conn(conn, &owner, &name, None)
                        .await?
                        .map(|row| row.id))
                })
            })
            .await
            .map_err(|error| format!("Failed to resolve the thread's page: {error}"))?;
        if let Some(artifact_id) = newest {
            return cairn_core::artifacts::queries::get(db, &artifact_id)
                .await
                .map(Some);
        }
    }
    cairn_core::artifacts::queries::get_named(db, job_id, output_name).await
}

pub(crate) async fn list_owner_pages(
    db: &LocalDb,
    address: &PageAddress,
) -> Result<(PageOwner, Vec<(String, PageRow)>), String> {
    let address = address.clone();
    db.read(move |conn| {
        let address = address.clone();
        Box::pin(async move {
            let owner = match resolve_owner_conn(conn, &address).await? {
                Ok(owner) => owner,
                Err(message) => return Ok(Err(message)),
            };
            let (clause, scope) = owner.scope();
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT {ROW_COLUMNS}, a.output_name FROM artifacts a
                         JOIN jobs j ON j.id = a.job_id
                         WHERE {clause} AND a.artifact_type = '{PAGE_ARTIFACT_TYPE}'
                           AND a.output_name LIKE 'pages/%'
                         ORDER BY a.output_name, a.version DESC, a.created_at DESC"
                    ),
                    params![scope],
                )
                .await?;
            let mut pages: Vec<(String, PageRow)> = Vec::new();
            while let Some(row) = rows.next().await? {
                let output = row.text(7)?;
                let name = output.trim_start_matches("pages/").to_string();
                if pages.last().is_some_and(|(last, _)| *last == name) {
                    continue;
                }
                pages.push((name, page_row(&row)?));
            }
            Ok(Ok((owner, pages)))
        })
    })
    .await
    .map_err(|error| format!("Failed to load pages: {error}"))?
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageWriter {
    pub job_id: String,
}

async fn may_write_conn(
    conn: &cairn_db::storage::TrackedConnection,
    owner: &PageOwner,
    writer: &PageWriter,
) -> DbResult<bool> {
    let job_id = &writer.job_id;
    let (sql, owner_key) = match owner {
        PageOwner::Thread { thread_id } => (
            "SELECT 1 FROM jobs WHERE id = ?1 AND thread_id = ?2",
            thread_id,
        ),
        PageOwner::Node { job_id: node } => (
            "SELECT 1 FROM jobs WHERE id = ?1 AND (id = ?2 OR parent_job_id = ?2)",
            node,
        ),
    };
    let mut rows = conn
        .query(sql, params![job_id.as_str(), owner_key.as_str()])
        .await?;
    Ok(rows.next().await?.is_some())
}

fn not_the_owner(address: &PageAddress) -> String {
    format!(
        "{} is not this run's to write. A page reads with its owner's authority, so only its \
         owning thread (or, for a draft, its own issue node) writes it. Send the page's source to \
         the owner and let it write the page.",
        address.uri()
    )
}

fn refuse_draft_thread_db(address: &PageAddress, page: &Value) -> Result<(), String> {
    if address.thread_home().is_some() {
        return Ok(());
    }
    if !super::data::write_scopes(page).is_empty() {
        return Err(
            "a draft page cannot write; its thread adopts it first. Remove manifest.writes from the draft"
                .to_string(),
        );
    }
    if page.get("badge").is_some() {
        return Err(
            "a draft page has no thread database for a badge to count; its thread adopts it first. Remove badge from the draft"
                .to_string(),
        );
    }
    Ok(())
}

struct StoredPage {
    row: PageRow,
    draft: bool,
}

#[derive(Clone, Copy)]
enum PageStoreIntent<'a> {
    Agent {
        writer: &'a PageWriter,
        is_patch: bool,
    },
    OperatorCreate(&'a super::PageOperator),
}

async fn store_conn(
    conn: &cairn_db::storage::TrackedConnection,
    address: &PageAddress,
    intent: PageStoreIntent<'_>,
    payload: &Value,
    written_at_commit: Option<&str>,
) -> DbResult<Result<StoredPage, String>> {
    let owner = match resolve_owner_conn(conn, address).await? {
        Ok(owner) => owner,
        Err(message) => return Ok(Err(message)),
    };
    let is_patch = match intent {
        PageStoreIntent::Agent { writer, is_patch } => {
            if !may_write_conn(conn, &owner, writer).await? {
                return Ok(Err(not_the_owner(address)));
            }
            is_patch
        }
        PageStoreIntent::OperatorCreate(_) => false,
    };
    let latest = page_row_conn(conn, &owner, &address.name, None).await?;
    if let PageStoreIntent::OperatorCreate(operator) = intent {
        if latest.is_some() {
            return Ok(Err(format!(
                "A page named `{}` already exists in this thread. Choose another title.",
                address.name
            )));
        }
        if !matches!(owner, PageOwner::Thread { .. }) {
            return Ok(Err("An inline page can only be saved to its thread.".into()));
        }
        log::debug!("Inline page create requested by {:?}", operator.actor);
    }
    let page = match compose(
        latest.as_ref().map(|row| &row.data),
        payload,
        is_patch,
        DEFAULT_ENTRY,
    )
    .and_then(|page| validate(&page).map(|()| page))
    .and_then(|page| refuse_draft_thread_db(address, &page).map(|()| page))
    {
        Ok(page) => page,
        Err(message) => return Ok(Err(message)),
    };
    let (job_id, draft) = match &owner {
        PageOwner::Thread { thread_id } => (
            cairn_core::threads::ensure_thread_session_conn(conn, thread_id, None).await?,
            false,
        ),
        PageOwner::Node { job_id } => (job_id.clone(), true),
    };
    let version = latest.as_ref().map_or(1, |row| row.version + 1);
    let parent_version_id = latest.map(|row| row.id);
    let now = chrono::Utc::now().timestamp();
    let id = cairn_common::ids::mint_child(&job_id);
    let data = serde_json::to_string(&page)
        .map_err(|error| DbError::Internal(format!("page data does not serialize: {error}")))?;
    conn.execute(
        "INSERT INTO artifacts (
             id, job_id, artifact_type, schema_version, data, version,
             parent_version_id, output_name, confirmed, created_at, updated_at, written_at_commit
         ) VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?7, 1, ?8, ?8, ?9)",
        params![
            id.as_str(),
            job_id.as_str(),
            PAGE_ARTIFACT_TYPE,
            data.as_str(),
            version,
            parent_version_id.as_deref(),
            output_name(&address.name).as_str(),
            now,
            written_at_commit
        ],
    )
    .await?;
    let _ = cairn_db::stored_status::notifications::artifact_version_written(conn, &id).await?;
    Ok(Ok(StoredPage {
        row: PageRow {
            id,
            job_id,
            version,
            parent_version_id,
            data: page,
            created_at: now,
            updated_at: now,
        },
        draft,
    }))
}

async fn page_versions_conn(
    conn: &cairn_db::storage::TrackedConnection,
    address: &PageAddress,
    writer: &PageWriter,
) -> DbResult<Result<Vec<(String, String)>, String>> {
    let owner = match resolve_owner_conn(conn, address).await? {
        Ok(owner) => owner,
        Err(message) => return Ok(Err(message)),
    };
    if !may_write_conn(conn, &owner, writer).await? {
        return Ok(Err(not_the_owner(address)));
    }
    let (clause, scope) = owner.scope();
    let mut rows = conn
        .query(
            &format!(
                "SELECT a.id, a.job_id FROM artifacts a JOIN jobs j ON j.id = a.job_id
                 WHERE {clause} AND a.artifact_type = '{PAGE_ARTIFACT_TYPE}' AND a.output_name = ?2
                 ORDER BY a.version DESC, a.created_at DESC"
            ),
            params![scope, output_name(&address.name)],
        )
        .await?;
    let mut versions = Vec::new();
    while let Some(row) = rows.next().await? {
        versions.push((row.text(0)?, row.text(1)?));
    }
    if versions.is_empty() {
        return Ok(Err(format!(
            "There is no page `{}` at {}",
            address.name,
            address.uri()
        )));
    }
    Ok(Ok(versions))
}

pub async fn delete_page(
    orch: &Orchestrator,
    address: &PageAddress,
    writer: &PageWriter,
    dry_run: bool,
) -> Result<String, String> {
    validate_page_name(&address.name)?;
    let db = orch.db.for_project(&address.project).await;
    let uri = address.uri();
    let (address_in, writer_in) = (address.clone(), writer.clone());
    let versions = if dry_run {
        db.read(move |conn| {
            let (address, writer) = (address_in.clone(), writer_in.clone());
            Box::pin(async move { page_versions_conn(conn, &address, &writer).await })
        })
        .await
    } else {
        db.write(move |conn| {
            let (address, writer) = (address_in.clone(), writer_in.clone());
            Box::pin(async move {
                let versions = match page_versions_conn(conn, &address, &writer).await? {
                    Ok(versions) => versions,
                    Err(message) => return Ok(Err(message)),
                };
                let output = output_name(&address.name);
                let jobs: std::collections::BTreeSet<&str> =
                    versions.iter().map(|(_, job)| job.as_str()).collect();
                for job_id in jobs {
                    let _ = cairn_db::stored_status::executions::artifact_chain_removing(
                        conn, job_id, &output,
                    )
                    .await?;
                }
                // WHY: Delete children before their parent versions to satisfy the artifact foreign key.
                for (id, _) in &versions {
                    conn.execute("DELETE FROM artifacts WHERE id = ?1", params![id.as_str()])
                        .await?;
                }
                Ok(Ok(versions))
            })
        })
        .await
    }
    .map_err(|error| format!("Failed to delete page: {error}"))??;
    let count = versions.len();
    let noun = if count == 1 { "version" } else { "versions" };
    if dry_run {
        return Ok(format!(
            "Would delete page {uri}: its {count} {noun} and its call log"
        ));
    }
    if let Err(error) = super::log::delete(&orch.db.local, &uri).await {
        log::warn!("page {uri} was deleted but its call log was not: {error}");
    }
    let mut announced = std::collections::HashSet::new();
    for (id, job_id) in &versions {
        if announced.insert(job_id.as_str()) {
            orch.notifier.artifact_deleted(&db, job_id, id).await;
        }
    }
    log::info!("Page deleted: uri={uri}, versions={count}");
    Ok(format!(
        "Deleted page {uri}: removed its {count} {noun} and its call log, and its tab closes."
    ))
}

pub async fn write_page(
    orch: &Orchestrator,
    address: &PageAddress,
    writer: &PageWriter,
    payload: &Value,
    is_patch: bool,
    dry_run: bool,
) -> Result<String, String> {
    validate_page_name(&address.name)?;
    let db = orch.db.for_project(&address.project).await;
    let uri = address.uri();
    if dry_run {
        let (address_in, writer_in) = (address.clone(), writer.clone());
        let allowed = db
            .read(move |conn| {
                let (address, writer) = (address_in.clone(), writer_in.clone());
                Box::pin(async move {
                    Ok(match resolve_owner_conn(conn, &address).await? {
                        Ok(owner) => Ok(may_write_conn(conn, &owner, &writer).await?),
                        Err(message) => Err(message),
                    })
                })
            })
            .await
            .map_err(|error| format!("Failed to resolve the page's owner: {error}"))??;
        if !allowed {
            return Err(not_the_owner(address));
        }
        let base = load_page(&db, address, None)
            .await?
            .map(|(_, row)| row.data);
        let page = compose(base.as_ref(), payload, is_patch, DEFAULT_ENTRY)?;
        validate(&page)?;
        refuse_draft_thread_db(address, &page)?;
        let verb = if is_patch { "patch" } else { "write" };
        return Ok(format!("Would {verb} page {uri}"));
    }

    let written_at_commit = if address.thread_home().is_none() {
        let (address_in, writer_in) = (address.clone(), writer.clone());
        let job_id = db
            .read(move |conn| {
                let (address, writer) = (address_in.clone(), writer_in.clone());
                Box::pin(async move {
                    let owner = match resolve_owner_conn(conn, &address).await? {
                        Ok(owner) => owner,
                        Err(message) => return Ok(Err(message)),
                    };
                    if !may_write_conn(conn, &owner, &writer).await? {
                        return Ok(Err(not_the_owner(&address)));
                    }
                    Ok(Ok(match owner {
                        PageOwner::Node { job_id } => Some(job_id),
                        PageOwner::Thread { .. } => None,
                    }))
                })
            })
            .await
            .map_err(|error| format!("Failed to resolve the page's owner: {error}"))??;
        match job_id {
            Some(job_id) => cairn_core::artifacts::written_at_commit(orch, &db, &job_id).await,
            None => None,
        }
    } else {
        None
    };
    let (address_in, writer_in, payload_in) = (address.clone(), writer.clone(), payload.clone());
    let stored = db
        .write(move |conn| {
            let (address, writer, payload) =
                (address_in.clone(), writer_in.clone(), payload_in.clone());
            let written_at_commit = written_at_commit.clone();
            Box::pin(async move {
                store_conn(
                    conn,
                    &address,
                    PageStoreIntent::Agent {
                        writer: &writer,
                        is_patch,
                    },
                    &payload,
                    written_at_commit.as_deref(),
                )
                .await
            })
        })
        .await
        .map_err(|error| format!("Failed to store page: {error}"))??;

    let row = &stored.row;
    notify_page_written(orch, &db, address, row).await;

    let verb = if is_patch { "patched" } else { "wrote" };
    let mut summary = format!(
        "Page {verb} ({uri}, version {}). An open facet remounts on this version; runtime errors and refusals its frames report land at {uri}/log.",
        row.version
    );
    if stored.draft {
        summary.push_str(
            " This page is a draft on an issue node: it renders on the node and is never listed in the project's Pages index.",
        );
    }
    Ok(summary)
}

async fn notify_page_written(
    orch: &Orchestrator,
    db: &LocalDb,
    address: &PageAddress,
    row: &PageRow,
) {
    let uri = address.uri();
    let artifact = cairn_core::models::Artifact {
        id: row.id.clone(),
        job_id: Some(row.job_id.clone()),
        artifact_type: PAGE_ARTIFACT_TYPE.to_string(),
        schema_version: 1,
        data: row.data.clone(),
        version: row.version,
        parent_version_id: row.parent_version_id.clone(),
        output_name: Some(output_name(&address.name)),
        created_at: row.created_at,
        updated_at: row.updated_at,
        seen_at: None,
        confirmed: true,
    };
    orch.notifier.artifact(db, &artifact).await;
    log::info!(
        "Page written: uri={uri}, job_id={}, version={}",
        row.job_id,
        row.version
    );
}

pub async fn inline_page_save(
    orch: &Orchestrator,
    project_id: &str,
    thread: &str,
    title: &str,
    source: &str,
    operator: &super::PageOperator,
) -> Result<String, super::PageCallError> {
    use super::PageCallError;

    let (project, home) = super::read::resolve_inline_thread(orch, project_id, thread).await?;
    let thread = cairn_uri::build_thread_uri(&project, &home);
    let normalized = cairn_config::slugify_resource_segment(title);
    let name = normalized
        .get(..normalized.len().min(63))
        .unwrap_or("")
        .trim_end_matches('-');
    if name.is_empty() {
        return Err(PageCallError::BadRequest(
            "Enter a title containing at least one letter A–Z or digit.".into(),
        ));
    }
    validate_page_name(name).map_err(PageCallError::BadRequest)?;
    let address =
        PageAddress::parse(&format!("{thread}/pages/{name}")).map_err(PageCallError::BadRequest)?;
    let db = orch.db.for_project(&project).await;
    let payload = serde_json::json!({
        "title": title.trim(),
        "files": { (DEFAULT_ENTRY): source },
    });
    let address_in = address.clone();
    let operator = operator.clone();
    let stored = db
        .write(move |conn| {
            let (address, payload, operator) =
                (address_in.clone(), payload.clone(), operator.clone());
            Box::pin(async move {
                store_conn(
                    conn,
                    &address,
                    PageStoreIntent::OperatorCreate(&operator),
                    &payload,
                    None,
                )
                .await
            })
        })
        .await
        .map_err(|error| PageCallError::Failed(format!("Failed to store page: {error}")))?
        .map_err(PageCallError::BadRequest)?;
    notify_page_written(orch, &db, &address, &stored.row).await;
    Ok(address.uri())
}
