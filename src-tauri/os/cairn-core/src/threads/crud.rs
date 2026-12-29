use crate::error::CairnError;
use crate::models::{CreateThread, Thread, UpdateThread};
use cairn_common::ids;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_core_base::threads::queries::{get, get_conn, home_of, list_children_conn};
use cairn_db::turso::params;
use cairn_uri::thread_name::validate_thread_name;

pub(crate) fn closed_parent_refusal(parent: &str) -> String {
    format!(
        "thread '{parent}' is closed, so it takes no child threads: reopen it first. A child thread works inside its parent's charter, and closing a parent closes its children."
    )
}

pub(super) async fn touch_hierarchy_conn(
    conn: &cairn_db::storage::TrackedConnection,
    parent_id: &str,
) -> DbResult<()> {
    conn.execute(
        "UPDATE threads SET hierarchy_revision = hierarchy_revision + 1 WHERE id = ?1",
        params![parent_id],
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadEditor {
    Operator,
    Agent,
}

pub async fn update_with_lifecycle(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    mut input: UpdateThread,
    editor: ThreadEditor,
) -> Result<ThreadUpdate, CairnError> {
    if let Some(requested) = input.model.take() {
        input.model = Some(
            resolve_thread_model(
                orch,
                db,
                &input.id,
                Some(requested.backend.as_str()),
                requested.model.as_str(),
            )
            .await?,
        );
    }
    let selection = input.model.clone();
    let outcome = update_by(db, input, editor).await?;
    if outcome.thread.status == crate::models::ThreadStatus::Closed
        && outcome.previous.status != crate::models::ThreadStatus::Closed
    {
        crate::node_scratch::lifecycle::close_for_thread(orch, &outcome.thread.id).await;
        crate::scratch::residences::end_thread(orch, db, &outcome.thread.id).await;
        crate::authorization::prompts::moot_forwards_of_closed_thread(orch, db, &outcome.thread.id)
            .await;
        for (_, child) in &outcome.closed_children {
            crate::node_scratch::lifecycle::close_for_thread(orch, &child.id).await;
            crate::scratch::residences::end_thread(orch, db, &child.id).await;
            crate::authorization::prompts::moot_forwards_of_closed_thread(orch, db, &child.id)
                .await;
        }
    }
    if outcome.thread.status.is_active() && !outcome.previous.status.is_active() {
        crate::routes::rearm_held_wakes(
            orch,
            &cairn_attention::wakes::StableRecipient::Thread(outcome.thread.id.clone()),
        )
        .await;
    }
    if let Some(selection) = selection {
        let session_job_id = session_job_id(db, &outcome.thread.id)
            .await?
            .ok_or_else(|| {
                CairnError::Internal("thread has no session job after model edit".into())
            })?;
        crate::execution::jobs::seat_job_selection(orch, &session_job_id, &selection)
            .await
            .map_err(CairnError::Internal)?;
        crate::execution::provider_change::apply_for_job(
            orch,
            db,
            &session_job_id,
            &selection.backend,
            crate::sessions::queries::JobModelUpdate::AlreadySeated(selection.model.as_str()),
        )
        .await
        .map_err(CairnError::Internal)?;
    }
    Ok(outcome)
}

#[doc(hidden)]
pub async fn session_job_id(db: &LocalDb, thread_id: &str) -> Result<Option<String>, CairnError> {
    let thread_id = thread_id.to_string();
    Ok(db
        .read(move |conn| {
            let thread_id = thread_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        &format!(
                            "SELECT j.id FROM jobs j
                             WHERE j.thread_id = ?1 AND {}
                             ORDER BY j.created_at DESC, j.rowid DESC LIMIT 1",
                            super::SESSION_JOB_SHAPE
                        ),
                        params![thread_id],
                    )
                    .await?;
                rows.next().await?.map(|row| row.text(0)).transpose()
            })
        })
        .await?)
}

pub async fn resolve_thread_model(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    thread_id: &str,
    provider: Option<&str>,
    requested: &str,
) -> Result<crate::models::ModelSelection, CairnError> {
    let project_id = get(db, thread_id).await?.map(|thread| thread.project_id);
    resolve_model_for_project(orch, project_id.as_deref(), provider, requested)
}

pub(crate) fn resolve_model_for_project(
    orch: &crate::orchestrator::Orchestrator,
    project_id: Option<&str>,
    provider: Option<&str>,
    requested: &str,
) -> Result<crate::models::ModelSelection, CairnError> {
    let provider = provider.filter(|provider| !provider.is_empty());
    let resolved = crate::execution::provider_change::resolve_model_edit(
        orch, project_id, provider, requested,
    )
    .map_err(CairnError::Internal)?;
    let inferred = crate::backends::resolved_backend_for_model(resolved.model.as_str());
    if inferred != resolved.backend && !names_provider(provider, requested, &resolved.backend) {
        return Err(CairnError::Internal(format!(
            "'{requested}' resolves to {provider}'s '{native}', whose name does not say \
             which provider runs it; name the provider with the model, as \
             {{backend: \"{provider}\", model: \"{native}\"}}",
            requested = requested.trim(),
            provider = resolved.backend,
            native = resolved.model,
        )));
    }
    Ok(resolved)
}

const PLACEHOLDER_PREFIX: &str = "thread-";

async fn allocate_placeholder_name(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    now: i64,
) -> DbResult<String> {
    let mut rows = conn
        .query(
            "SELECT next_thread_number FROM projects WHERE id = ?1",
            params![project_id],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row(format!("project not found: {project_id}")))?;
    let mut next = row.opt_i64(0)?.unwrap_or(1).max(1);

    let mut rows = conn
        .query(
            "SELECT name FROM threads WHERE project_id = ?1 AND name GLOB 'thread-[0-9]*'",
            params![project_id],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        let name = row.text(0)?;
        let suffix = match name.strip_prefix(PLACEHOLDER_PREFIX) {
            Some(suffix) if suffix.bytes().all(|byte| byte.is_ascii_digit()) => suffix,
            _ => continue,
        };
        if let Ok(taken) = suffix.parse::<i64>() {
            next = next.max(taken + 1);
        }
    }

    conn.execute(
        "UPDATE projects SET next_thread_number = ?1, updated_at = ?2 WHERE id = ?3",
        params![next + 1, now, project_id],
    )
    .await?;
    Ok(format!("{PLACEHOLDER_PREFIX}{next}"))
}

pub async fn create_with_admission(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    mut input: CreateThread,
) -> Result<Thread, CairnError> {
    if let Some(requested) = input.model.take() {
        let provider = Some(requested.backend.as_str()).filter(|backend| !backend.is_empty());
        input.model = Some(resolve_model_for_project(
            orch,
            Some(&input.project_id),
            provider,
            requested.model.as_str(),
        )?);
    }
    let host = prepare_host(orch, db, &input).await?;
    let thread = create_prepared(
        db,
        input,
        Birth {
            host,
            ..Birth::default()
        },
    )
    .await?;
    super::route_initial_provider(orch, &thread.id).await;
    Ok(thread)
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Birth {
    pub id: Option<String>,
    pub refuse_former_address: bool,
    pub root: bool,
    pub host: Option<crate::execution::jobs::PreparedHost>,
}

pub(crate) async fn prepare_host(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    input: &CreateThread,
) -> Result<Option<crate::execution::jobs::PreparedHost>, CairnError> {
    let Some(selection) = input.model.as_ref() else {
        return Ok(None);
    };
    if crate::backends::resolved_backend_for_model(selection.model.as_str()) == selection.backend {
        return Ok(None);
    }
    let agent = super::resolve_thread_definition(input.definition.as_deref())
        .map_err(CairnError::Internal)?
        .agent;
    crate::execution::jobs::prepare_thread_host(orch, db, &input.project_id, &agent, selection)
        .await
        .map(Some)
        .map_err(|error| {
            CairnError::Internal(format!(
                "could not seat {}/{} as the new thread's model: {error}",
                selection.backend, selection.model
            ))
        })
}

fn names_provider(provider: Option<&str>, requested: &str, backend: &str) -> bool {
    provider == Some(backend)
        || requested
            .trim()
            .split_once('/')
            .is_some_and(|(qualifier, _)| qualifier.eq_ignore_ascii_case(backend))
}

pub async fn create(db: &LocalDb, input: CreateThread) -> Result<Thread, CairnError> {
    create_prepared(db, input, Birth::default()).await
}

pub(crate) fn validate_create(input: &CreateThread) -> Result<(), CairnError> {
    if let Some(name) = input.name.as_deref() {
        if input.parent_thread_id.is_some() {
            cairn_uri::thread_name::validate_child_thread_name(name)
        } else {
            validate_thread_name(name)
        }
        .map_err(CairnError::Internal)?;
        super::root::refuse_name(name).map_err(CairnError::Internal)?;
    }
    if input.parent_thread_id.is_some() && input.name.is_none() {
        return Err(CairnError::Internal(
            "a child thread needs a name: its parent names it at creation".into(),
        ));
    }
    if let Some(definition) = input.definition.as_deref() {
        super::resolve_thread_definition(Some(definition)).map_err(CairnError::Internal)?;
    }
    Ok(())
}

pub(crate) async fn create_prepared(
    db: &LocalDb,
    input: CreateThread,
    birth: Birth,
) -> Result<Thread, CairnError> {
    validate_create(&input)?;
    let id = birth
        .id
        .clone()
        .unwrap_or_else(|| ids::mint_child(&input.project_id));
    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let input = input.clone();
        let id = id.clone();
        let birth = birth.clone();
        Box::pin(async move { birth_conn(conn, &input, &id, now, &birth).await })
    })
    .await
    .map_err(CairnError::from)
}

pub(crate) async fn birth_conn(
    conn: &cairn_db::storage::TrackedConnection,
    input: &CreateThread,
    id: &str,
    now: i64,
    birth: &Birth,
) -> DbResult<Thread> {
    let allocated = input.name.is_none();
    let name = match input.name.clone() {
        Some(name) => name,
        None => allocate_placeholder_name(conn, &input.project_id, now).await?,
    };
    if !birth.root {
        super::root::refuse_name(&name).map_err(DbError::Row)?;
    }
    if let Some(parent_id) = input.parent_thread_id.as_deref() {
        let parent = get_conn(conn, parent_id)
            .await?
            .ok_or_else(|| DbError::Row("the parent thread does not exist".into()))?;
        if parent.project_id != input.project_id {
            return Err(DbError::Row(
                "a child thread lives in its parent's project".into(),
            ));
        }
        super::root::refuse_parent(&parent).map_err(DbError::Row)?;
        if parent.parent_thread_id.is_some() {
            return Err(DbError::Row(format!(
                            "thread '{}' is itself a child thread, and child threads are one level deep: it cannot have child threads of its own",
                            home_of(&parent).path()
                        )));
        }
        if !parent.status.is_active() {
            return Err(DbError::Row(closed_parent_refusal(&parent.name)));
        }
        touch_hierarchy_conn(conn, parent_id).await?;
    }
    if birth.refuse_former_address {
        if let Some((_, holder)) = super::aliases::alias_in_scope_conn(
            conn,
            &input.project_id,
            input.parent_thread_id.as_deref(),
            &name,
        )
        .await?
        {
            let former_of = match cairn_db::lineage::home_for_thread_conn(conn, &holder).await? {
                Some((key, home)) => cairn_uri::build_thread_uri(&key, &home),
                None => format!("thread {holder}"),
            };
            return Err(DbError::Row(format!(
                            "{name} is now a former address of {former_of}, so it still resolves to that thread; the requested thread was never shown as taking it over"
                        )));
        }
    }
    super::aliases::claim_name_conn(
        conn,
        &input.project_id,
        input.parent_thread_id.as_deref(),
        &name,
        id,
    )
    .await?;
    conn.execute(
        "INSERT INTO threads
                 (id, project_id, name, jurisdiction, definition,
                  created_at, updated_at, parent_thread_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6, ?7)",
        params![
            id,
            input.project_id.as_str(),
            name.as_str(),
            input.jurisdiction.clone(),
            input.definition.clone(),
            now,
            input.parent_thread_id.as_deref()
        ],
    )
    .await
    .map_err(|error| {
        let message = error.to_string().to_ascii_lowercase();
        if message.contains("unique") && allocated {
            DbError::Row(format!(
                "allocated thread placeholder collided with an existing name: {name}"
            ))
        } else if message.contains("unique") && input.parent_thread_id.is_some() {
            DbError::Row(format!(
                "its parent already has a child thread named {name}"
            ))
        } else if message.contains("unique") {
            DbError::Row(format!("thread name already exists in project: {name}"))
        } else {
            error.into()
        }
    })?;
    conn.execute(
        "INSERT INTO thread_intent(thread_id, id) VALUES (?1, 1)",
        params![id],
    )
    .await?;
    let thread = get_conn(conn, id)
        .await?
        .ok_or_else(|| DbError::Row("created thread was not found".into()))?;
    let job_id = super::ensure_thread_session_conn(conn, id, input.model.as_ref()).await?;
    if let Some(host) = &birth.host {
        crate::execution::jobs::install_prepared_host_conn(conn, host, &job_id, &input.project_id)
            .await?;
    }
    Ok(thread)
}

#[derive(Debug, Clone)]
pub struct ThreadUpdate {
    pub thread: Thread,
    pub previous: Thread,
    pub closed_children: Vec<(Thread, Thread)>,
    pub took_former_address: Option<super::aliases::TakenAddress>,
    pub renamed_children: Vec<(Thread, Thread)>,
}

impl ThreadUpdate {
    pub fn db_changes(&self) -> Vec<serde_json::Value> {
        let mut changes = vec![crate::notify::thread_update_db_change(
            &self.previous,
            &self.thread,
        )];
        for (before, after) in &self.renamed_children {
            changes.push(crate::notify::thread_update_db_change(before, after));
        }
        for (before, after) in &self.closed_children {
            if self
                .renamed_children
                .iter()
                .all(|(_, renamed)| renamed.id != after.id)
            {
                changes.push(crate::notify::thread_update_db_change(before, after));
            }
        }
        changes
    }
}

pub async fn update(db: &LocalDb, input: UpdateThread) -> Result<ThreadUpdate, CairnError> {
    update_by(db, input, ThreadEditor::Agent).await
}

pub async fn update_by(
    db: &LocalDb,
    input: UpdateThread,
    editor: ThreadEditor,
) -> Result<ThreadUpdate, CairnError> {
    if let Some(name) = input.name.as_deref() {
        validate_thread_name(name).map_err(CairnError::Internal)?;
    }
    let definition_written = input.definition.is_some();
    if let Some(value) = input.definition.as_ref().and_then(|value| value.as_deref()) {
        super::resolve_thread_definition(Some(value)).map_err(CairnError::Internal)?;
    }
    let id = input.id;
    let input_name = input.name;
    let input_jurisdiction = input.jurisdiction;
    let input_definition = input.definition;
    let input_status = input.status;
    let _ = &input.model;
    db.write(|conn| {
        let id = id.clone();
        let input_name = input_name.clone();
        let input_jurisdiction = input_jurisdiction.clone();
        let input_definition = input_definition.clone();
        Box::pin(async move {
            let previous = get_conn(conn, &id)
                .await?
                .ok_or_else(|| DbError::Row("thread not found".into()))?;
            super::root::refuse_edit(&previous, input_name.as_deref(), input_status)
                .map_err(DbError::Row)?;
            let name = input_name.unwrap_or_else(|| previous.name.clone());
            let jurisdiction =
                input_jurisdiction.unwrap_or_else(|| previous.jurisdiction.clone());
            let definition = input_definition.unwrap_or_else(|| previous.definition.clone());
            let status = input_status.unwrap_or(previous.status);
            let reopening = status.is_active() && !previous.status.is_active();
            let closing = !status.is_active() && previous.status.is_active();
            if let Some(parent_id) = previous.parent_thread_id.as_deref() {
                if name != previous.name {
                    cairn_uri::thread_name::validate_child_thread_name(&name)
                        .map_err(DbError::Row)?;
                }
                if reopening {
                    let parent = get_conn(conn, parent_id)
                        .await?
                        .ok_or_else(|| DbError::Row("the parent thread does not exist".into()))?;
                    if !parent.status.is_active() {
                        return Err(DbError::Row(closed_parent_refusal(&parent.name)));
                    }
                }
                if reopening || closing || name != previous.name {
                    touch_hierarchy_conn(conn, parent_id).await?;
                }
            } else if reopening || closing {
                touch_hierarchy_conn(conn, &id).await?;
            }
            let renamed_child_rows = if previous.parent_thread_id.is_none() && name != previous.name
            {
                list_children_conn(conn, &id).await?
            } else {
                Vec::new()
            };

            let renamed = name != previous.name;
            let parent = previous.parent_thread_id.as_deref();
            let took_former_address = if renamed {
                super::aliases::claim_name_conn(conn, &previous.project_id, parent, &name, &id)
                    .await?
            } else {
                None
            };
            conn.execute(
                "UPDATE threads SET name=?1, jurisdiction=?2, definition=?3, status=?4, updated_at=unixepoch() WHERE id=?5",
                params![name.as_str(), jurisdiction, definition, status.as_str(), id.as_str()],
            )
            .await
            .map_err(|error| {
                if error.to_string().to_ascii_lowercase().contains("unique") {
                    DbError::Row(match previous.parent_name.as_deref() {
                        Some(parent) => format!(
                            "thread '{parent}' already has a child thread named '{name}'; choose another name. Nothing changed."
                        ),
                        None => format!(
                            "a thread named '{name}' already exists in this project; choose another name. Nothing changed."
                        ),
                    })
                } else {
                    error.into()
                }
            })?;
            if renamed {
                super::aliases::record_conn(
                    conn,
                    &previous.project_id,
                    parent,
                    &previous.name,
                    &id,
                    cairn_db::lineage::AliasKind::Renamed,
                    chrono::Utc::now().timestamp(),
                )
                .await?;
            }
            if status.is_active() && (definition_written || reopening) {
                super::ensure_thread_session_conn(conn, &id, None).await?;
            }
            let now = chrono::Utc::now().timestamp();
            if closing && editor == ThreadEditor::Operator {
                if let Err(error) =
                    cairn_db::stored_status::parent_wakes::operator_closed(conn, &id, now).await
                {
                    log::warn!("thread {id} closed by the operator: could not owe its parent a wake: {error}");
                }
            }
            if reopening {
                if let Err(error) =
                    cairn_db::stored_status::parent_wakes::reopened(conn, &id, now).await
                {
                    log::warn!("thread {id} reopened: could not settle its parent's close wake: {error}");
                }
            }
            let mut closed_children = Vec::new();
            if closing && previous.parent_thread_id.is_none() {
                let mut rows = conn
                    .query(
                        "SELECT id FROM threads WHERE parent_thread_id = ?1 AND status = 'active'",
                        params![id.as_str()],
                    )
                    .await?;
                let mut ids = Vec::new();
                while let Some(row) = rows.next().await? {
                    ids.push(row.text(0)?);
                }
                drop(rows);
                for child in ids {
                    let before = get_conn(conn, &child)
                        .await?
                        .ok_or_else(|| DbError::Row("child thread vanished".into()))?;
                    conn.execute(
                        "UPDATE threads SET status = 'closed', updated_at = unixepoch() WHERE id = ?1",
                        params![child.as_str()],
                    )
                    .await?;
                    let after = get_conn(conn, &child)
                        .await?
                        .ok_or_else(|| DbError::Row("child thread vanished".into()))?;
                    closed_children.push((before, after));
                }
            }
            if closing {
                crate::authorization::buckets::lapse_for_closed_thread_conn(conn, &id, now).await?;
                for (child, _) in &closed_children {
                    crate::authorization::buckets::lapse_for_closed_thread_conn(
                        conn, &child.id, now,
                    )
                    .await?;
                }
            }
            let mut renamed_children = Vec::with_capacity(renamed_child_rows.len());
            for before in renamed_child_rows {
                let after = get_conn(conn, &before.id)
                    .await?
                    .ok_or_else(|| DbError::Row("child thread vanished".into()))?;
                renamed_children.push((before, after));
            }
            let thread = get_conn(conn, &id)
                .await?
                .ok_or_else(|| DbError::Row("updated thread was not found".into()))?;
            Ok(ThreadUpdate {
                thread,
                previous,
                closed_children,
                took_former_address,
                renamed_children,
            })
        })
    })
    .await
    .map_err(CairnError::from)
}

pub async fn delete(
    db: &LocalDb,
    emitter: &dyn cairn_core_base::services::EventEmitter,
    process_state: &std::sync::Arc<crate::agent_process::process::AgentProcessState>,
    id: &str,
    device_id: &str,
) -> Result<(bool, crate::authorization::prompts::MootedForwards), CairnError> {
    let id = id.to_string();
    let device_id = device_id.to_string();
    let now = chrono::Utc::now().timestamp();
    let (deleted, released_tenets, released_endorsements, forwards) = db
        .write(|conn| {
            let id = id.clone();
            let device_id = device_id.clone();
            let process_state = process_state.clone();
            Box::pin(async move {
                if let Some(thread) = get_conn(conn, &id).await? {
                    super::root::refuse_delete(&thread).map_err(DbError::Row)?;
                }
                let parent = conn
                    .query(
                        "SELECT parent_thread_id FROM threads WHERE id = ?1",
                        params![id.as_str()],
                    )
                    .await?
                    .next()
                    .await?
                    .map(|row| row.opt_text(0))
                    .transpose()?
                    .flatten();
                touch_hierarchy_conn(conn, parent.as_deref().unwrap_or(&id)).await?;
                let forwards = if parent.is_some() {
                    crate::authorization::prompts::moot_forwards_of_deleted_thread_conn(
                        conn,
                        &id,
                        now,
                        &process_state,
                    )
                    .await?
                } else {
                    crate::authorization::prompts::MootedForwards::default()
                };
                let mut rows = conn
                    .query(
                        "SELECT id FROM threads WHERE parent_thread_id = ?1",
                        params![id.as_str()],
                    )
                    .await?;
                let mut deleted = Vec::new();
                while let Some(row) = rows.next().await? {
                    deleted.push(row.text(0)?);
                }
                drop(rows);
                deleted.push(id);
                for thread in &deleted {
                    crate::roadmaps::release_deleted_thread_conn(
                        conn,
                        thread,
                        parent.as_deref(),
                        &deleted,
                        now,
                    )
                    .await?;
                }
                let mut released_tenets = Vec::new();
                let mut released_endorsements = false;
                for thread in &deleted {
                    let (tenets, endorsements) =
                        delete_thread_rows_conn(conn, thread, now, &device_id).await?;
                    released_tenets.push(tenets);
                    released_endorsements |= endorsements;
                }
                Ok((deleted, released_tenets, released_endorsements, forwards))
            })
        })
        .await
        .map_err(CairnError::from)?;
    for released in released_tenets {
        released.announce(emitter);
    }
    if let Err(error) = cairn_core_base::projects::thread_objects::drop_retired(db).await {
        tracing::warn!(%error, "a deleted thread's tables could not be dropped yet; the next boot retries");
    }
    for thread in deleted {
        if let Err(error) = cairn_core_base::threads::store::remove(&thread).await {
            tracing::error!(thread_id = %thread, %error, "failed to remove a deleted thread's old database file");
        }
    }
    Ok((released_endorsements, forwards))
}

async fn delete_thread_rows_conn(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
    now: i64,
    device_id: &str,
) -> DbResult<(cairn_tenets::ReleasedTenets, bool)> {
    let released_tenets = cairn_tenets::release_deleted_thread_conn(conn, id).await?;
    let released_endorsements = cairn_core_base::issues::endorsement::release_for_thread(
        conn,
        id,
        "thread_deleted",
        now,
        device_id,
    )
    .await?;
    conn.execute(
        "UPDATE issues SET parent_thread_id = NULL WHERE parent_thread_id = ?1",
        params![id],
    )
    .await?;
    crate::execution::gates::sweep::notify_gate_evidence_changed();
    conn.execute("DELETE FROM comments WHERE thread_id = ?1", params![id])
        .await?;
    conn.execute(
        "DELETE FROM messages WHERE channel_type = 'thread' AND channel_id = ?1",
        params![id],
    )
    .await?;
    cairn_core_base::jobs::cleanup::delete_owned_jobs(
        conn,
        cairn_core_base::jobs::cleanup::JobOwner::Thread,
        id,
    )
    .await?;
    for table in ["wake_conditions", "wake_schedules", "wake_measures"] {
        conn.execute(
            &format!("DELETE FROM {table} WHERE home_kind = 'thread' AND home_id = ?1"),
            params![id],
        )
        .await?;
    }
    conn.execute(
        "DELETE FROM service_schedules WHERE owner_thread = ?1",
        params![id],
    )
    .await?;
    conn.execute(
        "DELETE FROM thread_address_aliases WHERE thread_id = ?1 OR parent_thread_id = ?1",
        params![id],
    )
    .await?;
    conn.execute("DELETE FROM thread_moves WHERE thread_id = ?1", params![id])
        .await?;
    cairn_core_base::projects::thread_objects::retire(conn, &[id.to_string()]).await?;
    conn.execute(
        "DELETE FROM thread_objects WHERE thread_id = ?1",
        params![id],
    )
    .await?;
    conn.execute("DELETE FROM threads WHERE id = ?1", params![id])
        .await?;
    Ok((released_tenets, released_endorsements > 0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_thread_model_edit_is_resolved_through_the_catalog() {
        use crate::models::{Model, ModelSelection};
        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
                .await
                .unwrap();
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(
                tempfile::tempdir().unwrap().keep(),
            )
            .unwrap(),
        );
        let orch = crate::orchestrator::OrchestratorBuilder::new(
            std::sync::Arc::new(cairn_core_base::db::DbState::new(
                std::sync::Arc::new(local),
                search,
            )),
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        crate::execution::provider_change::tests::seed_edit_catalog(&orch).await;
        let agents = orch.config_dir.join("agents");
        std::fs::create_dir_all(&agents).unwrap();
        std::fs::write(
            agents.join("thread.md"),
            "---\nname: Thread\ndescription: Holds a topic\nmodels: [lg]\n---\nHold the topic.\n",
        )
        .unwrap();
        let db = &orch.db.local;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-a', 'default', 'project-a', 'project-a', '/tmp/project-a', 1, 1);",
        )
        .await
        .unwrap();
        let thread = create(
            db,
            CreateThread {
                parent_thread_id: None,
                project_id: "project-a".into(),
                name: Some("roadmap".into()),
                jurisdiction: None,
                definition: None,
                model: None,
            },
        )
        .await
        .unwrap();
        let edit = |backend: &str, model: &str| UpdateThread {
            id: thread.id.clone(),
            name: None,
            jurisdiction: None,
            definition: None,
            status: None,
            model: Some(ModelSelection::new(backend, Model::new(model))),
        };
        let session_model = || async {
            db.query_one(
                format!(
                    "SELECT j.model FROM jobs j WHERE j.thread_id = ?1 AND {}",
                    crate::threads::SESSION_JOB_SHAPE
                ),
                params![thread.id.clone()],
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
        };

        update_with_lifecycle(&orch, db, edit("claude", "Opus"), ThreadEditor::Agent)
            .await
            .unwrap();
        assert_eq!(session_model().await.as_deref(), Some(Model::OPUS));

        update_with_lifecycle(
            &orch,
            db,
            edit("claude", "inference/Qwen/Qwen3.6-35B-A3B"),
            ThreadEditor::Agent,
        )
        .await
        .unwrap();
        resolve_thread_model(
            &orch,
            db,
            &thread.id,
            None,
            crate::execution::provider_change::tests::QWEN_SLUG,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            update_with_lifecycle(&orch, db, edit("claude", "opus-9"), ThreadEditor::Agent)
                .await
                .is_err()
        );
        assert_eq!(
            session_model().await.as_deref(),
            Some(crate::execution::provider_change::tests::QWEN_LOCAL),
            "a refused edit leaves the session job's model as it was"
        );
    }
}
