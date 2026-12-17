//! Persistence operations for first-class threads.

use crate::error::CairnError;
use crate::models::{CreateThread, Thread, UpdateThread};
use crate::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_common::ids;
use cairn_db::turso::params;
use cairn_uri::thread_name::validate_thread_name;

const COLUMNS: &str = "id, project_id, name, jurisdiction, status, attention,
    definition, created_at, updated_at,
    (SELECT MAX(i.updated_at) FROM issues i
     WHERE i.parent_thread_id = threads.id AND i.dismissed_at IS NULL),
    (SELECT COUNT(*) FROM issues i
     WHERE i.parent_thread_id = threads.id AND i.dismissed_at IS NULL
       AND i.status IN ('active', 'waiting')),
    parent_thread_id,
    (SELECT parent.name FROM threads parent WHERE parent.id = threads.parent_thread_id)";

fn from_row(row: &cairn_db::turso::Row) -> DbResult<Thread> {
    Ok(Thread {
        id: row.text(0)?,
        project_id: row.text(1)?,
        name: row.text(2)?,
        jurisdiction: row.opt_text(3)?,
        status: crate::models::ThreadStatus::parse(&row.text(4)?).map_err(DbError::Row)?,
        attention: row.text(5)?,
        definition: row.opt_text(6)?,
        created_at: row.i64(7)?,
        updated_at: row.i64(8)?,
        last_child_activity_at: row.opt_i64(9)?,
        active_child_count: row.i64(10)?,
        parent_thread_id: row.opt_text(11)?,
        parent_name: row.opt_text(12)?,
    })
}

/// A thread row's address home: `name`, or `parent/name` for a child.
pub fn home_of(thread: &Thread) -> cairn_uri::ThreadHome {
    cairn_db::lineage::thread_home(thread.name.clone(), thread.parent_name.clone())
}

/// The refusal for a child thread whose parent is closed.
pub(crate) fn closed_parent_refusal(parent: &str) -> String {
    format!(
        "thread '{parent}' is closed, so it takes no child threads: reopen it first. A child thread works inside its parent's charter, and closing a parent closes its children."
    )
}

/// Bump a parent's hierarchy revision inside a structural write beneath it,
/// so two such writes conflict on the parent row instead of each validating
/// against a parent the other is changing (tenet 1510; `docs/database.md`,
/// write skew).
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

/// Who made a thread edit. The operator closing a child thread is its parent's
/// to know (tenet 1510); the same close by an agent, the parent itself
/// included, is not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadEditor {
    /// The verified operator: the desktop's own edit, or a resource write
    /// with the desktop operator's origin.
    Operator,
    /// Anyone else: an agent's resource write, or Cairn itself.
    Agent,
}

/// Update a thread, seat its explicit model, and apply any provider change.
/// Crossing providers closes the old session; Continue starts its successor.
pub async fn update_with_lifecycle(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    mut input: UpdateThread,
    editor: ThreadEditor,
) -> Result<ThreadUpdate, CairnError> {
    // Resolved before anything is written, so a refused model leaves the
    // thread's other fields unedited too.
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
    // Closing a thread closes its node's scratch everywhere and removes its
    // jobs' residences on the runner; reopening it later starts fresh ones.
    // Children closed with their parent get the same teardown, each.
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
    // Reopening is the reversal a held delivery (a rebuild firing a closed
    // thread could not take) waits for.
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
        // Seat the full pair before rotating so both the successor session and
        // its later Continue launch resolve the explicit provider.
        crate::execution::jobs::seat_job_selection(orch, &session_job_id, &selection)
            .await
            .map_err(CairnError::Internal)?;
        crate::execution::provider_change::apply_for_job(
            orch,
            db,
            &session_job_id,
            &selection.backend,
            Some(selection.model.as_str()),
        )
        .await
        .map_err(CairnError::Internal)?;
    }
    Ok(outcome)
}

/// The thread's current session job.
async fn session_job_id(db: &LocalDb, thread_id: &str) -> Result<Option<String>, CairnError> {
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

/// A thread model edit as the catalog resolves it
/// ([`crate::execution::provider_change::resolve_model_edit`]), narrowed by
/// `provider` when the model is bare.
///
/// A provider the model name cannot identify must be named explicitly.
/// Creation and edits use the same admission and host-snapshot pin.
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

pub(crate) async fn get_conn(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
) -> DbResult<Option<Thread>> {
    let sql = format!("SELECT {COLUMNS} FROM threads WHERE id = ?1");
    let mut rows = conn.query(&sql, params![id]).await?;
    rows.next().await?.map(|row| from_row(&row)).transpose()
}

pub async fn get(db: &LocalDb, id: &str) -> Result<Option<Thread>, CairnError> {
    let id = id.to_string();
    db.read(|conn| {
        let id = id.clone();
        Box::pin(async move { get_conn(conn, &id).await })
    })
    .await
    .map_err(CairnError::from)
}

/// Every thread in a project, closed ones included.
///
/// Deliberately unfiltered: this is the lookup that resolves a thread by name
/// for a rename, a reopen, or a delete, and a closed thread that could not be
/// found could never be reopened. Surfaces that enumerate threads for ATTENTION
/// — the sidebar, the `cairn://p/<project>/threads` collection, the injected
/// Project Threads block — apply the active predicate themselves.
pub async fn list(db: &LocalDb, project_id: &str) -> Result<Vec<Thread>, CairnError> {
    let project_id = project_id.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            let sql = format!("SELECT {COLUMNS} FROM threads WHERE project_id = ?1 ORDER BY name");
            let mut rows = conn.query(&sql, params![project_id]).await?;
            let mut threads = Vec::new();
            while let Some(row) = rows.next().await? {
                threads.push(from_row(&row)?);
            }
            Ok(threads)
        })
    })
    .await
    .map_err(CairnError::from)
}

/// The project's thread at `home`, closed ones included (see [`list`]).
pub async fn by_home(
    db: &LocalDb,
    project_id: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<Thread, String> {
    let not_found = || format!("Thread '{}' not found", home.path());
    let id = super::thread_id_in_project(db, project_id, home)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(not_found)?;
    get(db, &id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(not_found)
}

/// The shape the server allocates when a create arrives with no name.
///
/// A placeholder is an address, not a description. The `-` keeps it clear of
/// the purely-numeric refusal in [`validate_thread_name`], and `thread` is not
/// a reserved project segment (`threads` is), so an allocated name is routable
/// from the moment it is minted.
const PLACEHOLDER_PREFIX: &str = "thread-";

/// Spend the project's next thread address and return it.
///
/// The counter is durable (`projects.next_thread_number`) rather than derived
/// from the names currently in the table, and that is the whole point. Renaming
/// off the placeholder is this feature's designed path, not an edge case: a
/// derived maximum would see `thread-1` go free within a minute of being handed
/// out and reissue it, so a route or a history entry captured at creation would
/// later open an unrelated conversation. An address that has been handed out
/// stays spent. This is `projects.next_issue_number`'s mechanism and reasoning,
/// reused rather than re-invented.
///
/// A committed allocation is spent even if the thread is later renamed or
/// deleted; a rolled-back one is not, because the counter moves in the caller's
/// transaction alongside the row it names.
///
/// The scan is a guard, not the source: an explicit create may take `thread-7`
/// by name at any time, and stepping over what is actually present keeps that
/// from turning into a hard collision later.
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
        // Only the exact `thread-<digits>` shape is a placeholder, so a thread
        // deliberately named `thread-safety` never moves the counter.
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

/// Admit an explicit creation-time model before allocating any thread state.
/// Host-facing creation resolves it through the same catalog as edits; trusted
/// imports and fixtures use the persistence primitive.
///
/// Creation and edits can carry a provider the model's name does not
/// imply: the selection is seated as
/// its agent's pin ([`crate::execution::jobs::seat_job_selection`]), which
/// every later turn resolves the provider from. Such a selection must name its
/// provider; one that reached it only because the catalog resolved a bare
/// name is refused, so a Gemini model is never placed on Antigravity, or
/// anywhere else, by its spelling (tenet 1472).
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
    create_prepared(
        db,
        input,
        Birth {
            host,
            ..Birth::default()
        },
    )
    .await
}

/// What a birth needs beyond the thread's own fields.
#[derive(Debug, Default, Clone)]
pub(crate) struct Birth {
    /// The thread's id, when the caller fixes it so a retried birth reopens
    /// the same private store; minted otherwise.
    pub id: Option<String>,
    /// Refuse a name that is another thread's former address instead of
    /// taking it: a requested thread was shown to the operator as a new
    /// address, never as a takeover (tenet 1527).
    pub refuse_former_address: bool,
    /// The host execution that pins an explicit provider, installed in the
    /// birth transaction.
    pub host: Option<crate::execution::jobs::PreparedHost>,
}

/// The host a new thread's explicit selection needs, when its model's name
/// does not imply the provider: seated as its agent's pin, which every later
/// turn resolves the provider from.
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

/// Whether a creation request named `backend` itself, as its selection's
/// provider or as a `backend/model` qualifier, rather than leaving the catalog
/// to find it from a bare name.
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

/// The checks a creation passes before any state exists.
pub(crate) fn validate_create(input: &CreateThread) -> Result<(), CairnError> {
    if let Some(name) = input.name.as_deref() {
        if input.parent_thread_id.is_some() {
            cairn_uri::thread_name::validate_child_thread_name(name)
        } else {
            validate_thread_name(name)
        }
        .map_err(CairnError::Internal)?;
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

/// A thread's starter record (`intent`, `journal`) is app-owned SQL, so its
/// database is part of birth rather than lazy user state: installed before the
/// birth transaction establishes the first session. Opening an existing store
/// is idempotent, so a birth retried under the same id reuses it.
pub(crate) async fn prepare_store(
    db: &LocalDb,
    id: &str,
) -> Result<std::path::PathBuf, CairnError> {
    super::db_store::initialize_for_creation(id, db.path())
        .await
        .map_err(CairnError::Internal)
}

/// Remove the store of a birth whose transaction did not commit; it confers
/// no address, so it belongs to nothing.
pub(crate) async fn discard_store(id: &str, store_path: &std::path::Path) {
    if let Err(cleanup_error) = super::db_store::remove_path(store_path).await {
        tracing::error!(thread_id = %id, %cleanup_error, "failed to remove database for rolled-back thread creation");
    }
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
    let store_path = prepare_store(db, &id).await?;
    let created = db
        .write(|conn| {
            let input = input.clone();
            let id = id.clone();
            let birth = birth.clone();
            Box::pin(async move { birth_conn(conn, &input, &id, now, &birth).await })
        })
        .await;
    match created {
        Ok(thread) => Ok(thread),
        Err(error) => {
            discard_store(&id, &store_path).await;
            Err(CairnError::from(error))
        }
    }
}

/// The one thread birth, inside the caller's transaction: the row, its name
/// and parent checks, its address, its session, and the model pin, together
/// or not at all. Direct creation and an accepted `create_thread` request
/// both land here; the request composes its settled report into the same
/// transaction.
pub(crate) async fn birth_conn(
    conn: &cairn_db::storage::TrackedConnection,
    input: &CreateThread,
    id: &str,
    now: i64,
    birth: &Birth,
) -> DbResult<Thread> {
    // Resolving the name inside the transaction is what makes a
    // placeholder durable rather than optimistic: the counter moves,
    // the row is inserted, and its session is established together,
    // or none of it happened.
    let allocated = input.name.is_none();
    let name = match input.name.clone() {
        Some(name) => name,
        None => allocate_placeholder_name(conn, &input.project_id, now).await?,
    };
    if let Some(parent_id) = input.parent_thread_id.as_deref() {
        let parent = get_conn(conn, parent_id)
            .await?
            .ok_or_else(|| DbError::Row("the parent thread does not exist".into()))?;
        if parent.project_id != input.project_id {
            return Err(DbError::Row(
                "a child thread lives in its parent's project".into(),
            ));
        }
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
    // A name that is another thread's former address is taken
    // under the same rule as a rename takes it (tenet 1517).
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
            // The scan above and the unique index disagreed, which
            // no ordinary retry produces. Say so distinctly rather
            // than reporting a name the caller never chose, and
            // never paper over it with a random suffix.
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
    let thread = get_conn(conn, id)
        .await?
        .ok_or_else(|| DbError::Row("created thread was not found".into()))?;
    // The session is part of the creation contract: composed into
    // this same transaction so the row and its session commit or
    // roll back together — a durable named thread with no job
    // would be deaf, and its taken name would make a retry fail.
    let job_id = super::ensure_thread_session_conn(conn, id, input.model.as_ref()).await?;
    if let Some(host) = &birth.host {
        crate::execution::jobs::install_prepared_host_conn(conn, host, &job_id, &input.project_id)
            .await?;
    }
    Ok(thread)
}

/// The one write that edits a thread: its name, jurisdiction, definition,
/// lifecycle status, and session model.
///
/// Both entry points land here — the desktop `update_thread` command and the
/// agent-facing `write cairn://p/<project>/<name>` patch — so closing and
/// reopening a thread has a single implementation and the two surfaces cannot
/// reach different end states.
///
/// Metadata, definition, and session establishment commit as one transaction.
/// That matters in both directions: a name collision rolls the definition write
/// back rather than leaving a thread describing an agent it never adopted, and a
/// definition that lands is guaranteed to have had its derived trigger index
/// rebuilt before this returns.
#[derive(Debug, Clone)]
pub struct ThreadUpdate {
    pub thread: Thread,
    pub previous: Thread,
    /// Child threads this update closed with their parent (tenet 1510), each
    /// as it stood before and after, so the caller runs the same teardown and
    /// announcements for each as for the parent.
    pub closed_children: Vec<(Thread, Thread)>,
    /// The former address of another thread this rename took (tenet 1517),
    /// so the reply can say whose it was.
    pub took_former_address: Option<super::aliases::TakenAddress>,
    /// Every child thread, closed ones included, whose address this update
    /// moved by renaming its parent, each as it stood before and after. Only
    /// derived addresses move: ids, sessions and stores are untouched, and no
    /// stored link is rewritten (cairn/8654 owns that policy).
    pub renamed_children: Vec<(Thread, Thread)>,
}

impl ThreadUpdate {
    /// The `db-change` payloads this update announces, one per thread it
    /// touched: the thread itself, then each child whose address moved or that
    /// closed with it. A child that did both is announced once, with the
    /// address move, which is what an open pane on it needs to follow.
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

/// [`update_by`] as an agent: a close tells no parent.
pub async fn update(db: &LocalDb, input: UpdateThread) -> Result<ThreadUpdate, CairnError> {
    update_by(db, input, ThreadEditor::Agent).await
}

/// The edit, made by `editor`. When the operator closes a child thread, the
/// wake its parent is owed is written in the closing transaction
/// (`cairn_db::stored_status::parent_wakes::operator_closed`); reopening a
/// thread settles any such wake, so closing it again is told again.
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
    // Host-facing model edits seat the provider/model snapshot pin separately;
    // this persistence primitive does not infer a provider from a model string.
    let _ = &input.model;
    db.write(|conn| {
        let id = id.clone();
        let input_name = input_name.clone();
        let input_jurisdiction = input_jurisdiction.clone();
        let input_definition = input_definition.clone();
        Box::pin(async move {
            // The predecessor and update share one serialized write transaction.
            // Rename notifications use this exact row as their old address, so a
            // read outside the transaction could make overlapping renames both
            // claim the same stale predecessor and strand name-addressed panes.
            let previous = get_conn(conn, &id)
                .await?
                .ok_or_else(|| DbError::Row("thread not found".into()))?;
            let name = input_name.unwrap_or_else(|| previous.name.clone());
            let jurisdiction =
                input_jurisdiction.unwrap_or_else(|| previous.jurisdiction.clone());
            let definition = input_definition.unwrap_or_else(|| previous.definition.clone());
            let status = input_status.unwrap_or(previous.status);
            // Closing is dormancy, not deletion: the session can reopen, so its
            // durable thread database deliberately survives this transition.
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
            // A top-level rename moves every child's derived address. Each
            // child's row is read before and after, inside this transaction,
            // so the announced old address is exactly the one that stopped
            // resolving.
            let renamed_child_rows = if previous.parent_thread_id.is_none() && name != previous.name
            {
                let mut rows = conn
                    .query(
                        &format!(
                            "SELECT {COLUMNS} FROM threads WHERE parent_thread_id = ?1 ORDER BY name"
                        ),
                        params![id.as_str()],
                    )
                    .await?;
                let mut before = Vec::new();
                while let Some(row) = rows.next().await? {
                    before.push(from_row(&row)?);
                }
                before
            } else {
                Vec::new()
            };

            // A rename leaves the old home resolving to this thread (tenet
            // 1517), in this transaction, and clears the new name of any
            // alias first: this thread's own (renaming back) or another's.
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
            // What the parent is owed never decides the close or reopen
            // itself: a ledger failure is logged and the edit stands.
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
            // Closing a parent closes its open children in the same
            // transaction; reopening it leaves them closed until each is
            // reopened on its own.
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
            // A closed thread's delegations end with it, its closed children's
            // too; reopening revives none of them.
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

/// Delete the direct thread-owned rows explicitly because Turso does not execute
/// runtime ON DELETE cascades.
///
/// `emitter` announces the tenets the deletion removed; the caller announces
/// the thread itself. Returns whether endorsements were released, for the
/// caller to settle the queue after commit, and the parent's forwards of a
/// deleted child's questions, closed as moot here, for the caller to deliver.
pub async fn delete(
    db: &LocalDb,
    emitter: &dyn crate::services::EventEmitter,
    process_state: &std::sync::Arc<crate::agent_process::process::AgentProcessState>,
    id: &str,
    device_id: &str,
) -> Result<(bool, crate::authorization::prompts::MootedForwards), CairnError> {
    let id = id.to_string();
    let device_id = device_id.to_string();
    let now = chrono::Utc::now().timestamp();
    // A parent's child threads go with it, and the whole owned subtree is one
    // transaction: a refusal anywhere in it (a tenet carrying a verdict) leaves
    // every thread and record in place, and a child is never orphaned.
    let (deleted, released_tenets, released_endorsements, forwards) = db
        .write(|conn| {
            let id = id.clone();
            let device_id = device_id.clone();
            let process_state = process_state.clone();
            Box::pin(async move {
                // The same structural write a child's create or close makes, so
                // a child created concurrently conflicts with this delete rather
                // than landing beneath a parent this transaction removes.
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
                // Before its rows go, so each mooted forward can still name
                // the question it forwarded.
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
                // Children before the parent, whose row they reference.
                deleted.push(id);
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
    for thread in deleted {
        if let Err(error) = super::db_store::remove(&thread).await {
            tracing::error!(thread_id = %thread, %error, "failed to remove deleted thread database");
        }
    }
    Ok((released_endorsements, forwards))
}

/// Delete one thread's row and the rows it owns, inside the caller's
/// transaction. Returns the tenets it released and whether endorsements were.
async fn delete_thread_rows_conn(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
    now: i64,
    device_id: &str,
) -> DbResult<(crate::tenets::ReleasedTenets, bool)> {
    // First, so a thread whose tenets carry verdicts is refused before
    // anything else it owns is touched.
    let released_tenets = crate::tenets::release_deleted_thread_conn(conn, id).await?;
    let released_endorsements =
        crate::issues::endorsement::release_for_thread(conn, id, "thread_deleted", now, device_id)
            .await?;
    conn.execute(
        "UPDATE issues SET parent_thread_id = NULL WHERE parent_thread_id = ?1",
        params![id],
    )
    .await?;
    // Its children leave the thread's focus count, so a start
    // held on it can no longer be held by it.
    crate::execution::gates::sweep::notify_gate_evidence_changed();
    conn.execute("DELETE FROM comments WHERE thread_id = ?1", params![id])
        .await?;
    conn.execute(
        "DELETE FROM messages WHERE channel_type = 'thread' AND channel_id = ?1",
        params![id],
    )
    .await?;
    crate::jobs::cleanup::delete_owned_jobs(conn, crate::jobs::cleanup::JobOwner::Thread, id)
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
    // A deleted thread's former addresses resolve to nothing, as its current
    // one does; so do the former addresses of children under it.
    conn.execute(
        "DELETE FROM thread_address_aliases WHERE thread_id = ?1 OR parent_thread_id = ?1",
        params![id],
    )
    .await?;
    // Its move journal goes with it. Other threads' rows naming it as a former
    // or new parent keep that plain id, so their history stays readable.
    conn.execute("DELETE FROM thread_moves WHERE thread_id = ?1", params![id])
        .await?;
    conn.execute("DELETE FROM threads WHERE id = ?1", params![id])
        .await?;
    Ok((released_tenets, released_endorsements > 0))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn db(name: &str) -> LocalDb {
        crate::storage::migrated_test_db(name).await
    }

    async fn seed_project(db: &LocalDb, id: &str) {
        db.execute_script(format!(
            "INSERT OR IGNORE INTO projects
             (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('{id}', 'default', '{id}', '{id}', '/tmp/{id}', 1, 1);"
        ))
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn child_aggregates_include_finished_children_and_exclude_dismissed_children() {
        let db = db("thread-child-aggregates.db").await;
        seed_project(&db, "project-a").await;
        let thread = create(&db, input("project-a", "topic")).await.unwrap();
        db.execute_script(format!(
            "INSERT INTO issues(id, project_id, number, title, parent_thread_id, status, dismissed_at, closed_at, created_at, updated_at)
             VALUES ('finished', 'project-a', 1, 'Old finished child', '{0}', 'closed', NULL, 200, 1, 200),
                    ('active', 'project-a', 2, 'Active child', '{0}', 'active', NULL, NULL, 1, 20),
                    ('waiting', 'project-a', 3, 'Waiting child', '{0}', 'waiting', NULL, NULL, 1, 30),
                    ('dismissed', 'project-a', 4, 'Dismissed child', '{0}', 'active', 40, NULL, 1, 300);",
            thread.id
        )).await.unwrap();
        let rows = list(&db, "project-a").await.unwrap();
        assert_eq!(rows[0].last_child_activity_at, Some(200));
        assert_eq!(rows[0].active_child_count, 2);
        let detail = get(&db, &thread.id).await.unwrap().unwrap();
        assert_eq!(
            detail.last_child_activity_at,
            rows[0].last_child_activity_at
        );
        assert_eq!(detail.active_child_count, rows[0].active_child_count);
    }

    fn child(project_id: &str, parent: &Thread, name: &str) -> CreateThread {
        CreateThread {
            parent_thread_id: Some(parent.id.clone()),
            ..input(project_id, name)
        }
    }

    async fn resolve(db: &LocalDb, home: &cairn_uri::ThreadHome) -> Option<String> {
        super::super::thread_id_in_project(db, "project-a", home)
            .await
            .unwrap()
    }

    fn rename(id: &str, name: &str) -> UpdateThread {
        UpdateThread {
            id: id.into(),
            name: Some(name.into()),
            jurisdiction: None,
            definition: None,
            status: None,
            model: None,
        }
    }

    async fn resolved(
        db: &LocalDb,
        home: &cairn_uri::ThreadHome,
    ) -> Option<cairn_db::lineage::ResolvedThread> {
        super::super::resolve_thread_home(db, "project-a", home)
            .await
            .unwrap()
    }

    /// Tenet 1517: a renamed thread's former address, and a renamed parent's
    /// former address with a child beneath it, resolve to the thread at its
    /// current home and say so. A chain of renames is one row per former
    /// address, each naming the thread, and renaming back retires that row.
    #[tokio::test]
    async fn a_renamed_threads_former_addresses_resolve_to_it_without_a_chain() {
        use cairn_db::lineage::AliasKind;
        use cairn_uri::ThreadHome;
        let db = db("thread-alias-rename.db").await;
        seed_project(&db, "project-a").await;
        let alpha = create(&db, input("project-a", "alpha")).await.unwrap();
        let probe = create(&db, child("project-a", &alpha, "probe"))
            .await
            .unwrap();

        update(&db, rename(&alpha.id, "beta")).await.unwrap();
        let via_old = resolved(&db, &ThreadHome::top("alpha")).await.unwrap();
        assert_eq!(via_old.thread_id, alpha.id);
        assert_eq!(via_old.canonical_home, ThreadHome::top("beta"));
        let note = via_old.via_alias.unwrap();
        assert_eq!(
            (note.old, note.kind),
            (ThreadHome::top("alpha"), AliasKind::Renamed)
        );
        let child_via_parent = resolved(&db, &ThreadHome::nested("alpha", "probe"))
            .await
            .unwrap();
        assert_eq!(child_via_parent.thread_id, probe.id);
        assert_eq!(
            child_via_parent.canonical_home,
            ThreadHome::nested("beta", "probe")
        );
        assert!(child_via_parent.via_alias.is_some());
        assert_eq!(
            resolved(&db, &ThreadHome::top("beta"))
                .await
                .unwrap()
                .via_alias,
            None
        );

        update(&db, rename(&alpha.id, "gamma")).await.unwrap();
        update(&db, rename(&probe.id, "sonde")).await.unwrap();
        for old in [ThreadHome::top("alpha"), ThreadHome::top("beta")] {
            let current = resolved(&db, &old).await.unwrap();
            assert_eq!(current.thread_id, alpha.id);
            assert_eq!(current.canonical_home, ThreadHome::top("gamma"));
        }
        assert_eq!(
            resolved(&db, &ThreadHome::nested("alpha", "probe"))
                .await
                .unwrap()
                .canonical_home,
            ThreadHome::nested("gamma", "sonde")
        );
        let holders = db
            .query_all(
                "SELECT thread_id FROM thread_address_aliases WHERE kind = 'renamed' ORDER BY name",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            holders,
            [alpha.id.clone(), alpha.id.clone(), probe.id.clone()]
        );

        update(&db, rename(&alpha.id, "alpha")).await.unwrap();
        assert_eq!(
            resolved(&db, &ThreadHome::top("alpha"))
                .await
                .unwrap()
                .via_alias,
            None
        );
        assert_eq!(
            resolved(&db, &ThreadHome::top("gamma"))
                .await
                .unwrap()
                .thread_id,
            alpha.id
        );
        assert!(resolved(&db, &ThreadHome::top("never")).await.is_none());
    }

    /// Tenet 1517's two mitigations: taking another thread's former address
    /// is refused while a channel still delivers to it, naming the binding and
    /// whose address it was, and otherwise retires the alias and says whose it
    /// was. A live name is still refused, instructively.
    #[tokio::test]
    async fn taking_a_former_address_retires_it_and_is_refused_while_a_channel_delivers_to_it() {
        use cairn_uri::ThreadHome;
        let db = db("thread-alias-takeover.db").await;
        seed_project(&db, "project-a").await;
        let alpha = create(&db, input("project-a", "alpha")).await.unwrap();
        let other = create(&db, input("project-a", "other")).await.unwrap();
        update(&db, rename(&alpha.id, "beta")).await.unwrap();
        let former = cairn_uri::build_thread_uri("project-a", &ThreadHome::top("alpha"));
        let current = cairn_uri::build_thread_uri("project-a", &ThreadHome::top("beta"));
        db.execute_script(format!(
            "INSERT INTO channel_conversation_binding
               (provider, conversation, target_uri, binding_kind, message_classes, bound_at)
             VALUES ('discord', 'discord:c1', '{former}/chat', 'structural', 1, 1);"
        ))
        .await
        .unwrap();

        let refused = update(&db, rename(&other.id, "alpha"))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            refused.contains(&format!("former address of {current}"))
                && refused.contains("discord:c1"),
            "{refused}"
        );
        let refused = create(&db, input("project-a", "alpha"))
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains("discord:c1"), "{refused}");
        assert_eq!(
            resolved(&db, &ThreadHome::top("alpha"))
                .await
                .unwrap()
                .thread_id,
            alpha.id
        );

        db.execute_script("DELETE FROM channel_conversation_binding;")
            .await
            .unwrap();
        let taken = update(&db, rename(&other.id, "alpha")).await.unwrap();
        assert_eq!(
            taken.took_former_address,
            Some(super::super::aliases::TakenAddress {
                address: former,
                former_of: current,
            })
        );
        let now = resolved(&db, &ThreadHome::top("alpha")).await.unwrap();
        assert_eq!((now.thread_id, now.via_alias), (other.id.clone(), None));

        let collision = update(&db, rename(&other.id, "beta"))
            .await
            .unwrap_err()
            .to_string();
        assert!(collision.contains("already exists"), "{collision}");
    }

    /// Child threads (tenet 1510): a name is unique among a parent's
    /// children and among top-level threads, independently; the typed home
    /// resolves each to its own row; and one level deep is enforced.
    #[tokio::test]
    async fn child_threads_are_named_per_parent_and_one_level_deep() {
        let db = db("thread-children-names.db").await;
        seed_project(&db, "project-a").await;
        let execution = create(&db, input("project-a", "execution")).await.unwrap();
        let harness = create(&db, input("project-a", "harness")).await.unwrap();
        let top = create(&db, input("project-a", "latency")).await.unwrap();
        let under_execution = create(&db, child("project-a", &execution, "latency"))
            .await
            .unwrap();
        let under_harness = create(&db, child("project-a", &harness, "latency"))
            .await
            .unwrap();
        assert_eq!(under_execution.parent_name.as_deref(), Some("execution"));
        assert_eq!(home_of(&under_execution).path(), "execution/latency");

        let nested = |parent: &str| cairn_uri::ThreadHome::nested(parent, "latency");
        assert_eq!(
            resolve(&db, &cairn_uri::ThreadHome::top("latency")).await,
            Some(top.id)
        );
        assert_eq!(
            resolve(&db, &nested("execution")).await,
            Some(under_execution.id.clone())
        );
        assert_eq!(
            resolve(&db, &nested("harness")).await,
            Some(under_harness.id)
        );
        assert_eq!(resolve(&db, &nested("latency")).await, None);
        // A child's leaf alone never resolves to the child.
        assert_eq!(
            resolve(&db, &cairn_uri::ThreadHome::top("execution:latency")).await,
            None
        );

        let duplicate = create(&db, child("project-a", &execution, "latency"))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            duplicate.contains("already has a child thread named latency"),
            "{duplicate}"
        );
        let grandchild = create(&db, child("project-a", &under_execution, "deeper"))
            .await
            .unwrap_err()
            .to_string();
        assert!(grandchild.contains("one level deep"), "{grandchild}");
        let reserved = create(&db, child("project-a", &execution, "chat"))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            reserved.contains("reserved") && reserved.contains("wakes"),
            "{reserved}"
        );
        seed_project(&db, "project-b").await;
        let elsewhere = create(&db, child("project-b", &execution, "other"))
            .await
            .unwrap_err()
            .to_string();
        assert!(elsewhere.contains("parent's project"), "{elsewhere}");
    }

    /// Closing a parent closes its children in the same write; reopening the
    /// parent leaves them closed; a child cannot reopen, or be created, under
    /// a closed parent; deleting a parent deletes its children.
    #[tokio::test]
    async fn a_parent_closes_and_deletes_its_children_with_it() {
        let db = db("thread-children-lifecycle.db").await;
        seed_project(&db, "project-a").await;
        let parent = create(&db, input("project-a", "execution")).await.unwrap();
        let first = create(&db, child("project-a", &parent, "latency"))
            .await
            .unwrap();
        let second = create(&db, child("project-a", &parent, "throughput"))
            .await
            .unwrap();
        let status = |id: String, status| UpdateThread {
            id,
            name: None,
            jurisdiction: None,
            definition: None,
            status: Some(status),
            model: None,
        };
        use crate::models::ThreadStatus::{Active, Closed};
        update(&db, status(second.id.clone(), Closed))
            .await
            .unwrap();
        let closed = update(&db, status(parent.id.clone(), Closed))
            .await
            .unwrap();
        assert_eq!(
            closed
                .closed_children
                .iter()
                .map(|(_, after)| after.name.as_str())
                .collect::<Vec<_>>(),
            vec!["latency"],
            "only the open child is closed by its parent"
        );
        let state = |id: String| {
            let db = &db;
            async move { get(db, &id).await.unwrap().unwrap().status }
        };
        assert_eq!(state(first.id.clone()).await, Closed);

        let refused = update(&db, status(first.id.clone(), Active))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            refused.contains("closed") && refused.contains("reopen"),
            "{refused}"
        );
        let refused = create(&db, child("project-a", &parent, "new"))
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains("closed"), "{refused}");

        update(&db, status(parent.id.clone(), Active))
            .await
            .unwrap();
        assert_eq!(
            state(first.id.clone()).await,
            Closed,
            "reopening the parent leaves children closed"
        );
        update(&db, status(first.id.clone(), Active)).await.unwrap();
        assert_eq!(state(first.id.clone()).await, Active);

        let _ = delete(
            &db,
            &crate::services::testing::CapturingEmitter::default(),
            &std::sync::Arc::default(),
            &parent.id,
            "device",
        )
        .await
        .unwrap();
        for id in [parent.id, first.id, second.id] {
            assert!(
                get(&db, &id).await.unwrap().is_none(),
                "{id} survives its parent"
            );
        }
    }

    /// A parent's deletion is one transaction over its owned subtree: when the
    /// parent is refused (its tenets carry the operator's verdicts), its
    /// children and their records are untouched.
    #[tokio::test]
    async fn a_refused_parent_deletion_leaves_its_children_and_their_records() {
        let db = db("thread-children-refused-delete.db").await;
        seed_project(&db, "project-a").await;
        let parent = create(&db, input("project-a", "execution")).await.unwrap();
        let child = create(&db, child("project-a", &parent, "latency"))
            .await
            .unwrap();
        db.execute_script(format!(
            "INSERT INTO tenets (id, project_id, number, proposing_thread_id, statement, status, verdict,
                                 answered_at, origin, proposer_principal_json, created_at, updated_at)
               VALUES ('tn-1', 'project-a', 1, '{parent}', 'Answered.', 'approved', 'yes', 1, 'standing', '{{}}', 1, 1);
             INSERT INTO messages(id, channel_type, channel_id, sender_name, content, created_at)
               VALUES ('child-message', 'thread', '{child}', 'system', 'hello', 1);",
            parent = parent.id,
            child = child.id,
        ))
        .await
        .unwrap();
        let child_session = session_job_id(&db, &child.id).await.unwrap();
        assert!(child_session.is_some());

        let refused = delete(
            &db,
            &crate::services::testing::CapturingEmitter::default(),
            &std::sync::Arc::default(),
            &parent.id,
            "device",
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(refused.contains("close the thread instead"), "{refused}");
        assert!(get(&db, &parent.id).await.unwrap().is_some());
        assert!(get(&db, &child.id).await.unwrap().is_some());
        assert_eq!(session_job_id(&db, &child.id).await.unwrap(), child_session);
        let messages = db
            .query_opt_text(
                "SELECT id FROM messages WHERE channel_type = 'thread' AND channel_id = ?1",
                (child.id.clone(),),
            )
            .await
            .unwrap();
        assert_eq!(messages.as_deref(), Some("child-message"));
    }

    /// A child created while its parent is being deleted either lands before
    /// the delete (and goes with the parent) or is refused; the subtree is
    /// never partly deleted and no child is left without its parent.
    #[tokio::test]
    async fn a_child_created_during_its_parents_deletion_is_never_orphaned() {
        let db = db("thread-children-delete-race.db").await;
        seed_project(&db, "project-a").await;
        for round in 0..8 {
            let parent = create(&db, input("project-a", &format!("parent-{round}")))
                .await
                .unwrap();
            let existing = create(&db, child("project-a", &parent, "existing"))
                .await
                .unwrap();
            let emitter = crate::services::testing::CapturingEmitter::default();
            let process_state = std::sync::Arc::default();
            let (created, deleted) = tokio::join!(
                create(&db, child("project-a", &parent, "racer")),
                delete(&db, &emitter, &process_state, &parent.id, "device"),
            );
            let orphans = db
                .query_opt_text(
                    "SELECT id FROM threads WHERE parent_thread_id IS NOT NULL
                       AND parent_thread_id NOT IN (SELECT id FROM threads)",
                    (),
                )
                .await
                .unwrap();
            assert_eq!(orphans, None, "round {round}: an orphaned child");
            let parent_left = get(&db, &parent.id).await.unwrap().is_some();
            let existing_left = get(&db, &existing.id).await.unwrap().is_some();
            assert_eq!(
                parent_left, existing_left,
                "round {round}: the subtree was partly deleted"
            );
            assert_eq!(parent_left, deleted.is_err(), "round {round}");
            if let Ok(racer) = created {
                assert_eq!(
                    get(&db, &racer.id).await.unwrap().is_some(),
                    parent_left,
                    "round {round}: the created child outlived or predeceased its parent"
                );
            }
        }
    }

    fn input(project_id: &str, name: &str) -> CreateThread {
        CreateThread {
            name: Some(name.into()),
            ..unnamed(project_id)
        }
    }

    /// A create as the launch surface sends it: an opening and a model, and no
    /// claim about what the topic is called.
    fn unnamed(project_id: &str) -> CreateThread {
        CreateThread {
            parent_thread_id: None,
            project_id: project_id.into(),
            name: None,
            jurisdiction: Some("Own this topic".into()),
            definition: None,
            model: None,
        }
    }

    #[tokio::test]
    async fn creation_mints_the_starter_record_before_any_database_resource_access() {
        let db = db("thread-eager-database.db").await;
        seed_project(&db, "project-a").await;

        let thread = create(&db, input("project-a", "roadmap")).await.unwrap();
        let path = db
            .path()
            .parent()
            .unwrap()
            .join("thread-databases")
            .join(format!("{}.db", thread.id));
        assert!(path.is_file(), "thread creation must mint its database");

        let store = crate::threads::db_store::open_path(path).await.unwrap();
        let shape = store
            .query_one(
                "SELECT
                   (SELECT COUNT(*) FROM sqlite_schema WHERE name = '_cairn_rulings'),
                   (SELECT COUNT(*) FROM intent WHERE id = 1 AND updated_at IS NULL),
                   (SELECT COUNT(*) FROM journal WHERE resolved_at IS NULL),
                   (SELECT COUNT(*) FROM headlines),
                   (SELECT COUNT(*) FROM cairn_schema_migrations WHERE version IN ('0001', '0002', '0005', '0006'))",
                (),
                |row| {
                    Ok((
                        row.i64(0)?,
                        row.i64(1)?,
                        row.i64(2)?,
                        row.i64(3)?,
                        row.i64(4)?,
                    ))
                },
            )
            .await
            .unwrap();
        // A fresh store passes the import guard (0002 runs on an empty table)
        // and is born with an unwritten intent row, an empty journal and no
        // headlines.
        assert_eq!(shape, (0, 1, 0, 0, 4));
    }

    /// An absent name is the server's cue to allocate, and allocation counts
    /// within one project only — a `thread-1` in another project is a different
    /// address, not a taken one.
    #[tokio::test]
    async fn an_absent_name_allocates_a_project_scoped_placeholder() {
        let db = db("thread-placeholder-allocation.db").await;
        seed_project(&db, "project-a").await;
        seed_project(&db, "project-b").await;

        create(&db, unnamed("project-a")).await.unwrap();
        create(&db, unnamed("project-a")).await.unwrap();
        assert_eq!(
            create(&db, unnamed("project-b")).await.unwrap().name,
            "thread-1"
        );

        // An explicit name is still taken verbatim, still validated, and still
        // collides with itself.
        assert_eq!(
            create(&db, input("project-a", "roadmap"))
                .await
                .unwrap()
                .name,
            "roadmap"
        );
        assert!(create(&db, input("project-a", "Roadmap")).await.is_err());
        create(&db, input("project-a", "roadmap"))
            .await
            .unwrap_err();
    }

    /// Allocation is max-plus-one over the exact `thread-<n>` shape. A high
    /// suffix already in the project advances it, and names that merely start
    /// with `thread-` are somebody's chosen name rather than counters.
    #[tokio::test]
    async fn allocation_advances_past_the_highest_placeholder_and_ignores_lookalikes() {
        let db = db("thread-placeholder-max.db").await;
        seed_project(&db, "project-a").await;

        create(&db, input("project-a", "thread-41")).await.unwrap();
        create(&db, input("project-a", "thread-safety"))
            .await
            .unwrap();
        create(&db, input("project-a", "thread-9-notes"))
            .await
            .unwrap();
        assert_eq!(
            create(&db, unnamed("project-a")).await.unwrap().name,
            "thread-42"
        );
    }

    /// An address stays spent after the thread holding it stops using it.
    ///
    /// Renaming is this feature's designed path rather than an edge case — every
    /// thread leaves its placeholder inside its first turn — so an allocator
    /// reading only live names would put `thread-1` back in circulation within a
    /// minute of handing it out, and the route captured at creation would later
    /// open somebody else's conversation.
    #[tokio::test]
    async fn a_vacated_placeholder_is_never_reissued() {
        let db = db("thread-placeholder-durability.db").await;
        seed_project(&db, "project-a").await;

        let renamed = create(&db, unnamed("project-a")).await.unwrap();
        assert_eq!(renamed.name, "thread-1");
        update(
            &db,
            UpdateThread {
                id: renamed.id.clone(),
                name: Some("placement".into()),
                jurisdiction: None,
                definition: None,
                status: None,
                model: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            create(&db, unnamed("project-a")).await.unwrap().name,
            "thread-2",
            "renaming off thread-1 does not return that address to the pool"
        );

        let deleted = create(&db, unnamed("project-a")).await.unwrap();
        assert_eq!(deleted.name, "thread-3");
        let _ = delete(
            &db,
            &crate::services::testing::CapturingEmitter::new(),
            &std::sync::Arc::default(),
            &deleted.id,
            "test-device",
        )
        .await
        .unwrap();
        assert_eq!(
            create(&db, unnamed("project-a")).await.unwrap().name,
            "thread-4",
            "deleting the newest thread does not reissue its address either"
        );
    }

    /// Many launches at once must produce many distinct addresses. Reading the
    /// counter, bumping it, and inserting share one transaction, so a loser
    /// re-runs the whole decision instead of committing a name a winner already
    /// took — and each thread still gets exactly the one session creation
    /// promises.
    #[tokio::test]
    async fn concurrent_unnamed_creates_allocate_a_contiguous_unique_run() {
        let db = std::sync::Arc::new(db("thread-placeholder-concurrent.db").await);
        seed_project(&db, "project-a").await;

        const LAUNCHES: usize = 8;
        let mut handles = Vec::new();
        for _ in 0..LAUNCHES {
            let db = db.clone();
            handles.push(cairn_common::task::spawn(async move {
                create(&db, unnamed("project-a")).await
            }));
        }
        let mut names = Vec::new();
        for handle in handles {
            names.push(
                handle
                    .await
                    .unwrap()
                    .expect("every launch gets an address")
                    .name,
            );
        }
        names.sort();
        names.dedup();
        let mut expected: Vec<String> = (1..=LAUNCHES).map(|n| format!("thread-{n}")).collect();
        expected.sort();
        assert_eq!(names, expected, "one contiguous run of unique placeholders");

        let sessions = db
            .query_one(
                format!(
                    "SELECT COUNT(*) FROM sessions s JOIN jobs j ON j.id = s.job_id
                     WHERE j.thread_id IS NOT NULL AND {}",
                    crate::threads::SESSION_JOB_SHAPE
                ),
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(
            sessions, LAUNCHES as i64,
            "each allocated thread has one session"
        );
    }

    #[tokio::test]
    async fn create_rolls_back_the_thread_row_when_session_establishment_fails() {
        let db = db("thread-create-atomicity.db").await;
        seed_project(&db, "project-a").await;

        // Force the composed session INSERT to fail by hiding its table
        // (DDL needs the exclusive transaction path).
        db.exclusive(|conn| {
            Box::pin(async move {
                conn.execute("ALTER TABLE sessions RENAME TO sessions_hidden", ())
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        let refused = create(&db, input("project-a", "roadmap")).await;
        assert!(refused.is_err(), "creation must fail without sessions");
        let leftover = db
            .query_one("SELECT COUNT(*) FROM threads", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(leftover, 0, "a failed create must leave no thread row");

        // The name is free again: restore the table and the same create lands
        // thread, job, and session together.
        db.exclusive(|conn| {
            Box::pin(async move {
                conn.execute("ALTER TABLE sessions_hidden RENAME TO sessions", ())
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        let thread = create(&db, input("project-a", "roadmap")).await.unwrap();
        let sessions = db
            .query_one(
                "SELECT COUNT(*) FROM sessions s JOIN jobs j ON j.id = s.job_id WHERE j.thread_id = ?1",
                params![thread.id],
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(sessions, 1, "retry creates thread and session together");
    }

    /// An allocated name is spent only if the whole creation commits. A session
    /// that fails takes the suffix down with the row, so the retry is not left
    /// stepping over a number nothing holds.
    #[tokio::test]
    async fn a_rolled_back_create_does_not_consume_the_allocated_suffix() {
        let db = db("thread-placeholder-rollback.db").await;
        seed_project(&db, "project-a").await;

        db.exclusive(|conn| {
            Box::pin(async move {
                conn.execute("ALTER TABLE sessions RENAME TO sessions_hidden", ())
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        assert!(create(&db, unnamed("project-a")).await.is_err());
        db.exclusive(|conn| {
            Box::pin(async move {
                conn.execute("ALTER TABLE sessions_hidden RENAME TO sessions", ())
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        assert_eq!(
            create(&db, unnamed("project-a")).await.unwrap().name,
            "thread-1",
            "the uncommitted suffix is still free"
        );
    }

    #[tokio::test]
    async fn crud_roundtrip_and_project_scoped_uniqueness() {
        let db = db("thread-crud-roundtrip.db").await;
        seed_project(&db, "project-a").await;
        seed_project(&db, "project-b").await;

        let created = create(&db, input("project-a", "roadmap")).await.unwrap();
        let first_job = super::super::ensure_thread_session(&db, &created.id)
            .await
            .unwrap();
        let second_job = super::super::ensure_thread_session(&db, &created.id)
            .await
            .unwrap();
        assert_eq!(first_job, second_job, "a live thread session is reused");
        let shape: (Option<String>, Option<String>, Option<String>, String, String) = db
            .query_one(
                "SELECT execution_id, issue_id, thread_id, node_name, agent_config_id FROM jobs WHERE id = ?1",
                params![first_job],
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?, row.text(3)?, row.text(4)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            shape,
            (
                None,
                None,
                Some(created.id.clone()),
                "thread".into(),
                "thread".into()
            )
        );
        assert_eq!(get(&db, &created.id).await.unwrap(), Some(created.clone()));
        assert_eq!(list(&db, "project-a").await.unwrap(), vec![created]);
        assert!(create(&db, input("project-b", "roadmap")).await.is_ok());
    }

    /// Reopening is when routing comes back, so it is when the session and its
    /// derived trigger index are rebuilt. A definition edited while the thread
    /// was closed would otherwise leave a reopened thread deaf to its own
    /// triggers until something unrelated happened to prompt it.
    #[tokio::test]
    async fn reopening_rebuilds_the_derived_trigger_index_from_the_stored_definition() {
        let db = db("thread-reopen-triggers.db").await;
        seed_project(&db, "project-a").await;
        let thread = create(&db, input("project-a", "roadmap")).await.unwrap();

        let update =
            |definition: Option<&str>, status: Option<crate::models::ThreadStatus>| UpdateThread {
                id: thread.id.clone(),
                name: None,
                jurisdiction: None,
                definition: definition.map(|value| Some(value.to_string())),
                status,
                model: None,
            };
        async fn derived_count(db: &LocalDb) -> i64 {
            db.query_one(
                "SELECT COUNT(*) FROM wake_subscriptions WHERE id LIKE 'derived:thread:%'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap()
        }

        update_thread(&db, update(None, Some(crate::models::ThreadStatus::Closed))).await;

        let definition = serde_json::json!({
            "agent": "thread",
            "triggers": [{
                "fact": "attention",
                "detailUri": "cairn://p/project-a/9",
                "status": ["merged", "closed", "failed"]
            }]
        })
        .to_string();
        update_thread(&db, update(Some(&definition), None)).await;
        assert_eq!(
            derived_count(&db).await,
            0,
            "a closed thread establishes nothing, so it grows no standing routes"
        );

        update_thread(&db, update(None, Some(crate::models::ThreadStatus::Active))).await;
        assert_eq!(
            derived_count(&db).await,
            1,
            "reopening rebuilds the index from the definition written while closed"
        );
    }

    async fn update_thread(db: &LocalDb, input: UpdateThread) {
        update(db, input).await.unwrap();
    }

    #[tokio::test]
    async fn create_stamps_an_explicit_model_and_backend_on_the_session_job() {
        let db = db("thread-create-model.db").await;
        seed_project(&db, "project-a").await;
        let mut create_input = input("project-a", "roadmap");
        create_input.model = Some(crate::models::ModelSelection::new(
            "codex",
            "gpt-5.6-sol".into(),
        ));
        let thread = create(&db, create_input).await.unwrap();
        // Address the session job by its shape, not by "some job of this thread":
        // descendants carry the thread's id too, so an unfiltered match is only
        // unambiguous while the thread has never spawned anything.
        let stamped: (Option<String>, String) = db
            .query_one(
                format!(
                    "SELECT j.model, s.backend FROM jobs j
                     JOIN sessions s ON s.job_id = j.id
                     WHERE j.thread_id = ?1 AND {}",
                    crate::threads::SESSION_JOB_SHAPE
                ),
                params![thread.id],
                |row| Ok((row.opt_text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(stamped, (Some("gpt-5.6-sol".into()), "codex".into()));
    }

    /// A thread model edit stores the offer as the catalog spells it, and
    /// refuses one the session job's model name could not carry.
    #[tokio::test]
    async fn a_thread_model_edit_is_resolved_through_the_catalog() {
        use crate::models::{Model, ModelSelection};
        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
                .await
                .unwrap();
        let search = std::sync::Arc::new(
            crate::storage::SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep())
                .unwrap(),
        );
        let orch = crate::orchestrator::OrchestratorBuilder::new(
            std::sync::Arc::new(crate::db::DbState::new(std::sync::Arc::new(local), search)),
            std::sync::Arc::new(crate::services::testing::TestServicesBuilder::new().build()),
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
        seed_project(db, "project-a").await;
        let thread = create(db, input("project-a", "roadmap")).await.unwrap();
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

        // An explicit qualifier carries the provider even when the native name does not.
        update_with_lifecycle(
            &orch,
            db,
            edit("claude", "inference/Qwen/Qwen3.6-35B-A3B"),
            ThreadEditor::Agent,
        )
        .await
        .unwrap();
        // The agent-facing patch names no provider, so a bare id two
        // providers offer is refused naming each.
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

    /// Changing a live thread's model lands on the same column creation writes,
    /// so a thread has one model fact rather than a creation-time one and a
    /// later one that can disagree. Every other field survives the change.
    #[tokio::test]
    async fn update_leaves_the_session_job_model_to_the_provider_change_transition() {
        let db = db("thread-update-model.db").await;
        seed_project(&db, "project-a").await;
        let thread = create(&db, input("project-a", "roadmap")).await.unwrap();
        // A task the session spawned carries the thread's id as well; the model
        // change must address the session by its shape, never "a job of this
        // thread".
        db.execute_script(format!(
            "INSERT INTO jobs(id, thread_id, parent_job_id, project_id, node_name, uri_segment,
                              status, model, created_at, updated_at)
             VALUES ('task-1', '{}', (SELECT id FROM jobs WHERE thread_id = '{}' AND parent_job_id IS NULL),
                     'project-a', 'Survey', 'survey', 'complete', 'sonnet', 9, 9);",
            thread.id, thread.id
        ))
        .await
        .unwrap();

        let session_model_sql = format!(
            "SELECT j.model FROM jobs j WHERE j.thread_id = ?1 AND {}",
            crate::threads::SESSION_JOB_SHAPE
        );
        let model_before = db
            .query_one(&session_model_sql, params![thread.id.clone()], |row| {
                row.opt_text(0)
            })
            .await
            .unwrap();

        let updated = update(
            &db,
            UpdateThread {
                id: thread.id.clone(),
                name: None,
                jurisdiction: None,
                definition: None,
                status: None,
                model: Some(crate::models::ModelSelection::new(
                    "codex",
                    "gpt-5.6-sol".into(),
                )),
            },
        )
        .await
        .unwrap();

        assert_eq!(
            updated.thread.name, thread.name,
            "the thread row is untouched"
        );
        assert_eq!(updated.thread.jurisdiction, thread.jurisdiction);
        let session_model = db
            .query_one(
                format!(
                    "SELECT j.model FROM jobs j WHERE j.thread_id = ?1 AND {}",
                    crate::threads::SESSION_JOB_SHAPE
                ),
                params![thread.id],
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            session_model, model_before,
            "the model belongs to the provider-change transition, which commits it \
             with the session swap it has to agree with; writing it here too would \
             let it survive a rotation that failed"
        );
        let task_model = db
            .query_one("SELECT model FROM jobs WHERE id = 'task-1'", (), |row| {
                row.opt_text(0)
            })
            .await
            .unwrap();
        assert_eq!(
            task_model.as_deref(),
            Some("sonnet"),
            "a spawned task keeps the model it ran with"
        );
    }

    #[tokio::test]
    async fn delete_explicitly_removes_direct_dependents() {
        let db = db("thread-crud-delete.db").await;
        seed_project(&db, "project-a").await;
        let thread = create(&db, input("project-a", "roadmap")).await.unwrap();

        db.execute_script(format!(
            "INSERT INTO comments(id, thread_id, content, source, created_at)
             VALUES ('comment-1', '{}', 'hello', 'user', 1);
             INSERT INTO messages(id, channel_type, channel_id, sender_name, content, created_at)
             VALUES ('message-1', 'thread', '{}', 'system', 'hello', 1);
             INSERT INTO issues(id, project_id, number, title, parent_thread_id, created_at, updated_at)
             VALUES ('child-1', 'project-a', 1, 'Child', '{}', 1, 1);
             INSERT INTO jobs(id, thread_id, project_id, node_name, recipe_node_id, status, created_at, updated_at)
             VALUES ('job-1', '{}', 'project-a', 'thread', 'thread', 'pending', 1, 1);
             INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at, start_mode)
             VALUES ('run-1', 'project-a', 'job-1', 'live', 1, 1, 'resume');
             INSERT INTO sessions(id, job_id, created_at, updated_at)
             VALUES ('session-1', 'job-1', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, created_at, updated_at)
             VALUES ('turn-1', 'session-1', 'run-1', 'job-1', 1, 1, 1);
             INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('event-1', 'run-1', 1, 1, 'message', '{{}}', 1, 'turn-1');
             INSERT INTO thread_compactions(job_id, generation, source_session_id, recency_start_block, source_bytes, candidate_bytes, trigger, created_at)
             VALUES ('job-1', 1, 'session-1', 0, 10, 5, 'manual', 1);
             INSERT INTO thread_compaction_entries(job_id, generation, position, source_kind, overview, content_uri, start_block, end_block)
             VALUES ('job-1', 1, 1, 'interstitial', 'summary', 'cairn://p/p/1', 0, 1);
             UPDATE jobs SET current_turn_id = 'turn-1', resume_session_id = 'session-1' WHERE id = 'job-1';",
            thread.id, thread.id, thread.id, thread.id
        ))
        .await
        .unwrap();

        db.execute(
            "INSERT INTO issue_endorsements(issue_id,principal_key,reason,since)
             VALUES ('thread-deleted-work',?1,'remember',1)",
            params![format!("thread:{}", thread.id)],
        )
        .await
        .unwrap();
        assert!(
            delete(
                &db,
                &crate::services::testing::CapturingEmitter::new(),
                &std::sync::Arc::default(),
                &thread.id,
                "test-device",
            )
            .await
            .unwrap()
            .0
        );
        assert_eq!(
            db.query_opt_text(
                "SELECT ended_by FROM issue_endorsements WHERE issue_id='thread-deleted-work'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("thread_deleted")
        );
        assert_eq!(db.query_one(
            "SELECT COUNT(*) FROM issue_endorsement_events WHERE issue_id='thread-deleted-work' AND action='release' AND cause='thread_deleted'", (), |row| row.i64(0),
        ).await.unwrap(), 1);
        for table in [
            "comments",
            "messages",
            "events",
            "turns",
            "sessions",
            "runs",
            "thread_compaction_entries",
            "thread_compactions",
            "jobs",
            "threads",
        ] {
            let count = db
                .query_one(format!("SELECT COUNT(*) FROM {table}"), (), |row| {
                    row.i64(0)
                })
                .await
                .unwrap();
            assert_eq!(count, 0, "{table}");
        }
        let parent = db
            .query_one(
                "SELECT parent_thread_id FROM issues WHERE id = 'child-1'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(parent, None);
    }
}
