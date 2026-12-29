use crate::error::CairnError;
use crate::models::{CreateThread, Thread, ThreadStatus};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_core_base::threads::queries::{get_conn, home_of};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;
use cairn_uri::thread_name::ROOT_THREAD_NAME;
use cairn_uri::ThreadHome;
use serde::{Deserialize, Serialize};

pub const CHARTER: &str = "The project's Home chat: catches the operator up, sets direction, and plans across the project's threads.";

pub const CANDIDATE_NAMES: [&str; 2] = ["general", "main"];

const WORKING_CHARS: usize = 3_000;
const ERA_CHARS: usize = 2_000;
const OPEN_NOTE_CHARS: usize = 400;
const OPEN_ROWS: usize = 20;

pub fn refuse_name(name: &str) -> Result<(), String> {
    if name == ROOT_THREAD_NAME {
        return Err(format!(
            "thread name '{ROOT_THREAD_NAME}' is reserved for the project's own root thread, its Home chat, which Cairn creates; choose another name"
        ));
    }
    Ok(())
}

pub fn refuse_parent(parent: &Thread) -> Result<(), String> {
    refuse_parent_home(&home_of(parent))
}

pub fn refuse_parent_home(parent: &ThreadHome) -> Result<(), String> {
    if parent.is_root() {
        return Err(
            "the root thread takes no child threads: the project's threads are its peers, so make this one top-level"
                .to_string(),
        );
    }
    Ok(())
}

pub fn refuse_edit(
    thread: &Thread,
    name: Option<&str>,
    status: Option<ThreadStatus>,
) -> Result<(), String> {
    if let Some(name) = name.filter(|name| *name != thread.name) {
        if thread.is_root {
            return Err(fixed("renamed"));
        }
        refuse_name(name)?;
    }
    if thread.is_root && status.is_some_and(|status| !status.is_active()) {
        return Err(fixed("closed"));
    }
    Ok(())
}

pub fn refuse_move(thread: &Thread) -> Result<(), String> {
    if thread.is_root {
        return Err(fixed("moved"));
    }
    Ok(())
}

pub fn refuse_delete(thread: &Thread) -> Result<(), String> {
    if thread.is_root {
        return Err(fixed("deleted"));
    }
    Ok(())
}

fn fixed(act: &str) -> String {
    format!(
        "the root thread is the project's Home chat and lasts as long as the project: it cannot be {act}"
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RootCandidate {
    pub id: String,
    pub name: String,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RootThreadState {
    pub root: Option<Thread>,
    pub candidates: Vec<RootCandidate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum RootSource {
    Fresh {
        declined: Vec<String>,
    },
    #[serde(rename_all = "camelCase")]
    Migrate {
        thread_id: String,
    },
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializedRoot {
    pub thread: Thread,
    pub created: bool,
}

async fn named_conn(
    conn: &TrackedConnection,
    project_id: &str,
    name: &str,
) -> DbResult<Option<Thread>> {
    let resolved = cairn_db::lineage::resolve_thread_home_in_project_conn(
        conn,
        project_id,
        &ThreadHome::top(name),
    )
    .await?;
    match resolved.filter(|resolved| resolved.via_alias.is_none()) {
        Some(resolved) => get_conn(conn, &resolved.thread_id).await,
        None => Ok(None),
    }
}

pub async fn find_conn(conn: &TrackedConnection, project_id: &str) -> DbResult<Option<Thread>> {
    named_conn(conn, project_id, ROOT_THREAD_NAME).await
}

pub async fn find(db: &LocalDb, project_id: &str) -> Result<Option<Thread>, CairnError> {
    let project_id = project_id.to_string();
    Ok(db
        .read(move |conn| {
            let project_id = project_id.clone();
            Box::pin(async move { find_conn(conn, &project_id).await })
        })
        .await?)
}

async fn require_project_conn(conn: &TrackedConnection, project_id: &str) -> DbResult<()> {
    let mut rows = conn
        .query("SELECT 1 FROM projects WHERE id = ?1", params![project_id])
        .await?;
    match rows.next().await? {
        Some(_) => Ok(()),
        None => Err(DbError::Row(format!("project not found: {project_id}"))),
    }
}

async fn candidates_conn(
    conn: &TrackedConnection,
    project_id: &str,
) -> DbResult<Vec<RootCandidate>> {
    let mut candidates = Vec::new();
    for name in CANDIDATE_NAMES {
        if let Some(thread) = named_conn(conn, project_id, name)
            .await?
            .filter(|thread| thread.status.is_active())
        {
            candidates.push(RootCandidate {
                id: thread.id,
                name: thread.name,
                updated_at: thread.updated_at,
            });
        }
    }
    Ok(candidates)
}

pub async fn state(db: &LocalDb, project_id: &str) -> Result<RootThreadState, CairnError> {
    let project_id = project_id.to_string();
    Ok(db
        .read(move |conn| {
            let project_id = project_id.clone();
            Box::pin(async move {
                require_project_conn(conn, &project_id).await?;
                let root = find_conn(conn, &project_id).await?;
                let candidates = match root {
                    Some(_) => Vec::new(),
                    None => candidates_conn(conn, &project_id).await?,
                };
                Ok(RootThreadState { root, candidates })
            })
        })
        .await?)
}

pub async fn route_initial_provider(orch: &crate::orchestrator::Orchestrator, project_id: &str) {
    match find(&orch.db.local, project_id).await {
        Ok(Some(root)) => super::route_initial_provider(orch, &root.id).await,
        Ok(None) => {}
        Err(error) => {
            log::warn!("project {project_id}: its root thread could not be read: {error}")
        }
    }
}

pub async fn birth_conn(conn: &TrackedConnection, project_id: &str, now: i64) -> DbResult<Thread> {
    let input = CreateThread {
        project_id: project_id.to_string(),
        name: Some(ROOT_THREAD_NAME.to_string()),
        jurisdiction: Some(CHARTER.to_string()),
        definition: None,
        model: None,
        parent_thread_id: None,
    };
    let birth = super::crud::Birth {
        root: true,
        ..super::crud::Birth::default()
    };
    let id = cairn_common::ids::mint_child(project_id);
    super::crud::birth_conn(conn, &input, &id, now, &birth).await
}

pub async fn initialize(
    db: &LocalDb,
    project_id: &str,
    source: RootSource,
) -> Result<InitializedRoot, CairnError> {
    let now = chrono::Utc::now().timestamp();
    Ok(db
        .exclusive(|conn| {
            let (project_id, source) = (project_id.to_string(), source.clone());
            Box::pin(async move {
                require_project_conn(conn, &project_id).await?;
                if let Some(thread) = find_conn(conn, &project_id).await? {
                    return Ok(InitializedRoot {
                        thread,
                        created: false,
                    });
                }
                let digest = match &source {
                    RootSource::Fresh { declined } => {
                        let unseen = candidates_conn(conn, &project_id)
                            .await?
                            .into_iter()
                            .find(|candidate| !declined.contains(&candidate.id));
                        if let Some(unseen) = unseen {
                            return Err(DbError::Row(format!(
                                "this project now has an active {} thread to start from; start from it, or start fresh to pass it over",
                                unseen.name
                            )));
                        }
                        None
                    }
                    RootSource::Migrate { thread_id } => {
                        Some(digest_conn(conn, &project_id, thread_id).await?)
                    }
                };
                let thread = birth_conn(conn, &project_id, now).await?;
                if let Some(digest) = digest {
                    write_digest_conn(conn, &thread.id, &digest).await?;
                }
                Ok(InitializedRoot {
                    thread,
                    created: true,
                })
            })
        })
        .await?)
}

struct Digest {
    intent: String,
    note: String,
    refs: Vec<String>,
}

fn clip(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.chars().count() <= max {
        return text.to_string();
    }
    let mut cut: String = text.chars().take(max.saturating_sub(1)).collect();
    cut.push('…');
    cut
}

async fn digest_conn(
    conn: &TrackedConnection,
    project_id: &str,
    thread_id: &str,
) -> DbResult<Digest> {
    let source = get_conn(conn, thread_id)
        .await?
        .filter(|thread| {
            thread.project_id == project_id
                && thread.parent_thread_id.is_none()
                && thread.status.is_active()
                && CANDIDATE_NAMES.contains(&thread.name.as_str())
        })
        .ok_or_else(|| {
            DbError::Row(format!(
                "the root thread starts from this project's own active {} thread, or fresh; {thread_id} is neither",
                CANDIDATE_NAMES.join(" or ")
            ))
        })?;
    let (key, home) = cairn_db::lineage::home_for_thread_conn(conn, thread_id)
        .await?
        .ok_or_else(|| DbError::Row(format!("thread {thread_id} has no home")))?;
    let uri = cairn_uri::build_thread_uri(&key, &home);

    let mut rows = conn
        .query(
            "SELECT current_intent, working FROM thread_intent WHERE thread_id = ?1 AND id = 1",
            params![thread_id],
        )
        .await?;
    let row = rows.next().await?.ok_or_else(|| {
        DbError::Row(format!(
            "{uri} has no record in the database yet, so there is no digest to carry over"
        ))
    })?;
    let (intent, working) = (row.text(0)?, row.text(1)?);
    drop(rows);

    let mut note = format!(
        "Digest of {uri}, carried over when this root thread was started. That thread is unchanged and still owns its open items; its full record is at {uri}/db.\n"
    );
    if !working.trim().is_empty() {
        note.push_str(&format!(
            "\n### What was in motion\n\n{}\n",
            clip(&working, WORKING_CHARS)
        ));
    }

    let mut rows = conn
        .query(
            "SELECT id, kind, note FROM thread_journal
              WHERE thread_id = ?1 AND kind IN ('watch', 'question', 'queue')
                AND resolved_at IS NULL ORDER BY id DESC",
            params![thread_id],
        )
        .await?;
    let mut open = Vec::new();
    while let Some(row) = rows.next().await? {
        open.push((row.i64(0)?, row.text(1)?, row.text(2)?));
    }
    drop(rows);
    if !open.is_empty() {
        note.push_str("\n### Its open items\n\n");
        for (id, kind, text) in open.iter().take(OPEN_ROWS) {
            note.push_str(&format!(
                "- {kind}: {} ({uri}/db/journal/{id})\n",
                clip(text, OPEN_NOTE_CHARS)
            ));
        }
        if open.len() > OPEN_ROWS {
            note.push_str(&format!(
                "- and {} older, at {uri}/db/journal\n",
                open.len() - OPEN_ROWS
            ));
        }
    }

    let mut rows = conn
        .query(
            "SELECT line, ref FROM thread_headlines
              WHERE thread_id = ?1 AND until > strftime('%Y-%m-%dT%H:%M:%SZ','now')
              ORDER BY id DESC",
            params![thread_id],
        )
        .await?;
    let mut headlines = String::new();
    while let Some(row) = rows.next().await? {
        headlines.push_str(&format!("- {} ({})\n", row.text(0)?, row.text(1)?));
    }
    drop(rows);
    if !headlines.is_empty() {
        note.push_str(&format!("\n### Its live headlines\n\n{headlines}"));
    }

    let mut rows = conn
        .query(
            &format!(
                "SELECT e.summary FROM jobs j JOIN thread_eras e ON e.job_id = j.id
                  WHERE j.thread_id = ?1 AND {}
                  ORDER BY e.ended_at DESC, e.seq DESC LIMIT 1",
                super::SESSION_JOB_SHAPE
            ),
            params![thread_id],
        )
        .await?;
    if let Some(row) = rows.next().await? {
        note.push_str(&format!(
            "\n### Its latest history summary\n\n{}\n",
            clip(&row.text(0)?, ERA_CHARS)
        ));
    }
    drop(rows);

    debug_assert_eq!(home, home_of(&source));
    Ok(Digest {
        intent,
        note,
        refs: vec![uri.clone(), format!("{uri}/db")],
    })
}

async fn write_digest_conn(
    conn: &TrackedConnection,
    root_id: &str,
    digest: &Digest,
) -> DbResult<()> {
    let refs = serde_json::to_string(&digest.refs)
        .map_err(|error| DbError::Row(format!("the digest's links do not encode: {error}")))?;
    conn.execute(
        "UPDATE thread_intent SET current_intent = ?2 WHERE thread_id = ?1 AND id = 1",
        params![root_id, digest.intent.as_str()],
    )
    .await?;
    conn.execute(
        "INSERT INTO thread_journal(thread_id, id, kind, note, refs)
         VALUES (?1, 1, 'reference', ?2, ?3)",
        params![root_id, digest.note.as_str(), refs.as_str()],
    )
    .await?;
    Ok(())
}
