use crate::error::CairnError;
use crate::models::Thread;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};

pub const HEADLINE_READER_AT_SQL: &str = "SELECT CASE
    WHEN EXISTS (SELECT 1 FROM thread_moves WHERE thread_id = ?1 AND at <= unixepoch(?2))
      THEN (SELECT to_parent_id FROM thread_moves WHERE thread_id = ?1 AND at <= unixepoch(?2)
             ORDER BY at DESC, rowid DESC LIMIT 1)
    WHEN EXISTS (SELECT 1 FROM thread_moves WHERE thread_id = ?1)
      THEN (SELECT from_parent_id FROM thread_moves WHERE thread_id = ?1
             ORDER BY at, rowid LIMIT 1)
    ELSE (SELECT parent_thread_id FROM threads WHERE id = ?1)
  END";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MoveActor {
    Operator,
    Thread(String),
}

impl MoveActor {
    fn stored(&self) -> String {
        match self {
            MoveActor::Operator => "operator".to_string(),
            MoveActor::Thread(id) => format!("thread:{id}"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct MoveThread {
    pub id: String,
    pub parent: Option<String>,
    pub name: Option<String>,
    pub actor: MoveActor,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Reader {
    Operator,
    Thread { id: String, uri: String },
}

impl Reader {
    pub fn label(&self) -> &str {
        match self {
            Reader::Operator => "the operator",
            Reader::Thread { uri, .. } => uri,
        }
    }

    fn thread_id(&self) -> Option<&str> {
        match self {
            Reader::Operator => None,
            Reader::Thread { id, .. } => Some(id),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandedQuestion {
    pub uri: String,
    #[serde(default)]
    pub old_uri: String,
    pub told_old_reader: bool,
    #[serde(default)]
    pub forwarded: bool,
}

fn counted(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Handover {
    pub old_uri: String,
    pub new_uri: String,
    pub from: Reader,
    pub to: Reader,
    pub moved_by: String,
    pub questions: Vec<HandedQuestion>,
    pub mooted_forwards: Vec<String>,
    pub cursor: Option<i64>,
}

pub struct ThreadMove {
    pub move_id: String,
    pub previous: Thread,
    pub thread: Thread,
    pub parents: Vec<Thread>,
    pub took_former_address: Option<cairn_core_base::threads::aliases::TakenAddress>,
    pub flat_address_notice: Option<String>,
    pub handover: Handover,
    mooted: crate::authorization::prompts::MootedForwards,
}

impl ThreadMove {
    pub fn db_changes(&self) -> Vec<serde_json::Value> {
        let mut changes = vec![crate::notify::thread_update_db_change(
            &self.previous,
            &self.thread,
        )];
        for parent in &self.parents {
            changes.push(crate::notify::thread_db_change(parent, "update"));
        }
        changes
    }

    pub fn summary(&self) -> String {
        let handover = &self.handover;
        let mut out = format!(
            "Moved thread {} to {}. It reports to {} now; its former address resolves to it.",
            handover.old_uri,
            handover.new_uri,
            handover.to.label()
        );
        if !handover.questions.is_empty() {
            out.push_str(&format!(
                " Handed {} from {} to {}: {}.",
                counted(handover.questions.len(), "open question", "open questions"),
                handover.from.label(),
                handover.to.label(),
                handover
                    .questions
                    .iter()
                    .map(|question| question.uri.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        if !handover.mooted_forwards.is_empty() {
            out.push_str(&format!(
                " Closed as moot {} had opened to the operator: {}.",
                if handover.mooted_forwards.len() == 1 {
                    format!("the forward {}", handover.from.label())
                } else {
                    format!("the forwards {}", handover.from.label())
                },
                handover.mooted_forwards.join(", ")
            ));
        }
        if let Some(cursor) = handover.cursor {
            out.push_str(&format!(
                " Its headlines through #{cursor} were read by {} and will not be shown to {}.",
                handover.from.label(),
                handover.to.label()
            ));
        }
        if let Some(taken) = &self.took_former_address {
            out.push_str(&format!(" {}.", taken.notice()));
        }
        if let Some(notice) = &self.flat_address_notice {
            out.push_str(&format!(" {notice}."));
        }
        out
    }
}

impl ThreadMove {
    fn preview(&self) -> String {
        let handover = &self.handover;
        let mut out = format!(
            "Would move thread {} to {}, reporting to {}",
            handover.old_uri,
            handover.new_uri,
            handover.to.label()
        );
        match handover.questions.len() {
            0 => {}
            1 => out.push_str(", handing it 1 open question"),
            n => out.push_str(&format!(", handing it {n} open questions")),
        }
        if let Some(notice) = &self.flat_address_notice {
            out.push_str(&format!(". {notice}"));
        }
        out.push_str(". Preview only: nothing changed.");
        out
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub static FAIL_BEFORE_COMMIT: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
#[cfg(any(test, feature = "test-utils"))]
pub static SKIP_NOTICES: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

pub async fn move_thread(
    orch: &Orchestrator,
    db: &LocalDb,
    input: MoveThread,
) -> Result<ThreadMove, CairnError> {
    validate_requested_name(&input)?;
    let newest = cairn_core_base::threads::headlines::newest(db, &input.id).await?;
    let now = chrono::Utc::now().timestamp();
    let process_state = orch.process_state.clone();
    let mut committed = db
        .write(|conn| {
            let input = input.clone();
            let process_state = process_state.clone();
            Box::pin(async move { move_conn(conn, &input, newest, now, &process_state).await })
        })
        .await
        .map_err(CairnError::from)?;
    #[cfg(any(test, feature = "test-utils"))]
    let skip_notices = SKIP_NOTICES.lock().unwrap().contains(&input.id);
    #[cfg(not(any(test, feature = "test-utils")))]
    let skip_notices = false;
    if !skip_notices {
        deliver_move_notices(orch, db, &committed.move_id).await;
    }
    std::mem::take(&mut committed.mooted)
        .deliver(orch, db)
        .await;
    crate::notifications::parent_wakes::deliver_due_in(orch, db, now).await;
    Ok(committed)
}

pub async fn preview_move(
    orch: &Orchestrator,
    db: &LocalDb,
    input: MoveThread,
) -> Result<String, CairnError> {
    validate_requested_name(&input)?;
    let newest = cairn_core_base::threads::headlines::newest(db, &input.id).await?;
    let now = chrono::Utc::now().timestamp();
    let process_state = orch.process_state.clone();
    let preview = std::sync::Arc::new(std::sync::Mutex::new(None));
    let rehearsed = db
        .write(|conn| {
            let input = input.clone();
            let process_state = process_state.clone();
            let preview = preview.clone();
            Box::pin(async move {
                let moved = move_conn(conn, &input, newest, now, &process_state).await?;
                *preview.lock().unwrap() = Some(moved.preview());
                Err::<(), _>(DbError::Row("a preview never commits".into()))
            })
        })
        .await;
    let preview = preview.lock().unwrap().take();
    match (preview, rehearsed) {
        (Some(preview), _) => Ok(preview),
        (None, Err(error)) => Err(CairnError::from(error)),
        (None, Ok(())) => Err(CairnError::Internal(
            "a move preview committed without a result".into(),
        )),
    }
}

fn validate_requested_name(input: &MoveThread) -> Result<(), CairnError> {
    if let Some(name) = input.name.as_deref() {
        match input.parent {
            Some(_) => cairn_uri::thread_name::validate_child_thread_name(name),
            None => cairn_uri::thread_name::validate_thread_name(name),
        }
        .and_then(|()| super::root::refuse_name(name))
        .map_err(CairnError::Internal)?;
    }
    Ok(())
}

async fn thread_uri_conn(conn: &TrackedConnection, thread_id: &str) -> DbResult<String> {
    let (key, home) = cairn_db::lineage::home_for_thread_conn(conn, thread_id)
        .await?
        .ok_or_else(|| DbError::Row(format!("thread {thread_id} has no home")))?;
    Ok(cairn_uri::build_thread_uri(&key, &home))
}

async fn reader_conn(conn: &TrackedConnection, parent: Option<&str>) -> DbResult<Reader> {
    Ok(match parent {
        None => Reader::Operator,
        Some(id) => Reader::Thread {
            id: id.to_string(),
            uri: thread_uri_conn(conn, id).await?,
        },
    })
}

fn authority_refusal(
    actor: &MoveActor,
    thread: &Thread,
    thread_uri: &str,
    current_parent_uri: Option<&str>,
) -> Option<String> {
    let MoveActor::Thread(acting) = actor else {
        return None;
    };
    if acting == &thread.id {
        return Some(format!(
            "a thread does not move itself: ask {} to move {thread_uri}",
            current_parent_uri.unwrap_or("the operator")
        ));
    }
    match (thread.parent_thread_id.as_deref(), current_parent_uri) {
        (Some(parent), _) if parent == acting => None,
        (Some(_), Some(parent_uri)) => Some(format!(
            "only {thread_uri}'s parent {parent_uri}, or the operator, moves it; this write acts for another thread. Message {parent_uri} to ask."
        )),
        _ => Some(format!(
            "{thread_uri} is a top-level thread, and adopting one is the operator's to decide: ask him, naming {thread_uri} and the parent it should join."
        )),
    }
}

async fn move_conn(
    conn: &TrackedConnection,
    input: &MoveThread,
    newest: i64,
    now: i64,
    process_state: &crate::agent_process::process::AgentProcessState,
) -> DbResult<ThreadMove> {
    let previous = cairn_core_base::threads::queries::get_conn(conn, &input.id)
        .await?
        .ok_or_else(|| DbError::Row("thread not found".into()))?;
    super::root::refuse_move(&previous)
        .map_err(|error| DbError::Row(format!("{error}. Nothing changed.")))?;
    let old_uri = thread_uri_conn(conn, &previous.id).await?;
    let old_parent_uri = match previous.parent_thread_id.as_deref() {
        Some(parent) => Some(thread_uri_conn(conn, parent).await?),
        None => None,
    };
    if let Some(refusal) =
        authority_refusal(&input.actor, &previous, &old_uri, old_parent_uri.as_deref())
    {
        return Err(DbError::Row(format!("{refusal}. Nothing changed.")));
    }
    let target = input.parent.as_deref();
    if target == previous.parent_thread_id.as_deref() {
        return Err(DbError::Row(format!(
            "{old_uri} already reports to {}, so there is nothing to move. To rename it, patch {{name}} without parent.",
            old_parent_uri.as_deref().unwrap_or("the operator")
        )));
    }
    if let Some(parent_id) = target {
        if parent_id == previous.id {
            return Err(DbError::Row(format!(
                "{old_uri} cannot be its own parent. Nothing changed."
            )));
        }
        let parent = cairn_core_base::threads::queries::get_conn(conn, parent_id)
            .await?
            .ok_or_else(|| DbError::Row("the parent thread does not exist".into()))?;
        super::root::refuse_parent(&parent)
            .map_err(|error| DbError::Row(format!("{error}. Nothing changed.")))?;
        let parent_uri = thread_uri_conn(conn, parent_id).await?;
        if parent.project_id != previous.project_id {
            return Err(DbError::Row(format!(
                "{parent_uri} is in another project, and a thread moves only within its own. Nothing changed."
            )));
        }
        if parent.parent_thread_id.is_some() {
            return Err(DbError::Row(format!(
                "{parent_uri} is itself a child thread, and child threads are one level deep: name a top-level thread as the parent. Nothing changed."
            )));
        }
        if !parent.status.is_active() {
            return Err(DbError::Row(format!(
                "{} Nothing changed.",
                super::crud::closed_parent_refusal(&parent.name)
            )));
        }
        let mut rows = conn
            .query(
                "SELECT id, status FROM threads WHERE parent_thread_id = ?1 ORDER BY id",
                params![previous.id.as_str()],
            )
            .await?;
        let mut children = Vec::new();
        while let Some(row) = rows.next().await? {
            children.push((row.text(0)?, row.text(1)?));
        }
        drop(rows);
        if !children.is_empty() {
            let mut named = Vec::with_capacity(children.len());
            for (id, status) in &children {
                let uri = thread_uri_conn(conn, id).await?;
                named.push(if status == "active" {
                    uri
                } else {
                    format!("{uri} (closed)")
                });
            }
            return Err(DbError::Row(format!(
                "{old_uri} has child threads ({}), and child threads are one level deep: it cannot become a child itself. Move each child under another top-level thread (patch it with {{parent:\"<thread URI>\"}}) or promote it (patch it with {{parent:null}}), then move {old_uri}. Nothing changed.",
                named.join(", ")
            )));
        }
    }
    let name = input.name.clone().unwrap_or_else(|| previous.name.clone());
    match target {
        Some(_) => cairn_uri::thread_name::validate_child_thread_name(&name),
        None => cairn_uri::thread_name::validate_thread_name(&name),
    }
    .map_err(|error| {
        DbError::Row(format!(
            "{error}; pass name to move it under another one. Nothing changed."
        ))
    })?;

    for touched in [
        previous.parent_thread_id.as_deref(),
        target,
        Some(&previous.id),
    ]
    .into_iter()
    .flatten()
    {
        super::crud::touch_hierarchy_conn(conn, touched).await?;
    }
    let target_uri = {
        let (key, _) = cairn_db::lineage::home_for_thread_conn(conn, &previous.id)
            .await?
            .ok_or_else(|| DbError::Row("thread not found".into()))?;
        match target {
            None => cairn_uri::build_thread_uri(&key, &cairn_uri::ThreadHome::top(name.clone())),
            Some(parent) => format!("{}/{name}", thread_uri_conn(conn, parent).await?),
        }
    };
    let took_former_address = cairn_core_base::threads::aliases::claim_name_conn(
        conn,
        &previous.project_id,
        target,
        &name,
        &previous.id,
    )
    .await?;
    conn.execute(
        "UPDATE threads SET parent_thread_id = ?1, name = ?2, updated_at = unixepoch() WHERE id = ?3",
        params![target, name.as_str(), previous.id.as_str()],
    )
    .await
    .map_err(|error| {
        if error.to_string().to_ascii_lowercase().contains("unique") {
            DbError::Row(format!(
                "{target_uri} is another thread's address, so {old_uri} cannot move there as '{name}'. Pass name to move it under another one. Nothing changed."
            ))
        } else {
            error.into()
        }
    })?;
    cairn_core_base::threads::aliases::record_conn(
        conn,
        &previous.project_id,
        previous.parent_thread_id.as_deref(),
        &previous.name,
        &previous.id,
        cairn_db::lineage::AliasKind::Moved,
        now,
    )
    .await?;
    let new_uri = thread_uri_conn(conn, &previous.id).await?;
    let flat_address_notice = cairn_db::lineage::home_for_thread_conn(conn, &previous.id)
        .await?
        .and_then(|(key, home)| cairn_uri::thread_name::flat_address_notice(&key, &home));
    let from = reader_conn(conn, previous.parent_thread_id.as_deref()).await?;
    let to = reader_conn(conn, target).await?;
    let moved_by = match &input.actor {
        MoveActor::Operator => "the operator".to_string(),
        MoveActor::Thread(id) => thread_uri_conn(conn, id).await?,
    };

    let cursor = hand_cursor_conn(
        conn,
        &previous.id,
        from.thread_id(),
        to.thread_id(),
        newest,
        now,
    )
    .await?;
    let (mut questions, mooted) =
        hand_questions_conn(conn, &previous.id, &from, &to, now, process_state).await?;
    for question in &mut questions {
        question.old_uri = match question.uri.strip_prefix(new_uri.as_str()) {
            Some(rest) => format!("{old_uri}{rest}"),
            None => question.uri.clone(),
        };
    }
    let mooted_forwards = mooted.uris().map(str::to_string).collect();
    let handover = Handover {
        old_uri,
        new_uri,
        from,
        to,
        moved_by,
        questions,
        mooted_forwards,
        cursor,
    };
    let thread = cairn_core_base::threads::queries::get_conn(conn, &previous.id)
        .await?
        .ok_or_else(|| DbError::Row("moved thread vanished".into()))?;
    let move_id = cairn_common::ids::mint_child(&previous.id);
    conn.execute(
        "INSERT INTO thread_moves
           (id, thread_id, project_id, from_parent_id, to_parent_id, old_home, new_home,
            actor, at, handover_json)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            move_id.as_str(),
            previous.id.as_str(),
            previous.project_id.as_str(),
            previous.parent_thread_id.as_deref(),
            target,
            cairn_core_base::threads::queries::home_of(&previous).path(),
            cairn_core_base::threads::queries::home_of(&thread).path(),
            input.actor.stored(),
            now,
            serde_json::to_string(&handover).map_err(|error| DbError::Row(error.to_string()))?
        ],
    )
    .await?;
    #[cfg(any(test, feature = "test-utils"))]
    if FAIL_BEFORE_COMMIT.lock().unwrap().contains(&input.id) {
        return Err(DbError::Row(
            "injected failure before the move commits".into(),
        ));
    }
    let mut parents = Vec::new();
    for parent in [previous.parent_thread_id.as_deref(), target]
        .into_iter()
        .flatten()
    {
        if let Some(row) = cairn_core_base::threads::queries::get_conn(conn, parent).await? {
            parents.push(row);
        }
    }
    Ok(ThreadMove {
        move_id,
        previous,
        thread,
        parents,
        took_former_address,
        flat_address_notice,
        handover,
        mooted,
    })
}

async fn hand_cursor_conn(
    conn: &TrackedConnection,
    thread_id: &str,
    from: Option<&str>,
    to: Option<&str>,
    newest: i64,
    now: i64,
) -> DbResult<Option<i64>> {
    let operator = cairn_core_base::threads::headlines::OPERATOR_READER;
    let through = match from {
        None => {
            conn.query(
                "DELETE FROM headline_read_cursors WHERE thread_id = ?1 AND reader = ?2
                 RETURNING seen_through_id",
                params![thread_id, operator],
            )
            .await?
        }
        Some(parent) => {
            conn.query(
                "DELETE FROM parent_headline_cursors
                  WHERE child_thread_id = ?1 AND parent_thread_id = ?2
                 RETURNING seen_through_id",
                params![thread_id, parent],
            )
            .await?
        }
    }
    .next()
    .await?
    .map(|row| row.i64(0))
    .transpose()?;
    let Some(through) = through
        .map(|through| through.min(newest))
        .filter(|t| *t >= 1)
    else {
        return Ok(None);
    };
    match to {
        None => {
            conn.execute(
                "INSERT INTO headline_read_cursors (reader, thread_id, seen_through_id, seen_at, seen_on)
                 VALUES (?1, ?2, ?3, ?4, NULL)
                 ON CONFLICT(thread_id, reader) DO UPDATE SET
                    seen_through_id = excluded.seen_through_id,
                    seen_at = excluded.seen_at,
                    seen_on = NULL,
                    seen_appearance_json = NULL
                 WHERE excluded.seen_through_id > headline_read_cursors.seen_through_id",
                params![operator, thread_id, through, now],
            )
            .await?;
        }
        Some(parent) => {
            conn.execute(
                "INSERT INTO parent_headline_cursors (child_thread_id, parent_thread_id, seen_through_id, seen_at)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(child_thread_id, parent_thread_id) DO UPDATE SET
                    seen_through_id = MAX(parent_headline_cursors.seen_through_id, excluded.seen_through_id),
                    seen_at = excluded.seen_at",
                params![thread_id, parent, through, now],
            )
            .await?;
        }
    }
    Ok(Some(through))
}

async fn hand_questions_conn(
    conn: &TrackedConnection,
    thread_id: &str,
    from: &Reader,
    to: &Reader,
    now: i64,
    process_state: &crate::agent_process::process::AgentProcessState,
) -> DbResult<(
    Vec<HandedQuestion>,
    crate::authorization::prompts::MootedForwards,
)> {
    let mut rows = conn
        .query(
            "SELECT p.id, COALESCE(p.job_id, r.job_id), p.uri_segment
               FROM prompts p
               JOIN runs r ON r.id = p.run_id
               JOIN jobs j ON j.id = COALESCE(p.job_id, r.job_id)
              WHERE (j.thread_id = ?1 OR j.service_thread_id = ?1)
                AND p.response IS NULL AND p.withdrawn_at IS NULL
              ORDER BY p.created_at, p.rowid",
            params![thread_id],
        )
        .await?;
    let mut open = Vec::new();
    while let Some(row) = rows.next().await? {
        open.push((row.text(0)?, row.text(1)?, row.opt_text(2)?));
    }
    drop(rows);
    let mut handed = Vec::new();
    let mut mooted = crate::authorization::prompts::MootedForwards::default();
    for (prompt_id, job_id, segment) in open {
        let owned = cairn_db::lineage::owning_thread_conn(conn, &job_id)
            .await?
            .is_some_and(|owner| owner.thread_id == thread_id);
        if !owned {
            continue;
        }
        let Some(found) =
            cairn_db::stored_status::notifications::question_handed_over(conn, &prompt_id, now)
                .await?
        else {
            continue;
        };
        let uri = match (
            cairn_db::lineage::home_uri_for_job_conn(conn, &job_id).await?,
            segment,
        ) {
            (Some(home), Some(segment)) => {
                crate::authorization::prompts::question_uri_under_home(&home, &segment)
            }
            _ => None,
        }
        .unwrap_or_else(|| format!("question {prompt_id}"));
        let mut forwarded = false;
        if matches!(from, Reader::Thread { .. }) {
            let closed = crate::authorization::prompts::moot_forwards_of_handed_question_conn(
                conn,
                &prompt_id,
                to.label(),
                now,
                process_state,
            )
            .await?;
            forwarded = !closed.is_empty();
            mooted.extend(closed);
        }
        handed.push(HandedQuestion {
            old_uri: String::new(),
            uri,
            told_old_reader: found.told,
            forwarded,
        });
    }
    Ok((handed, mooted))
}

pub async fn deliver_move_notices(orch: &Orchestrator, db: &LocalDb, move_id: &str) {
    let now = chrono::Utc::now().timestamp();
    let id = move_id.to_string();
    let claimed = db
        .write(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "UPDATE thread_moves SET notices_delivered_at = ?2
                          WHERE id = ?1 AND notices_delivered_at IS NULL
                         RETURNING thread_id, handover_json",
                        params![id.as_str(), now],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some((row.text(0)?, row.text(1)?))),
                    None => Ok(None),
                }
            })
        })
        .await;
    let (thread_id, handover) = match claimed {
        Ok(Some(claimed)) => claimed,
        Ok(None) => return,
        Err(error) => {
            log::error!("thread move {move_id}: could not claim its notices: {error}");
            return;
        }
    };
    let handover: Handover = match serde_json::from_str(&handover) {
        Ok(handover) => handover,
        Err(error) => {
            log::error!("thread move {move_id}: its handover cannot be read: {error}");
            return;
        }
    };
    let charter = |id: String| async move {
        db.query_opt_text("SELECT jurisdiction FROM threads WHERE id = ?1", (id,))
            .await
            .ok()
            .flatten()
    };
    let own = charter(thread_id.clone()).await;
    let section = match &handover.to {
        Reader::Operator => cairn_core_base::threads::reporting::top_level_section().to_string(),
        Reader::Thread { uri, id } => cairn_core_base::threads::reporting::child_section(
            &handover.new_uri,
            uri,
            own.as_deref(),
            charter(id.clone()).await.as_deref(),
        ),
    };
    let mut notices = vec![(thread_id.clone(), moved_notice(&handover, &section))];
    if let Reader::Thread { id, .. } = &handover.from {
        notices.push((id.clone(), left_notice(&handover)));
    }
    if let Reader::Thread { id, .. } = &handover.to {
        notices.push((id.clone(), joined_notice(&handover, own.as_deref())));
    }
    use crate::messages::delivery::{append_thread_message, ThreadSender};
    use crate::messages::reporters::THREAD_MOVES;
    for (recipient, content) in notices {
        if !cairn_core_base::threads::address::thread_is_active(db, &recipient)
            .await
            .unwrap_or(false)
        {
            continue;
        }
        if let Err(error) = append_thread_message(
            orch,
            db,
            &recipient,
            ThreadSender::System {
                name: THREAD_MOVES.name,
                uri: THREAD_MOVES.uri,
            },
            &content,
            THREAD_MOVES.urgency,
        )
        .await
        {
            log::warn!("thread move {move_id}: notice to thread {recipient} failed: {error}");
        }
    }
}

pub async fn deliver_pending_move_notices(orch: &Orchestrator) {
    for db in orch.db.all_dbs().await {
        let pending = db
            .query_all(
                "SELECT id FROM thread_moves WHERE notices_delivered_at IS NULL ORDER BY at",
                (),
                |row| row.text(0),
            )
            .await;
        match pending {
            Ok(pending) => {
                for move_id in pending {
                    deliver_move_notices(orch, &db, &move_id).await;
                }
            }
            Err(error) => log::error!("failed to read thread moves awaiting notices: {error}"),
        }
    }
}

fn question_lines(questions: &[HandedQuestion]) -> String {
    questions
        .iter()
        .map(|question| format!("- {}\n", question.uri))
        .collect()
}

fn moved_notice(handover: &Handover, section: &str) -> String {
    let mut out = format!(
        "You were moved by {}: your address is now {} (it was {}, which still reaches you). You report to {} from now on.\n",
        handover.moved_by,
        handover.new_uri,
        handover.old_uri,
        handover.to.label()
    );
    if !handover.questions.is_empty() {
        out.push_str(&format!(
            "\nYour open questions now wait on {}, who has them; do not ask them again:\n{}",
            handover.to.label(),
            question_lines(&handover.questions)
        ));
    }
    out.push_str(section);
    out
}

fn left_notice(handover: &Handover) -> String {
    let mut out = format!(
        "{} moved to {} (moved by {}) and reports to {} now, not to you. You will get no more of its headlines.\n",
        handover.old_uri,
        handover.new_uri,
        handover.moved_by,
        handover.to.label()
    );
    if !handover.questions.is_empty() {
        out.push_str(&format!(
            "\nIts open questions are {}'s to answer now; do not answer them:\n{}",
            handover.to.label(),
            question_lines(&handover.questions)
        ));
        let told: Vec<_> = handover
            .questions
            .iter()
            .filter(|question| question.told_old_reader)
            .map(|question| question.old_uri.as_str())
            .collect();
        match told.len() {
            0 => {}
            1 => out.push_str(&format!(
                "You were already sent 1 of these as a message, under its old address {}. It cannot be recalled; do not answer it.\n",
                told[0]
            )),
            n => out.push_str(&format!(
                "You were already sent {n} of these as messages, under their old addresses {}. They cannot be recalled; do not answer them.\n",
                told.join(", ")
            )),
        }
    }
    out
}

fn joined_notice(handover: &Handover, charter: Option<&str>) -> String {
    let mut out = format!(
        "{} is now your child thread (it was {}, moved by {}). It reports to you: its headlines and questions come here, not to {}.",
        handover.new_uri,
        handover.old_uri,
        handover.moved_by,
        handover.from.label()
    );
    let written_under = match &handover.from {
        Reader::Operator => "as a top-level thread".to_string(),
        Reader::Thread { uri, .. } => format!("under {uri}"),
    };
    match charter.filter(|charter| !charter.trim().is_empty()) {
        Some(charter) => out.push_str(&format!(
            "\n\nIts charter was written {written_under}: {charter}. Check that it fits inside yours, and steer it if it does not."
        )),
        None => out.push_str(
            "\n\nIt has no written charter. Give it one that fits inside yours.",
        ),
    }
    if let Some(cursor) = handover.cursor {
        out.push_str(&format!(
            "\n\nIts headlines through #{cursor} were read by {} and will not be shown to you; read them at {}/db/headlines if you want them.",
            handover.from.label(),
            handover.new_uri
        ));
    }
    if !handover.questions.is_empty() {
        out.push_str(&format!(
            "\n\nIts {} yours to answer now, each arriving as its own message:\n{}",
            if handover.questions.len() == 1 {
                "open question is".to_string()
            } else {
                format!("{} open questions are", handover.questions.len())
            },
            question_lines(&handover.questions)
        ));
        for question in handover
            .questions
            .iter()
            .filter(|question| question.forwarded)
        {
            out.push_str(&format!(
                "{} had forwarded {} to the operator; that forward is closed. Forward it yourself if it needs him.\n",
                handover.from.label(),
                question.uri
            ));
        }
    }
    out
}
