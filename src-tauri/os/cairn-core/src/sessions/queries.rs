use crate::models::Session;
use cairn_common::ids;
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::RowExt;
use cairn_core_base::storage::{DbError, LocalDb};
use cairn_db::turso::params;
pub use cairn_session::sessions::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RotationReason {
    ProviderChange,
    BackendChange,
    Reseed,
    Compaction,
    CacheExpiry,
    RecoveryReplacement,
    OperatorCompact,
    UnconfirmedStart,
    Reopened,
    MessageReplacement,
}

impl RotationReason {
    pub(crate) fn terminal_reason(self) -> &'static str {
        match self {
            RotationReason::ProviderChange => "provider_change",
            RotationReason::BackendChange => "rotated_backend_change",
            RotationReason::Reseed => "rotated_reseed",
            RotationReason::Compaction => "rotated_compaction",
            RotationReason::CacheExpiry => "rotated_cache_expiry",
            RotationReason::RecoveryReplacement => "rotated_after_recovery",
            RotationReason::OperatorCompact => "operator_compact",
            RotationReason::UnconfirmedStart => "rotated_unconfirmed_start",
            RotationReason::Reopened => "rotated_reopened",
            RotationReason::MessageReplacement => "rotated_message_replacement",
        }
    }
}

pub(crate) fn continues_closed_work(parent: &Session) -> bool {
    parent.status == crate::models::SessionStatus::Closed
        && parent
            .terminal_reason
            .as_deref()
            .is_some_and(reopenable_close_reason)
}

pub(crate) fn reopenable_close_reason(terminal_reason: &str) -> bool {
    use cairn_workflow::advancement::SessionCloseReason;
    SessionCloseReason::parse(terminal_reason)
        .is_some_and(|reason| reason != SessionCloseReason::Superseded)
}

const UNCONFIRMED_SPAWNED_LAUNCH: &str = "s.backend_id IS NULL
     AND EXISTS (
         SELECT 1 FROM runs r
          WHERE r.session_id = s.id
            AND r.status = ?1
            AND r.started_at IS NOT NULL
     )";

#[doc(hidden)]
pub async fn session_has_unconfirmed_spawned_launch(
    db: &LocalDb,
    session_id: &str,
) -> Result<bool, DbError> {
    let session_id = session_id.to_string();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT 1 FROM sessions s WHERE s.id = ?2 AND {UNCONFIRMED_SPAWNED_LAUNCH} LIMIT 1"
                    ),
                    params![
                        crate::models::RunStatus::Crashed.to_string(),
                        session_id.as_str()
                    ],
                )
                .await?;
            Ok(rows.next().await?.is_some())
        })
    })
    .await
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct UnconfirmedLaunchSession {
    pub job_id: Option<String>,
    pub session_id: String,
    pub backend: String,
    pub crashed_spawned_runs: i64,
    pub sequence: i64,
}

#[doc(hidden)]
pub async fn list_unconfirmed_spawned_launch_sessions(
    db: &LocalDb,
) -> Result<Vec<UnconfirmedLaunchSession>, DbError> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT s.job_id, s.id, s.backend, s.sequence,
                                (SELECT COUNT(*) FROM runs r
                                  WHERE r.session_id = s.id
                                    AND r.status = ?1
                                    AND r.started_at IS NOT NULL)
                           FROM sessions s
                          WHERE s.status = 'open' AND {UNCONFIRMED_SPAWNED_LAUNCH}
                          ORDER BY s.id"
                    ),
                    params![crate::models::RunStatus::Crashed.to_string()],
                )
                .await?;
            let mut sessions = Vec::new();
            while let Some(row) = rows.next().await? {
                sessions.push(UnconfirmedLaunchSession {
                    job_id: row.opt_text(0)?,
                    session_id: row.text(1)?,
                    backend: row.text(2)?,
                    sequence: row.i64(3)?,
                    crashed_spawned_runs: row.i64(4)?,
                });
            }
            Ok(sessions)
        })
    })
    .await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobModelUpdate<'a> {
    Write(&'a str),
    AlreadySeated(&'a str),
}

impl<'a> JobModelUpdate<'a> {
    pub(crate) fn model(self) -> &'a str {
        match self {
            Self::Write(model) | Self::AlreadySeated(model) => model,
        }
    }

    pub(crate) fn unwritten(self) -> Option<&'a str> {
        match self {
            Self::Write(model) => Some(model),
            Self::AlreadySeated(_) => None,
        }
    }
}

#[derive(Clone, Default)]
#[doc(hidden)]
pub struct RotationCommit {
    pub model: Option<String>,
    pub successor_account: Option<String>,
    pub boundary: Option<BoundaryCommit>,
    pub adopt_pending_turn: Option<String>,
}

#[derive(Clone)]
#[doc(hidden)]
pub struct BoundaryCommit {
    pub run_id: String,
    pub turn_id: Option<String>,
    pub payload: serde_json::Value,
}

impl RotationCommit {
    #[doc(hidden)]
    pub fn provider_change(
        from_backend: &str,
        to_backend: &str,
        model: JobModelUpdate<'_>,
        run_id: Option<String>,
    ) -> Self {
        Self {
            model: model.unwritten().map(str::to_string),
            boundary: run_id.map(|run_id| BoundaryCommit {
                run_id,
                turn_id: None,
                payload: serde_json::json!({
                    "kind": "provider_change",
                    "fromBackend": from_backend,
                    "toBackend": to_backend,
                    "model": model.model(),
                }),
            }),
            adopt_pending_turn: None,
            successor_account: None,
        }
    }
}

pub(crate) async fn rotate_job_session_with_backend(
    db: &LocalDb,
    old: &Session,
    job_id: &str,
    backend: &str,
    reason: RotationReason,
    commit: Option<RotationCommit>,
    emitter: &dyn EventEmitter,
) -> Result<Session, String> {
    if matches!(
        reason,
        RotationReason::ProviderChange | RotationReason::BackendChange
    ) && old.backend.eq_ignore_ascii_case(backend)
    {
        log::error!(
            "refusing same-provider session rotation for {}: {} -> {}",
            old.id,
            old.backend,
            backend
        );
        return Err(format!(
            "refusing same-provider session rotation: session {} already runs on {}",
            old.id, backend
        ));
    }
    rotate_session(
        db,
        old,
        job_id,
        Some(backend.to_string()),
        reason,
        commit,
        emitter,
    )
    .await
}

// WHY: Session-keyed consumers such as the skyline need a job change to discover the successor instead of polling the closed predecessor.
async fn rotate_session(
    db: &LocalDb,
    source: &Session,
    job_id: &str,
    target_backend: Option<String>,
    reason: RotationReason,
    commit: Option<RotationCommit>,
    emitter: &dyn EventEmitter,
) -> Result<Session, String> {
    let source = source.clone();
    let job_id = job_id.to_string();
    let backend = target_backend.unwrap_or_else(|| source.backend.clone());

    let rotated = db
        .write(|conn| {
            let source = source.clone();
            let job_id = job_id.clone();
            let backend = backend.clone();
            let commit = commit.clone();
            Box::pin(async move {
                rotate_session_conn(conn, &source, &job_id, &backend, reason, commit.as_ref()).await
            })
        })
        .await
        .map_err(|e| format!("Failed to rotate session: {e}"))?;

    let _ = emitter.emit(
        "db-change",
        crate::notify::job_db_change_for_id(db, &job_id, "update").await,
    );

    Ok(rotated)
}

pub(crate) async fn adopt_pending_turn_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    turn_id: &str,
    session_id: &str,
) -> Result<bool, DbError> {
    let changed = conn
        .execute(
            "UPDATE turns
                SET session_id = ?1,
                    sequence = (SELECT COALESCE(MAX(sequence), 0) + 1 FROM turns WHERE session_id = ?1),
                    updated_at = ?2
              WHERE id = ?3 AND job_id = ?4 AND state = 'pending'
                AND id = (SELECT current_turn_id FROM jobs WHERE id = ?4)",
            params![session_id, chrono::Utc::now().timestamp(), turn_id, job_id],
        )
        .await?;
    if changed != 1 {
        return Ok(false);
    }
    let _ = cairn_db::stored_status::notifications::turn_state_written(
        conn,
        turn_id,
        cairn_db::stored_status::notifications::FailureOwner::Operator,
    )
    .await?;
    Ok(true)
}

pub(crate) async fn rotate_session_conn(
    conn: &cairn_db::storage::TrackedConnection,
    source: &Session,
    job_id: &str,
    backend: &str,
    reason: RotationReason,
    commit: Option<&RotationCommit>,
) -> Result<Session, DbError> {
    let new_id = ids::mint_session_id().into_string();
    let now = chrono::Utc::now().timestamp();
    let mut session = create_with_id_and_lineage_conn(
        conn,
        &new_id,
        Some(job_id),
        None,
        backend,
        Some(&source.id),
        source.sequence + 1,
    )
    .await?;

    let rows = conn
        .execute(
            "UPDATE jobs
             SET current_session_id = ?1, updated_at = ?2
             WHERE id = ?3 AND current_session_id = ?4",
            params![new_id.as_str(), now, job_id, source.id.as_str()],
        )
        .await?;

    if rows == 0 {
        conn.execute(
            "DELETE FROM sessions WHERE id = ?1",
            params![new_id.as_str()],
        )
        .await?;
        return Err(DbError::internal(
            "Concurrent session rotation detected; current_session_id already moved",
        ));
    }

    conn.execute(
        "UPDATE sessions SET replaced_by_id = ?1, updated_at = ?2 WHERE id = ?3",
        params![new_id.as_str(), now, source.id.as_str()],
    )
    .await?;

    conn.execute(
        "UPDATE sessions
         SET status = 'closed', terminal_reason = ?1, closed_at = ?2, updated_at = ?2
         WHERE id = ?3 AND status = 'open'",
        params![reason.terminal_reason(), now, source.id.as_str()],
    )
    .await?;

    if let Some(commit) = commit {
        if let Some(account) = commit.successor_account.as_deref() {
            conn.execute(
                "UPDATE sessions SET account_id = ?1 WHERE id = ?2",
                params![account, new_id.as_str()],
            )
            .await?;
            session.account_id = Some(account.to_string());
        }
        if let Some(model) = commit.model.as_deref() {
            cairn_db::db_records::edit_job_model_conn(conn, job_id, model, now).await?;
        }
        if let Some(boundary) = commit.boundary.as_ref() {
            crate::messages::transcript::insert_session_boundary_conn(
                conn,
                &boundary.run_id,
                Some(source.id.as_str()),
                boundary.turn_id.as_deref(),
                boundary.payload.clone(),
            )
            .await?;
        }
        if let Some(turn_id) = commit.adopt_pending_turn.as_deref() {
            if !adopt_pending_turn_conn(conn, job_id, turn_id, &new_id).await? {
                return Err(DbError::internal(format!(
                    "turn {turn_id} is no longer job {job_id}'s pending head; rotation rolled back"
                )));
            }
        }
    }

    Ok(session)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub async fn rotate_job_session_with_backend(
        db: &LocalDb,
        old: &Session,
        job_id: &str,
        backend: &str,
        reason: RotationReason,
        commit: Option<RotationCommit>,
        emitter: &dyn EventEmitter,
    ) -> Result<Session, String> {
        super::rotate_job_session_with_backend(db, old, job_id, backend, reason, commit, emitter)
            .await
    }
}
