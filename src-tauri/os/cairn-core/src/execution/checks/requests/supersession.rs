use super::*;

pub(super) fn eligible(spec: &CheckRequestSpec) -> bool {
    spec.cadence == Some(delivery::REQUESTED_CADENCE)
        && spec.consumer == cairn_checks::run::batch::CheckConsumer::Requested
        && spec.revision.is_none()
        && spec.requester_job_id.as_deref() == Some(spec.subject_job_id.as_str())
}

pub(super) async fn filing_guard(spec: &CheckRequestSpec) -> tokio::sync::MutexGuard<'static, ()> {
    use std::hash::{DefaultHasher, Hash, Hasher};
    static LOCKS: [tokio::sync::Mutex<()>; 64] = [const { tokio::sync::Mutex::const_new(()) }; 64];
    let mut key = DefaultHasher::new();
    (&spec.project_id, &spec.subject_job_id).hash(&mut key);
    LOCKS[key.finish() as usize % LOCKS.len()].lock().await
}

pub(super) async fn record_candidates(
    conn: &cairn_db::storage::TrackedConnection,
    open_key: &str,
    filing_sha: Option<&str>,
) -> cairn_core_base::storage::DbResult<()> {
    conn.execute(
        "UPDATE check_requests SET filing_sha=?2 WHERE open_key=?1 AND filing_sha IS NULL
            AND requester_job_id=subject_job_id AND revision_spec IS NULL
            AND consumer='requested' AND cadence='requested'",
        (open_key, filing_sha),
    )
    .await?;
    conn.execute(
        "UPDATE check_requests AS old
            SET replacement_candidate_for = (
                SELECT successor.id FROM check_requests successor WHERE successor.open_key=?1
            )
          WHERE old.state IN ('accepted','queued')
            AND old.queued_replacement_reason IS NULL AND old.cancel_requested_by IS NULL
            AND old.consumer='requested' AND old.cadence='requested'
            AND old.revision_spec IS NULL AND old.requester_job_id=old.subject_job_id
            AND old.requester_job_id=(
                SELECT subject_job_id FROM check_requests WHERE open_key=?1
            )
            AND EXISTS (
                SELECT 1 FROM check_requests successor WHERE successor.open_key=?1
                  AND successor.project_id=old.project_id AND successor.suite=old.suite
                  AND successor.subject_job_id=old.subject_job_id
                  AND successor.requester_job_id=successor.subject_job_id
                  AND successor.filing_sha IS NOT NULL
                  AND successor.number>old.number
                  AND (old.filing_sha IS NULL OR old.filing_sha<>successor.filing_sha)
                  AND NOT EXISTS (
                    SELECT 1 FROM check_requests newer
                    WHERE newer.project_id=successor.project_id AND newer.suite=successor.suite
                      AND newer.subject_job_id=successor.subject_job_id
                      AND newer.requester_job_id=newer.subject_job_id AND newer.revision_spec IS NULL
                      AND newer.consumer='requested' AND newer.cadence='requested'
                      AND newer.number>successor.number AND newer.filing_sha<>successor.filing_sha
                  )
            )",
        (open_key,),
    )
    .await?;
    Ok(())
}

fn legacy_filing_sha(row: &CheckRequestRow, key: Option<String>, priority: &str) -> Option<String> {
    let key = key?;
    let parts =
        match serde_json::from_str::<(String, crate::runs::branch::RequestedCacheCaller)>(&key) {
            Ok((filing_key, _)) => serde_json::from_str(&filing_key).ok()?,
            Err(_) => serde_json::from_str::<Vec<serde_json::Value>>(&key).ok()?,
        };
    let wire_priority = match priority {
        "review_check" => "reviewCheck",
        "write_check" => "writeCheck",
        "agent_interactive" => "agentInteractive",
        _ => return None,
    };
    if !matches!(parts.len(), 11 | 12)
        || parts[0].as_str()? != row.project_id
        || parts[1].as_str()? != row.consumer
        || parts[2].as_str()? != row.cadence.as_deref()?
        || parts[3].as_str()? != wire_priority
        || parts[4].as_str()? != row.requester_ref
        || parts[5].as_str()? != row.suite
        || parts[6].as_str()? != row.subject_job_id.as_deref()?
        || !parts[7].is_null()
        || parts[8].as_str() != row.selector_json.as_deref()
        || parts[9].as_bool()? != row.retry
        || parts.get(11).and_then(serde_json::Value::as_str) != row.selection.stored()
    {
        return None;
    }
    let sha = parts[10].as_str()?;
    (matches!(sha.len(), 40 | 64) && sha.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| sha.to_string())
}

pub(super) async fn reconcile(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    project_key: &str,
    successor: &Accepted,
    successor_uri: &str,
) -> Vec<ReplacedRequest> {
    match reconcile_inner(orch, db, project_key, successor, successor_uri).await {
        Ok(replacements) => replacements,
        Err(error) => {
            log::error!("check request {successor_uri} could not reconcile replacements: {error}");
            Vec::new()
        }
    }
}

async fn reconcile_inner(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    project_key: &str,
    successor: &Accepted,
    successor_uri: &str,
) -> Result<Vec<ReplacedRequest>, String> {
    let Some(current) = load_request_by_id(db, &successor.id).await? else {
        return Ok(Vec::new());
    };
    if !current.is_open() {
        return Ok(Vec::new());
    }
    let candidates = db
        .query_all(
            format!(
                "SELECT {ROW_COLUMNS},open_key,priority FROM check_requests
            WHERE replacement_candidate_for=?1 AND state IN ('accepted','queued') ORDER BY number"
            ),
            (successor.id.clone(),),
            |row| {
                Ok((
                    CheckRequestRow::from_row(row)?,
                    row.opt_text(ROW_COLUMN_COUNT)?,
                    row.text(ROW_COLUMN_COUNT + 1)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut replacements = Vec::new();
    for (row, key, priority) in candidates {
        let Some(filing_sha) = row
            .filing_sha
            .clone()
            .or_else(|| legacy_filing_sha(&row, key, &priority))
        else {
            continue;
        };
        if Some(&filing_sha) == current.filing_sha.as_ref() {
            continue;
        }
        let reason = format!("superseded by {successor_uri} before placement; no verdict");
        let persist_db = db.clone();
        let durable_filing_sha = filing_sha.clone();
        let (old_id, successor_id, durable_reason) =
            (row.id.clone(), successor.id.clone(), reason.clone());
        let won = orch
            .fleet
            .withdraw_queued_check_request(
                &row.id,
                super::CancelCause::Superseded,
                false,
                async move {
                    persist_db
                        .execute(
                            "UPDATE check_requests SET queued_replacement_reason=?3,updated_ms=?4,
                            filing_sha=COALESCE(filing_sha,?5)
                  WHERE id=?1 AND replacement_candidate_for=?2
                    AND state IN ('accepted','queued') AND queued_replacement_reason IS NULL
                    AND cancel_requested_by IS NULL
                    AND EXISTS (SELECT 1 FROM check_requests successor
                        WHERE successor.id=?2 AND successor.open_key IS NOT NULL
                          AND successor.cancel_requested_by IS NULL)",
                            cairn_db::turso::params![
                                old_id,
                                successor_id,
                                durable_reason,
                                now_ms(),
                                durable_filing_sha,
                            ],
                        )
                        .await
                        .map(|count| count > 0)
                        .map_err(|error| error.to_string())
                },
            )
            .await;
        match won {
            Ok(true) => {
                // WHY: The exact queued consumer is already detached; the fallback can withdraw a
                // running attempt.
                if !driving(&row.id) {
                    if let Ok(Some(current)) = load_request_by_id(db, &row.id).await {
                        if current.is_open() {
                            settle(orch, db, &current, CheckRequestAnswer::Cancelled { reason })
                                .await;
                        }
                    }
                }
                replacements.push(ReplacedRequest {
                    number: row.number,
                    uri: row.uri(project_key),
                    filing_sha,
                });
            }
            Ok(false) => {}
            Err(error) => log::error!(
                "check request {} could not withdraw {}: {error}",
                successor_uri,
                row.id
            ),
        }
    }
    Ok(replacements)
}
