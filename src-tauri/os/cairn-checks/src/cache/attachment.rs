use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::storage::check_request_payloads;
use cairn_db::turso::params;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HandleAttachment {
    NoHandle,
    Attached,
    AlreadyAttached,
    Unavailable { handle: String, reason: String },
}

pub use cairn_core_base::storage::check_lane_adoptions::ObservationWriteError;

#[allow(clippy::too_many_arguments)]
pub(super) async fn attach_manual_check_observation_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    handle: Option<&str>,
    observation_id: &str,
    commit_sha: &str,
    tree_hash: &str,
    input_hash: &str,
    disposition: &str,
) -> DbResult<HandleAttachment> {
    let Some(handle) = handle else {
        return Ok(HandleAttachment::NoHandle);
    };
    let outcome = check_request_payloads::outcome("check_requests");
    let changed = cairn_db::storage::check_request_writes::check_request_change_conn(
        conn,
        format!(
            "UPDATE check_requests
         SET observation_id=?3,commit_sha=?4,tree_hash=?5,input_hash=?6,disposition=?7
         WHERE project_id=?1 AND id=?2
           AND ({outcome} IS NULL OR
                (observation_id IS NULL AND commit_sha=?4 AND tree_hash=?5 AND input_hash=?6))
           AND (observation_id IS NULL OR observation_id=?3)
           AND (input_hash IS NULL OR input_hash=?6)
           AND EXISTS (SELECT 1 FROM check_result_observations
                        WHERE project_id=?1 AND id=?3 AND input_hash=?6
                          AND check_name=check_requests.suite)"
        ),
        params![
            project_id,
            handle,
            observation_id,
            commit_sha,
            tree_hash,
            input_hash,
            disposition
        ],
    )
    .await?;
    if changed == 1 {
        return Ok(HandleAttachment::Attached);
    }
    let mut existing = conn.query(
        "SELECT 1 FROM check_requests WHERE project_id=?1 AND id=?2 AND observation_id=?3 AND commit_sha=?4 AND tree_hash=?5 AND input_hash=?6",
        params![project_id, handle, observation_id, commit_sha, tree_hash, input_hash],
    ).await?;
    if existing.next().await?.is_some() {
        return Ok(HandleAttachment::AlreadyAttached);
    }
    drop(existing);
    let mut source = conn
        .query(
            "SELECT 1 FROM check_result_observations WHERE project_id=?1 AND id=?2",
            params![project_id, observation_id],
        )
        .await?;
    if source.next().await?.is_none() {
        return Err(cairn_core_base::storage::DbError::internal(format!(
            "persist manual check source for {handle}: observation {observation_id} is not in project {project_id}"
        )));
    }
    drop(source);
    let mut current = conn
        .query(
            "SELECT observation_id FROM check_requests WHERE project_id=?1 AND id=?2",
            params![project_id, handle],
        )
        .await?;
    let reason = match current.next().await? {
        None => "no check request has this handle in the project; it was retired or never filed"
            .to_string(),
        Some(row) => match row.opt_text(0)? {
            Some(other) => format!("the request is already answered by observation {other}"),
            None => "the request is already settled at a different coordinate".to_string(),
        },
    };
    Ok(HandleAttachment::Unavailable {
        handle: handle.to_string(),
        reason,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn attach_manual_check_observation(
    db: &LocalDb,
    project_id: &str,
    handle: &str,
    observation_id: &str,
    commit_sha: &str,
    tree_hash: &str,
    input_hash: &str,
    disposition: &str,
) -> Result<HandleAttachment, ObservationWriteError> {
    let values = (
        project_id.to_string(),
        handle.to_string(),
        observation_id.to_string(),
        commit_sha.to_string(),
        tree_hash.to_string(),
        input_hash.to_string(),
        disposition.to_string(),
    );
    db.write(|conn| {
        let values = values.clone();
        Box::pin(async move {
            attach_manual_check_observation_conn(
                conn,
                &values.0,
                Some(&values.1),
                &values.2,
                &values.3,
                &values.4,
                &values.5,
                &values.6,
            )
            .await
        })
    })
    .await
    .map_err(|error| {
        ObservationWriteError::from_store(
            &format!("persist manual check source for {handle}"),
            error,
        )
    })
}
