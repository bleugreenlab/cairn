//! Checkpoint approval flow for recipe execution.
//!
//! Human-in-the-loop checkpoints where agents wait for user approval
//! before continuing execution.
//!
//! The engine owns confirmation facts; the application publishes the approved
//! artifact and requests status recomputation.

use cairn_common::ids;

use crate::db_records::{db_job_from_row, DbJob, JOB_COLUMNS};
use crate::models::Artifact;
use crate::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

/// Validate that a job's resolution is confirmable. An artifact is confirmable
/// whenever it exists and is not yet confirmed — regardless of whether the
/// producing agent is still running (e.g. during the post-completion memory
/// review). A Blocked job with no artifact yet (a command checkpoint, or a
/// missing-output soft-lock) is also confirmable as an override. Confirmation is
/// therefore decoupled from `job.status === blocked` (CAIRN-1576).
/// Whether a job's gate has something to confirm.
#[derive(Debug)]
pub enum Confirmability {
    /// An unconfirmed artifact (or a blocked checkpoint) waits on the gate.
    Pending(Box<DbJob>),
    /// Its gate was already confirmed, at `at` (unix seconds): a second
    /// confirmation asks for what is already so.
    AlreadyConfirmed { at: i64 },
    /// Its node has no confirmation gate (the artifact auto-confirms), so
    /// there is nothing a confirmation could do.
    Ungated,
}

pub async fn validate_confirmable(db: &LocalDb, job_id: &str) -> Result<Confirmability, String> {
    let job_id = job_id.to_string();

    db.write(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let job = load_job_by_id_conn(conn, &job_id)
                .await?
                .ok_or_else(|| DbError::internal(format!("Job not found: {job_id}")))?;

            // A parked resume gate is pending by its wait. Otherwise only a
            // version outside any resume gate counts: one whose wait ended on
            // feedback stays unconfirmed, and nothing waits on it.
            let has_unconfirmed_artifact =
                cairn_db::artifacts::pending_resume_gate_conn(conn, &job_id)
                    .await?
                    .is_some()
                    || {
                        let mut rows = conn
                            .query(
                                "SELECT 1 FROM artifacts
                                  WHERE job_id = ?1 AND confirmed = 0 AND resumes_producer = 0
                                  LIMIT 1",
                                (job_id.as_str(),),
                            )
                            .await?;
                        rows.next().await?.is_some()
                    };

            if !has_unconfirmed_artifact && job.status != "blocked" {
                // `confirmed = 1` is also how an auto-confirmed artifact is
                // written, so the flag alone cannot say a gate was confirmed:
                // the node's gate decides. Confirmation flips the then-newest
                // version and stamps its `updated_at`; later versions are new
                // rows written after it, so the earliest confirmed stamp on
                // the gate's chain is when the gate was confirmed.
                let gate = confirmation_gate_conn(conn, &job).await?;
                let confirmed =
                    earliest_confirmed_conn(conn, &job_id, gate.clone().flatten().as_deref())
                        .await?;
                return match (gate, confirmed.map(|(_, at)| at)) {
                    (Some(_), Some(at)) => Ok(Confirmability::AlreadyConfirmed { at }),
                    (None, Some(_)) => Ok(Confirmability::Ungated),
                    (_, None) => Err(DbError::internal(format!(
                        "Job has no artifact to confirm (current status: {}); a gate is confirmed once its node has written its artifact",
                        job.status
                    ))),
                };
            }

            Ok(Confirmability::Pending(Box::new(job)))
        })
    })
    .await
    .map_err(|e| e.to_string())
}

/// The earliest confirmed version on a job's chain `chain` (any chain when
/// `None`) and its `updated_at`. Confirmation flips the then-newest version
/// and stamps its `updated_at`; later versions are new rows written after it,
/// so the earliest confirmed stamp is when the gate was confirmed.
async fn earliest_confirmed_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    chain: Option<&str>,
) -> DbResult<Option<(i64, i64)>> {
    let mut rows = conn
        .query(
            "SELECT version, updated_at FROM artifacts
              WHERE job_id = ?1 AND confirmed = 1 AND (?2 IS NULL OR output_name = ?2)
              ORDER BY updated_at ASC, version ASC LIMIT 1",
            params![job_id, chain],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some((row.i64(0)?, row.i64(1)?))),
        None => Ok(None),
    }
}

/// A job's confirmation gate and where its chain stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateRecord {
    /// The gated chain's output name; `None` for a checkpoint node, whose
    /// artifact is unnamed.
    pub chain: Option<String>,
    /// The version that was confirmed and when (epoch seconds), once it is.
    pub confirmed: Option<(i64, i64)>,
    /// The chain's newest version, when it has one.
    pub newest_version: Option<i64>,
}

/// The gate `job_id`'s node declares and its chain's confirmation, or `None`
/// when the node has no gate. Loads the execution snapshot, so it is for
/// single reads, never a census.
pub async fn gate_record_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<GateRecord>> {
    let Some(job) = load_job_by_id_conn(conn, job_id).await? else {
        return Ok(None);
    };
    let Some(chain) = confirmation_gate_conn(conn, &job).await? else {
        return Ok(None);
    };
    let confirmed = earliest_confirmed_conn(conn, job_id, chain.as_deref()).await?;
    let mut rows = conn
        .query(
            "SELECT MAX(version) FROM artifacts
              WHERE job_id = ?1 AND (?2 IS NULL OR output_name = ?2)",
            params![job_id, chain.as_deref()],
        )
        .await?;
    let newest_version = match rows.next().await? {
        Some(row) => row.opt_i64(0)?,
        None => None,
    };
    Ok(Some(GateRecord {
        chain,
        confirmed,
        newest_version,
    }))
}

/// The confirmation gate a job's node declares, by the rule the recompute
/// sweep's `gate_for` applies: `Some(None)` for a checkpoint node (its
/// artifact is unnamed), `Some(name)` for a node whose terminal artifact's
/// confirm policy is `user`, and `None` when the node has no gate or the job
/// has no recipe snapshot to declare one.
async fn confirmation_gate_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job: &DbJob,
) -> DbResult<Option<Option<String>>> {
    let (Some(execution_id), Some(node_id)) =
        (job.execution_id.as_deref(), job.recipe_node_id.as_deref())
    else {
        return Ok(None);
    };
    let Some(snapshot) = crate::inputs::load_execution_snapshot_conn(conn, execution_id).await?
    else {
        return Ok(None);
    };
    if snapshot.recipe.nodes.iter().any(|node| {
        node.id == node_id && node.node_type == crate::models::RecipeNodeType::Checkpoint
    }) {
        return Ok(Some(None));
    }
    let contract =
        crate::inputs::find_downstream_artifact_schema_with_snapshot_conn(conn, &snapshot, node_id)
            .await?;
    Ok(contract
        .filter(|contract| matches!(contract.confirm_policy, crate::models::ConfirmPolicy::User))
        .map(|contract| contract.artifact_name))
}

async fn load_job_by_id_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<DbJob>> {
    let mut rows = conn
        .query(
            &format!("SELECT {JOB_COLUMNS} FROM jobs WHERE id = ?1"),
            (job_id,),
        )
        .await?;
    rows.next()
        .await?
        .map(|row| db_job_from_row(&row))
        .transpose()
}

/// Confirm a job's gated artifact (the approve resolution fact). Creates a
/// minimal `checkpoint` artifact if the job has none (a standalone checkpoint
/// node approved without ever producing an agent artifact).
///
/// The confirmation is scoped to the job's gated chain ([`gated_chain_conn`]):
/// a parked resume gate's chain while its producer waits on it, otherwise the
/// node's terminal (`context-out`) artifact name, matching the name-scoped gate
/// read in advancement. With per-name
/// version chains a frequently-patched `context-self` living doc can carry a
/// higher version number than the terminal output; confirming "latest overall"
/// (highest version across all names) would mark the living doc and leave the
/// terminal gate permanently unresolvable. A job with no resolvable terminal
/// name (task jobs, standalone checkpoint nodes, legacy/unnamed contracts) falls
/// back to the latest artifact overall.
///
/// With `expected`, the confirmation holds only if that artifact version is
/// still the latest: a newer one written meanwhile is not what was checked.
pub async fn confirm_latest_artifact_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    expected: Option<&str>,
) -> DbResult<Artifact> {
    let now = chrono::Utc::now().timestamp() as i32;
    let existing = gated_head_conn(conn, job_id).await?;
    if let Some(expected) = expected {
        if existing.as_ref().map(|artifact| artifact.id.as_str()) != Some(expected) {
            return Err(DbError::Row(format!(
                "artifact {expected} is no longer this job's latest, so it was not confirmed"
            )));
        }
    }
    match existing {
        Some(mut artifact) => {
            conn.execute(
                "UPDATE artifacts SET confirmed = 1, updated_at = ?1 WHERE id = ?2",
                params![now, artifact.id.as_str()],
            )
            .await?;
            let _ = cairn_db::stored_status::notifications::review_closed(
                conn,
                &artifact.id,
                i64::from(now),
            )
            .await?;
            let _ = cairn_db::stored_status::executions::artifact_confirmed(
                conn,
                &artifact.id,
                artifact.confirmed,
            )
            .await?;
            artifact.confirmed = true;
            artifact.updated_at = now as i64;
            Ok(artifact)
        }
        None => {
            let artifact_id = ids::mint_child(job_id);
            conn.execute(
                "INSERT INTO artifacts (id, job_id, artifact_type, schema_version, data, version,
                                        created_at, updated_at, confirmed)
                 VALUES (?1, ?2, 'checkpoint', 1, '{}', 1, ?3, ?3, 1)",
                params![artifact_id.as_str(), job_id, now],
            )
            .await?;
            let _ = cairn_db::stored_status::notifications::artifact_version_written(
                conn,
                &artifact_id,
            )
            .await?;
            Ok(Artifact {
                id: artifact_id,
                job_id: Some(job_id.to_string()),
                artifact_type: "checkpoint".to_string(),
                schema_version: 1,
                data: serde_json::json!({}),
                version: 1,
                parent_version_id: None,
                output_name: None,
                created_at: now as i64,
                updated_at: now as i64,
                seen_at: None,
                confirmed: true,
            })
        }
    }
}

/// The chain a confirmation of `job_id`'s gate targets: the chain its parked
/// resume gate waits on when its producer is parked on one, otherwise its
/// terminal (`context-out`) chain. `None` when neither names a chain (task
/// jobs, checkpoint nodes, unnamed contracts), where confirmation falls back to
/// the newest artifact overall.
pub async fn gated_chain_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<String>> {
    if let Some((chain, _)) = cairn_db::artifacts::pending_resume_gate_conn(conn, job_id).await? {
        return Ok(Some(chain));
    }
    resolve_terminal_artifact_name_conn(conn, job_id).await
}

/// The version a confirmation of `job_id`'s gate would confirm: the newest of
/// its gated chain ([`gated_chain_conn`]), or the newest artifact overall when
/// the job has no gated chain name (see [`confirm_latest_artifact_conn`]).
/// `None` when the job has written nothing.
pub async fn gated_head_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<Artifact>> {
    // A parked resume gate binds confirmation to the exact version its
    // producer waits on, never merely its chain's newest.
    if let Some((chain, version)) =
        cairn_db::artifacts::pending_resume_gate_conn(conn, job_id).await?
    {
        let mut rows = conn
            .query(
                format!(
                    "SELECT {} FROM artifacts WHERE job_id = ?1 AND output_name = ?2 AND version = ?3",
                    cairn_db::artifacts::ARTIFACT_COLUMNS
                ),
                params![job_id, chain.as_str(), version],
            )
            .await?;
        return rows
            .next()
            .await?
            .map(|row| cairn_db::artifacts::artifact_from_row(&row))
            .transpose();
    }
    let gated_chain = gated_chain_conn(conn, job_id).await?;
    let mut rows = match gated_chain.as_deref() {
            Some(name) => {
                conn.query(
                    format!(
                        "SELECT {} FROM artifacts WHERE job_id = ?1 AND output_name = ?2 ORDER BY version DESC LIMIT 1",
                        cairn_db::artifacts::ARTIFACT_COLUMNS
                    ),
                    params![job_id, name],
                )
                .await?
            }
            None => {
                conn.query(
                    format!(
                        "SELECT {} FROM artifacts WHERE job_id = ?1 ORDER BY version DESC LIMIT 1",
                        cairn_db::artifacts::ARTIFACT_COLUMNS
                    ),
                    (job_id,),
                )
                .await?
            }
    };
    rows.next()
        .await?
        .map(|row| cairn_db::artifacts::artifact_from_row(&row))
        .transpose()
}

/// Resolve a job's terminal (`context-out`) artifact name from its execution
/// snapshot, so confirmation can target that name's version chain. Returns
/// `None` for jobs with no recipe node (task jobs), no `context-out` contract,
/// or an unnamed/legacy contract.
async fn resolve_terminal_artifact_name_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<String>> {
    let (node_id, execution_id) = {
        let mut rows = conn
            .query(
                "SELECT recipe_node_id, execution_id FROM jobs WHERE id = ?1",
                (job_id,),
            )
            .await?;
        match rows.next().await? {
            Some(row) => (row.opt_text(0)?, row.opt_text(1)?),
            None => return Ok(None),
        }
    };
    let (Some(node_id), Some(execution_id)) = (node_id, execution_id) else {
        return Ok(None);
    };
    let info =
        crate::inputs::find_downstream_artifact_schema_conn(conn, &node_id, &execution_id).await?;
    Ok(info.and_then(|info| info.artifact_name))
}

/// Ensure a blockable checkpoint job has an (unconfirmed) artifact whose
/// `confirmed` flag is the gate the projection reads. Used when a standalone
/// checkpoint node arms, so approve has a row to flip.
pub async fn ensure_checkpoint_artifact_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<()> {
    let exists = {
        let mut rows = conn
            .query(
                "SELECT 1 FROM artifacts WHERE job_id = ?1 LIMIT 1",
                (job_id,),
            )
            .await?;
        rows.next().await?.is_some()
    };
    if !exists {
        let now = chrono::Utc::now().timestamp() as i32;
        let artifact_id = ids::mint_child(job_id);
        conn.execute(
            "INSERT INTO artifacts (id, job_id, artifact_type, schema_version, data, version,
                                    created_at, updated_at, confirmed)
             VALUES (?1, ?2, 'checkpoint', 1, '{}', 1, ?3, ?3, 0)",
            params![artifact_id.as_str(), job_id, now],
        )
        .await?;
        let _ =
            cairn_db::stored_status::notifications::artifact_version_written(conn, &artifact_id)
                .await?;
    }
    Ok(())
}

#[cfg(test)]
mod confirmable_tests {
    use super::*;

    async fn seed_job(db: &LocalDb, status: &str) {
        db.execute_script(format!(
            "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id,project_id,number,title,status,attention,created_at,updated_at) VALUES ('i','p',1,'T','active','none',1,1);
             INSERT INTO jobs (id,issue_id,project_id,status,uri_segment,node_name,created_at,updated_at) VALUES ('j','i','p','{status}','b','b',1,1);"
        ))
        .await
        .unwrap();
    }

    async fn insert_artifact(db: &LocalDb, confirmed: i64) {
        db.execute(
            "INSERT INTO artifacts (id,job_id,artifact_type,schema_version,data,version,created_at,updated_at,confirmed)
             VALUES ('a','j','plan',1,'{}',1,1,1,?1)",
            (confirmed,),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn running_job_with_unconfirmed_artifact_is_confirmable() {
        // The key CAIRN-1576 guarantee: an unconfirmed artifact is confirmable
        // even while the producing agent is Running (e.g. mid follow-up).
        let db = crate::storage::migrated_test_db("confirmable-running.db").await;
        seed_job(&db, "running").await;
        insert_artifact(&db, 0).await;
        assert!(matches!(
            validate_confirmable(&db, "j").await,
            Ok(Confirmability::Pending(_))
        ));
    }

    /// Puts job `j` on a checkpoint node, whose gate waits on a human.
    async fn gate_job(db: &LocalDb) {
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "r", "name": "r", "trigger": "manual",
                "nodes": [{
                    "id": "ckpt", "name": "Checkpoint", "nodeType": "checkpoint",
                    "position": { "x": 0.0, "y": 0.0 },
                    "checkpointConfig": { "command": "true" }
                }],
                "edges": []
            },
            "agents": {}, "skills": {}, "tools": {},
            "triggerContext": { "projectId": "p", "triggerType": "manual" },
            "createdAt": 0
        })
        .to_string();
        db.execute(
            "INSERT INTO executions (id,recipe_id,status,started_at,seq,snapshot) VALUES ('e','r','running',1,1,?1)",
            (snapshot,),
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET execution_id = 'e', recipe_node_id = 'ckpt' WHERE id = 'j'",
            (),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_confirmed_gate_names_when_it_was_confirmed() {
        let db = crate::storage::migrated_test_db("confirmable-confirmed.db").await;
        seed_job(&db, "running").await;
        gate_job(&db).await;
        // Confirmed at 5; a version written after confirmation keeps the flag
        // and must not move the answer.
        db.execute_script(
            "INSERT INTO artifacts (id,job_id,artifact_type,schema_version,data,version,created_at,updated_at,confirmed)
             VALUES ('a1','j','checkpoint',1,'{}',1,1,5,1), ('a2','j','checkpoint',1,'{}',2,9,9,1);",
        )
        .await
        .unwrap();
        assert!(matches!(
            validate_confirmable(&db, "j").await,
            Ok(Confirmability::AlreadyConfirmed { at: 5 })
        ));
        let record = db
            .read(|conn| Box::pin(async move { gate_record_conn(conn, "j").await }))
            .await
            .unwrap()
            .expect("the node is gated");
        assert_eq!(
            record.confirmed,
            Some((1, 5)),
            "version 1 was confirmed at 5"
        );
        assert_eq!(record.newest_version, Some(2));
    }

    #[tokio::test]
    async fn a_confirmed_artifact_without_a_gate_is_ungated() {
        // An auto-confirmed artifact carries the same flag; with no gate there
        // is no confirmation, and so no time, to report.
        let db = crate::storage::migrated_test_db("confirmable-ungated.db").await;
        seed_job(&db, "running").await;
        insert_artifact(&db, 1).await;
        assert!(matches!(
            validate_confirmable(&db, "j").await,
            Ok(Confirmability::Ungated)
        ));
    }

    #[tokio::test]
    async fn blocked_job_without_artifact_is_confirmable() {
        // Command checkpoint / missing-output override: still confirmable.
        let db = crate::storage::migrated_test_db("confirmable-blocked.db").await;
        seed_job(&db, "blocked").await;
        assert!(matches!(
            validate_confirmable(&db, "j").await,
            Ok(Confirmability::Pending(_))
        ));
    }
}
