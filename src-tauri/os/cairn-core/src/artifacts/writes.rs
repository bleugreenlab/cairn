use crate::orchestrator::Orchestrator;
use cairn_common::ids;
use cairn_core_base::storage::{DbError, RowExt};
use cairn_db::turso::params;

pub const REVIEW_VERDICT_TYPE: &str = crate::execution::review_rounds::VERDICT_TYPE;

pub fn validate_against_schema(
    schema: &serde_json::Value,
    payload: &serde_json::Value,
) -> Result<(), String> {
    let validator =
        jsonschema::validator_for(schema).map_err(|e| format!("Invalid artifact schema: {e}"))?;
    let errors: Vec<String> = validator
        .iter_errors(payload)
        .map(|e| {
            let path = e.instance_path.to_string();
            if path.is_empty() {
                e.to_string()
            } else {
                format!("{e} (at {path})")
            }
        })
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "Artifact does not match its schema:\n- {}",
            errors.join("\n- ")
        ))
    }
}

pub async fn load_job_output_contract(
    orch: &Orchestrator,
    job_id: &str,
) -> Option<crate::models::DelegatedOutputContract> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok()?;
    let json = db
        .query_opt_text(
            "SELECT output_contract FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
        )
        .await
        .ok()
        .flatten()?;
    serde_json::from_str(&json).ok()
}

pub(crate) async fn capture_call_structured_output(
    orch: &Orchestrator,
    run_id: &str,
    mut value: serde_json::Value,
) -> Result<bool, String> {
    let owning = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
        .await
        .map_err(|e| e.to_string())?;
    let Some(job_id) = owning
        .query_opt_text(
            "SELECT job_id FROM runs WHERE id = ?1",
            (run_id.to_string(),),
        )
        .await
        .map_err(|e| e.to_string())?
    else {
        return Ok(false);
    };

    let Some(contract) = load_job_output_contract(orch, &job_id).await else {
        return Ok(false);
    };
    let output_name = contract.artifact_name();

    if load_latest_artifact(orch, &job_id, &output_name)
        .await
        .is_some()
    {
        return Ok(false);
    }

    // WHY: Materialization paths expire with the live cell; persist stable image references instead.
    crate::durable_content::normalize_json_for_run(orch, run_id, &mut value).await?;

    let schema_value = crate::output_schemas::resolve_output_schema(
        orch.schema_dir.as_deref(),
        &contract.schema_type,
    )
    .map_err(|e| format!("Failed to resolve call output schema: {e}"))?;
    validate_against_schema(&schema_value, &value)?;

    let data_json = serde_json::to_string(&value)
        .map_err(|e| format!("Failed to serialize captured structured output: {e}"))?;

    let stored = store_artifact(
        orch,
        &job_id,
        &output_name,
        &output_name,
        data_json,
        true,
        false,
        Some(&job_id),
    )
    .await?;

    let artifact = crate::models::Artifact {
        id: stored.artifact_id.clone(),
        job_id: Some(job_id.clone()),
        artifact_type: stored.artifact_type.clone(),
        schema_version: 1,
        data: value,
        version: stored.version,
        parent_version_id: stored.parent_version_id.clone(),
        output_name: stored.output_name.clone(),
        created_at: stored.created_at as i64,
        updated_at: stored.updated_at as i64,
        seen_at: None,
        confirmed: true,
    };
    let artifact_db = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
        .await
        .map_err(|e| e.to_string())?;
    orch.notifier.artifact(&artifact_db, &artifact).await;
    let _ = orch.services.emitter.emit(
        "artifact-submitted",
        serde_json::json!({
            "artifact_id": stored.artifact_id,
            "job_id": job_id,
            "artifact_type": stored.artifact_type,
            "version": stored.version,
        }),
    );

    if let Err(e) = crate::execution::advancement::recompute_job(orch, &job_id) {
        log::warn!("recompute_job after captured call output failed for {job_id}: {e}");
    }

    log::info!(
        "Captured native structured output as call artifact: run={run_id} job={job_id} type={output_name} v{}",
        stored.version
    );
    Ok(true)
}

pub struct StoredArtifact {
    pub artifact_id: String,
    pub artifact_type: String,
    pub version: i32,
    pub pr_prose_debt: Option<cairn_core_base::merge_requests::context::MrContext>,
    pub parent_version_id: Option<String>,
    pub output_name: Option<String>,
    pub created_at: i32,
    pub updated_at: i32,
}

pub async fn load_latest_artifact(
    orch: &Orchestrator,
    job_id: &str,
    output_name: &str,
) -> Option<(serde_json::Value, bool)> {
    let job_id = job_id.to_string();
    let output_name = output_name.to_string();
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id).await else {
        return None;
    };
    let row: Option<(String, i64)> = db
        .read(|conn| {
            let job_id = job_id.clone();
            let output_name = output_name.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT data, confirmed FROM artifacts WHERE job_id = ?1 AND output_name = ?2 ORDER BY version DESC LIMIT 1",
                        params![job_id.as_str(), output_name.as_str()],
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| Ok::<_, DbError>((row.text(0)?, row.i64(1)?)))
                    .transpose()
            })
        })
        .await
        .ok()
        .flatten();
    row.and_then(|(data, confirmed)| {
        serde_json::from_str(&data)
            .ok()
            .map(|value| (value, confirmed != 0))
    })
}

async fn verdict_store_lock(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
) -> Result<Option<crate::orchestrator::JjStoreGuard>, String> {
    let project_id = db
        .query_opt_text(
            "SELECT project_id FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some(project_id) = project_id else {
        return Ok(None);
    };
    let repository =
        cairn_core_base::projects::crud::resolve_local_repo_path_and_key(&orch.db, &project_id)
            .await
            .ok()
            .and_then(|(path, _)| path)
            .filter(|path| !path.trim().is_empty());
    let Some(repository) = repository else {
        return Ok(None);
    };
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, std::path::Path::new(&repository));
    crate::orchestrator::acquire_store_lock(
        orch,
        Some(&store),
        crate::orchestrator::StoreLockClass::Foreground,
        "review verdict write",
        crate::orchestrator::STORE_LOCK_TIMEOUT,
    )
    .await
    .map_err(|busy| format!("The verdict was not recorded: {busy}"))
}

#[cfg(any(test, feature = "test-utils"))]
pub mod verdict_pause {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock, Mutex};
    use tokio::sync::Notify;

    type Pause = (Arc<Notify>, Arc<Notify>);
    static PAUSES: LazyLock<Mutex<HashMap<String, Pause>>> = LazyLock::new(Default::default);

    pub fn after_head(job_id: &str) -> Pause {
        let pause = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        PAUSES
            .lock()
            .unwrap()
            .insert(job_id.to_string(), pause.clone());
        pause
    }

    pub(super) async fn reached(job_id: &str) {
        let pause = PAUSES.lock().unwrap().remove(job_id);
        if let Some((reached, resume)) = pause {
            reached.notify_one();
            resume.notified().await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn store_artifact(
    orch: &Orchestrator,
    job_id: &str,
    artifact_type: &str,
    output_name: &str,
    data_json: String,
    confirmed: bool,
    report_handoff: bool,
    written_by_job_id: Option<&str>,
) -> Result<StoredArtifact, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await?;
    store_artifact_version(
        orch,
        &db,
        job_id,
        artifact_type,
        output_name,
        data_json,
        confirmed,
        report_handoff,
        written_by_job_id,
        false,
        false,
        false,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn store_artifact_version(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    artifact_type: &str,
    output_name: &str,
    data_json: String,
    confirmed: bool,
    report_handoff: bool,
    written_by_job_id: Option<&str>,
    resumes_producer: bool,
    holds_store_lock: bool,
    create_pr: bool,
    prose_hold_reason: Option<&str>,
) -> Result<StoredArtifact, String> {
    let job_id = job_id.to_string();
    let artifact_type = artifact_type.to_string();
    let output_name = output_name.to_string();
    let written_by_job_id = written_by_job_id.map(str::to_string);
    let prose_hold_reason = prose_hold_reason.map(str::to_string);
    let is_verdict = artifact_type == REVIEW_VERDICT_TYPE;
    // WHY: Bookmark writers take the store lock before journaling to the database. Hold that order and keep the head stable through insert.
    let _store_guard = if is_verdict && !holds_store_lock {
        verdict_store_lock(orch, db, &job_id).await?
    } else {
        None
    };
    let review = if is_verdict {
        let schema = cairn_workflow::output_schemas::load_embedded_preset_schema(&artifact_type)?;
        let value = serde_json::from_str(&data_json).map_err(|error| error.to_string())?;
        validate_against_schema(&schema, &value)?;
        let write = crate::artifacts::review_anchor::prepare_write(
            orch,
            db,
            &job_id,
            &output_name,
            written_by_job_id.as_deref(),
        )
        .await?;
        #[cfg(any(test, feature = "test-utils"))]
        verdict_pause::reached(&job_id).await;
        Some(write)
    } else {
        None
    };
    let written_at_commit = match &review {
        Some(review) => review.head.clone(),
        None => crate::artifacts::written_at_commit(orch, db, &job_id).await,
    };
    let (stored, delivery, reviewer) = db
        .write(|conn| {
            let prose_hold_reason = prose_hold_reason.clone();
            let review = review.clone();
            let written_at_commit = written_at_commit.clone();
            let written_by_job_id = written_by_job_id.clone();
            let job_id = job_id.clone();
            let data_json = data_json.clone();
            let artifact_type = artifact_type.clone();
            let output_name = output_name.clone();
            Box::pin(async move {
                if let Some(review) = &review {
                    review.advance_conn(conn, &job_id).await?;
                }
                let mut stored = insert_next_artifact_version(
                    conn,
                    &job_id,
                    &artifact_type,
                    &output_name,
                    &data_json,
                    confirmed,
                    written_at_commit.as_deref(),
                    written_by_job_id.as_deref(),
                )
                .await?;
                if let Some(artifact_id) = review
                    .as_ref()
                    .and_then(|write| write.artifact_id.as_deref())
                {
                    conn.execute(
                        "UPDATE artifacts SET reviewed_artifact_id = ?1 WHERE id = ?2",
                        params![artifact_id, stored.artifact_id.as_str()],
                    )
                    .await?;
                }
                if create_pr {
                    stored.pr_prose_debt = record_pr_prose_debt(
                        conn,
                        &job_id,
                        &stored.artifact_id,
                        prose_hold_reason.as_deref(),
                    )
                    .await?;
                }
                // WHY: Mark a resume gate in the insert transaction so a census cannot mistake it for a terminal gate.
                if resumes_producer {
                    conn.execute(
                        "UPDATE artifacts SET resumes_producer = 1 WHERE id = ?1",
                        params![stored.artifact_id.as_str()],
                    )
                    .await?;
                }
                if report_handoff {
                    crate::execution::report_resolution::note_confirmed_conn(
                        conn,
                        &stored.artifact_id,
                        crate::execution::report_resolution::DoneVia::Handoff,
                        None,
                    )
                    .await?;
                }
                let delivery = if review.is_some() {
                    Some(
                        crate::execution::review_verdict_delivery::record_conn(
                            conn,
                            &stored.artifact_id,
                        )
                        .await?,
                    )
                } else {
                    None
                };
                let reviewer = if !create_pr
                    && !is_verdict
                    && written_by_job_id.as_deref() == Some(job_id.as_str())
                    && stored.version > 1
                {
                    use crate::execution::review_rounds::{request_revision_conn, Revision};
                    request_revision_conn(
                        conn,
                        &job_id,
                        Revision::Artifact {
                            id: &stored.artifact_id,
                            version: stored.version,
                        },
                    )
                    .await?
                } else {
                    None
                };
                Ok((stored, delivery, reviewer))
            })
        })
        .await
        .map_err(|e| format!("Failed to store artifact: {}", e))?;
    if let Some(delivery) = delivery {
        delivery.notify(orch).await;
    }
    crate::execution::review_rounds::notify_revision(orch, reviewer);
    Ok(stored)
}

async fn record_pr_prose_debt(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    artifact_id: &str,
    reason: Option<&str>,
) -> Result<Option<cairn_core_base::merge_requests::context::MrContext>, DbError> {
    let Some(mr) =
        cairn_core_base::merge_requests::context::query_mr_context_for_create_pr_artifact_job(
            conn, job_id,
        )
        .await?
    else {
        return Ok(None);
    };
    if !mr.is_local && mr.github_pr_number.is_none() {
        return Ok(None);
    }
    let changed = conn
        .execute(
            "UPDATE merge_requests
                SET prose_hold_state = CASE WHEN prose_hold_state = 'publishing'
                                            THEN 'publishing' ELSE 'held' END,
                    prose_hold_artifact_id = ?2, prose_hold_since = ?3, prose_hold_reason = ?4
              WHERE id = ?1
                AND COALESCE(status, '') NOT IN ('merged', 'closed')
                AND LOWER(COALESCE(github_state, '')) NOT IN ('merged', 'closed')
                AND COALESCE(prose_hold_state, '') NOT IN ('mooting', 'moot')",
            params![
                mr.mr_id.as_str(),
                artifact_id,
                chrono::Utc::now().timestamp(),
                reason
            ],
        )
        .await?;
    if changed == 0 {
        return Err(DbError::internal(
            "The pull request resolved before the create-pr version could be saved",
        ));
    }
    Ok(Some(mr))
}

pub async fn append_restored_artifact_versions(
    orch: &Orchestrator,
    job_id: &str,
    versions: Vec<(String, serde_json::Value, bool)>,
) -> Result<Vec<i32>, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await?;
    let encoded = versions
        .iter()
        .map(|(name, data, confirmed)| {
            serde_json::to_string(data)
                .map(|json| (name.clone(), json, *confirmed))
                .map_err(|e| format!("Failed to serialize artifact: {e}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let written_at_commit = crate::artifacts::written_at_commit(orch, &db, job_id).await;
    let owned_job_id = job_id.to_string();
    let stored = db
        .write(|conn| {
            let job_id = owned_job_id.clone();
            let encoded = encoded.clone();
            let written_at_commit = written_at_commit.clone();
            Box::pin(async move {
                let mut stored = Vec::with_capacity(encoded.len());
                for (name, json, confirmed) in &encoded {
                    stored.push(
                        insert_next_artifact_version(
                            conn,
                            &job_id,
                            name,
                            name,
                            json,
                            *confirmed,
                            written_at_commit.as_deref(),
                            None,
                        )
                        .await?,
                    );
                }
                Ok(stored)
            })
        })
        .await
        .map_err(|e| format!("Failed to store artifact: {e}"))?;
    for (stored, (_, data, confirmed)) in stored.iter().zip(versions) {
        let artifact = crate::models::Artifact {
            id: stored.artifact_id.clone(),
            job_id: Some(job_id.to_string()),
            artifact_type: stored.artifact_type.clone(),
            schema_version: 1,
            data,
            version: stored.version,
            parent_version_id: stored.parent_version_id.clone(),
            output_name: stored.output_name.clone(),
            created_at: stored.created_at as i64,
            updated_at: stored.updated_at as i64,
            seen_at: None,
            confirmed,
        };
        orch.notifier.artifact(&db, &artifact).await;
    }
    Ok(stored.iter().map(|stored| stored.version).collect())
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn insert_next_artifact_version(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    artifact_type: &str,
    output_name: &str,
    data_json: &str,
    confirmed: bool,
    written_at_commit: Option<&str>,
    written_by_job_id: Option<&str>,
) -> Result<StoredArtifact, DbError> {
    // WHY: Disjoint inserts do not conflict. Claim the chain's counter row so a competing writer retries against the committed head.
    let chain = format!("{job_id}\u{1f}{output_name}");
    conn.execute(
        "INSERT INTO address_counters (kind, scope, last)
         SELECT 'artifact_chain', ?1, 0
          WHERE NOT EXISTS (SELECT 1 FROM address_counters
                             WHERE kind = 'artifact_chain' AND scope = ?1)",
        params![chain.as_str()],
    )
    .await?;
    conn.execute(
        "UPDATE address_counters SET last = last + 1 WHERE kind = 'artifact_chain' AND scope = ?1",
        params![chain.as_str()],
    )
    .await?;
    let mut rows = conn
        .query(
            "
            SELECT id, version
            FROM artifacts
            WHERE job_id = ?1 AND output_name = ?2
            ORDER BY version DESC
            LIMIT 1
            ",
            params![job_id, output_name],
        )
        .await?;
    let existing = rows
        .next()
        .await?
        .map(|row| Ok::<_, DbError>((row.text(0)?, row.i64(1)? as i32)))
        .transpose()?;

    let (parent_version_id, version) = match existing {
        Some((parent_id, parent_version)) => (Some(parent_id), parent_version + 1),
        None => (None, 1),
    };
    let now = chrono::Utc::now().timestamp() as i32;
    let artifact_id = ids::mint_child(job_id);

    conn.execute(
        "
        INSERT INTO artifacts (
            id, job_id, artifact_type, schema_version, data, version,
            parent_version_id, output_name, confirmed, created_at, updated_at, written_at_commit,
            written_by_job_id
        )
        VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?7, ?8, ?9, ?9, ?10, ?11)
        ",
        params![
            artifact_id.as_str(),
            job_id,
            artifact_type,
            data_json,
            version,
            parent_version_id.as_deref(),
            output_name,
            if confirmed { 1 } else { 0 },
            now,
            written_at_commit,
            written_by_job_id
        ],
    )
    .await?;
    let _ = cairn_db::stored_status::notifications::artifact_version_written(conn, &artifact_id)
        .await?;
    crate::execution::handoff_followup::artifact_written_conn(conn, job_id, now.into()).await?;
    if let Some(writer) = written_by_job_id {
        crate::execution::artifact_reads::record_read_conn(
            conn,
            writer,
            job_id,
            Some(output_name),
            version.into(),
        )
        .await?;
    }

    Ok(StoredArtifact {
        pr_prose_debt: None,
        artifact_id,
        artifact_type: artifact_type.to_string(),
        version,
        parent_version_id,
        output_name: Some(output_name.to_string()),
        created_at: now,
        updated_at: now,
    })
}

pub fn enforce_artifact_schema(
    orch: &Orchestrator,
    schema: Option<&crate::models::OutputSchema>,
    payload: &serde_json::Value,
    is_patch: bool,
    effective_payload: &mut serde_json::Value,
) -> Result<(), String> {
    let Some(schema) = schema else {
        return Ok(());
    };
    let schema_value =
        crate::output_schemas::resolve_output_schema(orch.schema_dir.as_deref(), schema)
            .map_err(|e| format!("Failed to resolve artifact schema: {e}"))?;
    // WHY: Check submitted fields before merging so a caller cannot add an undeclared field, but can still edit an older version carrying one.
    let replaced_text = is_patch
        && cairn_core_base::text_edits::text_replacement::TextReplacement::requested(payload);
    let submitted_fields = if replaced_text {
        None
    } else {
        reject_undeclared_artifact_keys(&schema_value, payload)?;
        payload.as_object()
    };
    drop_inherited_undeclared_keys(&schema_value, submitted_fields, effective_payload);
    validate_against_schema(&schema_value, effective_payload)
}

pub fn artifact_fields(
    orch: &Orchestrator,
    schema: Option<&crate::models::OutputSchema>,
) -> Vec<(String, bool)> {
    let Some(schema) = schema.and_then(|schema| {
        crate::output_schemas::resolve_output_schema(orch.schema_dir.as_deref(), schema).ok()
    }) else {
        return Vec::new();
    };
    let required = |key: &str| {
        schema
            .get("required")
            .and_then(|value| value.as_array())
            .is_some_and(|keys| keys.iter().any(|required| required == key))
    };
    let mut fields: Vec<(String, bool)> = schema
        .get("properties")
        .and_then(|value| value.as_object())
        .into_iter()
        .flatten()
        .map(|(key, _)| (key.clone(), required(key)))
        .collect();
    fields.sort_by_key(|(_, required)| !required);
    fields
}

pub fn drop_inherited_undeclared_keys(
    schema: &serde_json::Value,
    submitted_fields: Option<&serde_json::Map<String, serde_json::Value>>,
    effective: &mut serde_json::Value,
) {
    if schema
        .get("additionalProperties")
        .and_then(|value| value.as_bool())
        != Some(false)
    {
        return;
    }
    let (Some(properties), Some(object)) = (
        schema.get("properties").and_then(|value| value.as_object()),
        effective.as_object_mut(),
    ) else {
        return;
    };
    object.retain(|key, _| {
        properties.contains_key(key)
            || submitted_fields.is_some_and(|fields| fields.contains_key(key))
    });
}

pub fn reject_undeclared_artifact_keys(
    schema: &serde_json::Value,
    payload: &serde_json::Value,
) -> Result<(), String> {
    let (Some(payload_obj), Some(properties)) = (
        payload.as_object(),
        schema.get("properties").and_then(|value| value.as_object()),
    ) else {
        return Ok(());
    };
    if schema
        .get("additionalProperties")
        .and_then(|value| value.as_bool())
        == Some(true)
    {
        return Ok(());
    }
    let unknown: Vec<String> = payload_obj
        .keys()
        .filter(|key| !properties.contains_key(*key))
        .map(|key| format!("`{key}`"))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    let mut accepted: Vec<&str> = properties.keys().map(String::as_str).collect();
    accepted.sort_unstable();
    Err(format!(
        "Artifact write rejected: this artifact has no field {}. Its fields are: {}. \
         A create or field-merge patch carries the artifact's own fields; to edit prose in \
         place, send {{old_string, new_string}} (with an optional `field` selector) instead.",
        unknown.join(", "),
        accepted.join(", ")
    ))
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub async fn capture_call_structured_output(
        orch: &Orchestrator,
        run_id: &str,
        value: serde_json::Value,
    ) -> Result<bool, String> {
        super::capture_call_structured_output(orch, run_id, value).await
    }
}
