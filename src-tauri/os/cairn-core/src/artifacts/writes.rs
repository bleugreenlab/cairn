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
    pub pr_prose_debt: Option<crate::merge_requests::context::MrContext>,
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
) -> Result<Option<crate::merge_requests::context::MrContext>, DbError> {
    let Some(mr) =
        crate::merge_requests::context::query_mr_context_for_create_pr_artifact_job(conn, job_id)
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

#[cfg(test)]
mod capture_tests {
    use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
    use cairn_db::turso::params;
    use serde_json::json;
    use std::sync::Arc;

    async fn orch_with_db() -> (Orchestrator, Arc<LocalDb>) {
        let local = Arc::new(
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("capture.db"))
                .await
                .unwrap(),
        );
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(local.clone(), search));
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        (orch, local)
    }

    fn score_contract() -> String {
        serde_json::to_string(&crate::models::DelegatedOutputContract {
            schema_type: crate::models::OutputSchema::Custom(json!({
                "type": "object",
                "properties": {"score": {"type": "number"}},
                "required": ["score"],
                "additionalProperties": false
            })),
            tool_name: None,
            description: None,
        })
        .unwrap()
    }

    async fn seed_call(db: &LocalDb, job_id: &str, run_id: &str, contract: Option<String>) {
        let job_id = job_id.to_string();
        let run_id = run_id.to_string();
        db.write(|conn| {
            let job_id = job_id.clone();
            let run_id = run_id.clone();
            let contract = contract.clone();
            Box::pin(async move {
                conn.execute("INSERT OR IGNORE INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',7,'T','active',1,1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)", ()).await?;
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, agent_config_id, output_contract, created_at, updated_at) VALUES (?1,'e','i','p','running','web-researcher',?2,1,1)",
                    params![job_id.as_str(), contract.as_deref()],
                ).await?;
                conn.execute(
                    "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) VALUES (?1,?2,'i','live',1,1)",
                    params![run_id.as_str(), job_id.as_str()],
                ).await?;
                Ok(())
            })
        }).await.unwrap();
    }

    async fn artifact_count(db: &LocalDb, job_id: &str) -> i64 {
        let job_id = job_id.to_string();
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT COUNT(*) FROM artifacts WHERE job_id = ?1",
                        (job_id.as_str(),),
                    )
                    .await?;
                let row = rows.next().await?.unwrap();
                row.i64(0)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn artifact_versions_keep_the_producing_bookmark_not_checkout_head() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "j-call", "r-call", Some(score_contract())).await;
        let checkout = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .current_dir(checkout.path())
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        git(&["init", "-q", "-b", "main"]);
        git(&["config", "user.email", "test@cairn.local"]);
        git(&["config", "user.name", "Cairn Test"]);
        git(&["commit", "--allow-empty", "-q", "-m", "plan baseline"]);
        let baseline = git(&["rev-parse", "HEAD"]);
        git(&["commit", "--allow-empty", "-q", "-m", "checkout ahead"]);
        let checkout_head = git(&["rev-parse", "HEAD"]);
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, checkout.path());
        cairn_core_base::jj::ensure_project_store(&jj, &store, checkout.path()).unwrap();
        cairn_core_base::jj::create_bookmark_at(&jj, &store, "producer", &baseline).unwrap();
        db.execute(
            "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
            params![checkout.path().to_str().unwrap()],
        )
        .await
        .unwrap();

        let branchless = super::store_artifact(
            &orch,
            "j-call",
            "notes",
            "notes",
            "{}".into(),
            true,
            false,
            None,
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET branch = 'producer' WHERE id = 'j-call'",
            (),
        )
        .await
        .unwrap();
        let v1 = super::store_artifact(
            &orch,
            "j-call",
            "plan",
            "plan",
            "{}".into(),
            false,
            false,
            None,
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET uri_segment = 'builder', node_name = 'builder' WHERE id = 'j-call'",
            (),
        )
        .await
        .unwrap();
        crate::pages::write_page(
            &orch,
            &crate::pages::PageAddress::parse("cairn://p/prj/7/1/builder/pages/sketch").unwrap(),
            &crate::pages::PageWriter { job_id: "j-call".into() },
            &json!({"title": "Sketch", "files": {"index.js": "export default function Page() { return null; }"}}),
            false,
            false,
        ).await.unwrap();
        cairn_core_base::jj::set_bookmark_at(&jj, &store, "producer", &checkout_head).unwrap();
        let v2 = super::store_artifact(
            &orch,
            "j-call",
            "plan",
            "plan",
            "{}".into(),
            false,
            false,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            v2.parent_version_id.as_deref(),
            Some(v1.artifact_id.as_str())
        );
        super::append_restored_artifact_versions(
            &orch,
            "j-call",
            vec![("plan".into(), json!({}), true)],
        )
        .await
        .unwrap();

        assert!(
            super::capture_call_structured_output(&orch, "r-call", json!({"score": 7}),)
                .await
                .unwrap()
        );

        let provenance = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT output_name, version, written_at_commit FROM artifacts \
                     WHERE job_id = 'j-call' ORDER BY output_name, version",
                            (),
                        )
                        .await?;
                    let mut values = Vec::new();
                    while let Some(row) = rows.next().await? {
                        values.push((row.text(0)?, row.i64(1)?, row.opt_text(2)?));
                    }
                    Ok(values)
                })
            })
            .await
            .unwrap();
        assert_eq!(branchless.version, 1);
        assert_eq!(
            provenance,
            vec![
                ("notes".into(), 1, None),
                ("pages/sketch".into(), 1, Some(baseline.clone())),
                ("plan".into(), 1, Some(baseline)),
                ("plan".into(), 2, Some(checkout_head.clone())),
                ("plan".into(), 3, Some(checkout_head.clone())),
                ("return".into(), 1, Some(checkout_head)),
            ]
        );
        db.execute("UPDATE jobs SET branch = 'missing' WHERE id = 'j-call'", ())
            .await
            .unwrap();
        let unknown = super::store_artifact(
            &orch,
            "j-call",
            "plan",
            "plan",
            "{}".into(),
            false,
            false,
            None,
        )
        .await
        .unwrap();
        assert_eq!(unknown.version, 4);
        let commit = db
            .query_opt_text(
                "SELECT written_at_commit FROM artifacts WHERE job_id = ?1 AND output_name = ?2 AND version = ?3",
                params!["j-call", "plan", 4],
            )
            .await
            .unwrap();
        assert_eq!(commit, None);
        assert_eq!(artifact_count(&db, "j-call").await, 7);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn verdict_keeps_its_round_anchor_across_turns_and_requires_a_committed_head() {
        use crate::execution::review_rounds::{settle_conn, Rounds, VERDICT_TYPE};
        use crate::orchestrator::attention_push::Wake;

        let (orch, db) = orch_with_db().await;
        seed_call(&db, "review", "review-run", None).await;
        let checkout = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .current_dir(checkout.path())
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        git(&["init", "-q", "-b", "main"]);
        git(&["config", "user.email", "test@cairn.local"]);
        git(&["config", "user.name", "Cairn Test"]);
        let commit = |subject: &str| {
            git(&["commit", "--allow-empty", "-q", "-m", subject]);
            git(&["rev-parse", "HEAD"])
        };
        let a = commit("round-one");
        let b = commit("builder changed after task wait");
        let c = commit("builder changed after verdict");
        let d = commit("proven replay");
        let e = commit("unreadable replay");
        let f = commit("moved during a verdict write");
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, checkout.path());
        cairn_core_base::jj::ensure_project_store(&jj, &store, checkout.path()).unwrap();
        cairn_core_base::jj::create_bookmark_at(&jj, &store, "builder-branch", &a).unwrap();
        db.execute(
            "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
            params![checkout.path().to_str().unwrap()],
        )
        .await
        .unwrap();

        let mut recipe = crate::models::RecipeFile::from_yaml(include_str!(
            "../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"
        ))
        .unwrap()
        .into_recipe(Some("default".into()), None);
        let reviewer = recipe
            .nodes
            .iter_mut()
            .find(|node| node.name == "Review")
            .unwrap();
        reviewer.agent_config.as_mut().unwrap().rounds = None;
        let reviewer_id = reviewer.id.clone();
        let mut snapshot = crate::models::ExecutionSnapshot::new(
            crate::models::RecipeSnapshot {
                id: recipe.id,
                name: recipe.name,
                description: recipe.description,
                trigger: recipe.trigger,
                nodes: recipe.nodes,
                edges: recipe.edges,
            },
            Default::default(),
            Default::default(),
            crate::models::TriggerContext {
                issue_id: Some("i".into()),
                project_id: "p".into(),
                trigger_type: crate::models::TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        crate::execution::branch_target::prune_for_contribution(&mut snapshot).unwrap();
        let snapshot = snapshot.to_json().unwrap();
        db.execute(
            "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
            params![snapshot],
        )
        .await
        .unwrap();
        db.execute_script(format!(
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, branch, status, uri_segment, created_at, updated_at)
                VALUES('builder','e','i','p','builder-branch','idle','builder',1,1);
             UPDATE jobs SET recipe_node_id = '{reviewer_id}', parent_job_id = 'builder',
                branch = 'builder-branch', uri_segment = 'review' WHERE id = 'review';"
        )).await.unwrap();

        let start = |sequence: i64, reason: &'static str| {
            let db = db.clone();
            let orch = &orch;
            async move {
                let turn = format!("turn-{sequence}");
                db.execute(
                    "INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
                     VALUES(?1,'session','review',?2,'pending',?3,1,1)",
                    params![turn.as_str(), sequence, reason],
                ).await.unwrap();
                crate::execution::jobs::start_turn(orch, &turn, "review-run").unwrap();
            }
        };
        let anchor = || {
            db.query_one(
                "SELECT review_anchor_round, review_anchor_head FROM jobs WHERE id = 'review'",
                (),
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
        };
        let store_verdict = |payload: serde_json::Value| {
            super::store_artifact(
                &orch,
                "review",
                VERDICT_TYPE,
                "verdict",
                payload.to_string(),
                true,
                false,
                Some("review"),
            )
        };
        let approval = json!({"verdict":"approved","notes":format!("Earlier SHA: {a}")});

        start(1, "initial").await;
        assert_eq!(anchor().await.unwrap(), (1, a.clone()));
        for bad in [
            json!({"verdict":"approved","commit":a}),
            json!({"verdict":"approved","head":a}),
            json!({"verdict":"changes_requested"}),
            json!({"verdict":"changes_requested","findings":[]}),
        ] {
            assert!(store_verdict(bad)
                .await
                .err()
                .unwrap()
                .contains("does not match its schema"));
        }
        db.execute(
            "UPDATE turns SET state = 'completed' WHERE id = 'turn-1'",
            (),
        )
        .await
        .unwrap();
        cairn_core_base::jj::set_bookmark_at(&jj, &store, "builder-branch", &b).unwrap();
        start(2, "follow_up").await;
        assert_eq!(anchor().await.unwrap(), (1, a.clone()));
        let refusal = store_verdict(approval.clone())
            .await
            .err()
            .expect("moved head must be refused");
        for evidence in [a.as_str(), b.as_str(), "builder changed after task wait"] {
            assert!(refusal.contains(evidence), "{refusal}");
        }
        assert_eq!(artifact_count(&db, "review").await, 0);
        assert_eq!(anchor().await.unwrap(), (1, b.clone()));
        let stored = store_verdict(approval.clone()).await.unwrap();
        let stamp = db
            .query_one(
                "SELECT written_at_commit, written_by_job_id FROM artifacts WHERE id = ?1",
                params![stored.artifact_id],
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(stamp, (b.clone(), "review".to_string()));
        db.execute(
            "UPDATE turns SET state = 'completed' WHERE id = 'turn-2'",
            (),
        )
        .await
        .unwrap();

        cairn_core_base::jj::set_bookmark_at(&jj, &store, "builder-branch", &c).unwrap();
        start(3, "follow_up").await;
        assert_eq!(anchor().await.unwrap(), (1, b));
        db.execute(
            "UPDATE turns SET state = 'completed' WHERE id = 'turn-3'",
            (),
        )
        .await
        .unwrap();
        let outcome = db
            .write(|conn| {
                Box::pin(
                    async move { settle_conn(conn, Some("builder"), "review", Wake::Wake).await },
                )
            })
            .await
            .unwrap();
        assert_eq!(outcome, Rounds::UnboundedStarted { round: 2 });
        start(4, "follow_up").await;
        assert_eq!(anchor().await.unwrap(), (2, c.clone()));

        db.execute_script(format!(
            "INSERT INTO branch_advance_acceptances
                (id, project_id, store_path, branch, head_before, head_after, base_branch,
                 base_commit, captured_operation, dropped_commits_json, inherited_drops_json, status, created_at)
             VALUES('r1','p','/store','builder-branch','{c}','{d}','main','base','op','[]','[]','accepted',3),
                   ('r2','p','/store','builder-branch','{d}','{e}','main','base','op','[]','[]','accepted',4);
             INSERT INTO replay_comparisons
                (project_id, store_path, bookmark, before_commit, after_commit, outcome, reason, observed_ms)
             VALUES('p','/store','builder-branch','{c}','{d}','unchanged',NULL,3),
                   ('p','/store','builder-branch','{d}','{e}','unreadable','unavailable',4);"
        )).await.unwrap();
        cairn_core_base::jj::set_bookmark_at(&jj, &store, "builder-branch", &d).unwrap();
        let replayed = store_verdict(approval.clone()).await.unwrap();
        assert_eq!(replayed.version, 2);
        assert_eq!(anchor().await.unwrap(), (2, d));
        cairn_core_base::jj::set_bookmark_at(&jj, &store, "builder-branch", &e).unwrap();
        let unreadable = store_verdict(approval.clone()).await.err().unwrap();
        assert!(unreadable.contains("unreadable replay"), "{unreadable}");

        db.execute("UPDATE jobs SET branch = 'missing' WHERE id = 'review'", ())
            .await
            .unwrap();
        let refusal = store_verdict(approval.clone()).await.err().unwrap();
        assert!(
            refusal.contains("could not resolve the head of `missing`"),
            "{refusal}"
        );
        assert_eq!(artifact_count(&db, "review").await, 2);

        db.execute("UPDATE jobs SET rounds_run = 3 WHERE id = 'review'", ())
            .await
            .unwrap();
        start(5, "follow_up").await;
        db.execute(
            "UPDATE jobs SET branch = 'builder-branch' WHERE id = 'review'",
            (),
        )
        .await
        .unwrap();
        let refusal = store_verdict(approval.clone()).await.err().unwrap();
        assert!(refusal.contains(&format!("Review `{e}`")), "{refusal}");
        assert_eq!(artifact_count(&db, "review").await, 2);
        assert_eq!(anchor().await.unwrap(), (3, e.clone()));
        let stored = store_verdict(approval.clone()).await.unwrap();
        let stamp = db
            .query_opt_text(
                "SELECT written_at_commit FROM artifacts WHERE id = ?1",
                params![stored.artifact_id],
            )
            .await
            .unwrap();
        assert_eq!(stamp.as_deref(), Some(e.as_str()));

        db.execute_script(
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, parent_job_id, branch, status, uri_segment, created_at, updated_at)
                VALUES('sub','e','i','p','review','builder-branch','running','sub',1,1),
                      ('adhoc','e','i','p','builder','builder-branch','running','adhoc',1,1);",
        )
        .await
        .unwrap();
        let write_as = |job: &'static str, writer: &'static str| {
            super::store_artifact(
                &orch,
                job,
                VERDICT_TYPE,
                "verdict",
                approval.to_string(),
                true,
                false,
                Some(writer),
            )
        };
        for (job, writer) in [("review", "builder"), ("review", "sub"), ("adhoc", "adhoc")] {
            let refused = write_as(job, writer).await.err().unwrap();
            assert!(
                refused.contains("Only the reviewer producing the declared verdict"),
                "{job} by {writer}: {refused}"
            );
        }
        assert_eq!(artifact_count(&db, "review").await, 3);
        assert_eq!(artifact_count(&db, "adhoc").await, 0);

        let (reached, resume) = super::verdict_pause::after_head("review");
        let mover = cairn_common::task::spawn({
            let (orch, store, jj, f) = (orch.clone(), store.clone(), jj.clone(), f.clone());
            async move {
                reached.notified().await;
                let blocked = orch
                    .acquire_jj_store_lock_with_timeout(
                        &store,
                        crate::orchestrator::StoreLockClass::Foreground,
                        "test bookmark move",
                        Some(std::time::Duration::from_millis(300)),
                    )
                    .await;
                assert!(blocked.is_err(), "the verdict write holds the store lock");
                resume.notify_one();
                let _guard = orch
                    .acquire_jj_store_lock(
                        &store,
                        crate::orchestrator::StoreLockClass::Foreground,
                        "test bookmark move",
                    )
                    .await;
                cairn_core_base::jj::set_bookmark_at(&jj, &store, "builder-branch", &f).unwrap();
            }
        });
        let written = store_verdict(approval).await.unwrap();
        mover.await.unwrap();
        let stamp = db
            .query_opt_text(
                "SELECT written_at_commit FROM artifacts WHERE id = ?1",
                params![written.artifact_id],
            )
            .await
            .unwrap();
        assert_eq!(stamp.as_deref(), Some(e.as_str()));
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&jj, &store, "builder-branch").as_deref(),
            Some(f.as_str())
        );
        let gate = |head: String| {
            let (db, store) = (db.clone(), store.clone());
            async move {
                crate::execution::review_verdicts::require_approval(
                    &db,
                    &store,
                    "e",
                    "p",
                    "builder-branch",
                    &head,
                )
                .await
            }
        };
        assert_eq!(gate(e.clone()).await.unwrap().commit, e);
        let refused = gate(f.clone()).await.unwrap_err();
        assert!(
            refused.contains(&format!("approved `{e}`, not head `{f}`")),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn captures_conforming_output_as_return_artifact() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "j-call", "r-call", Some(score_contract())).await;

        assert!(
            super::capture_call_structured_output(&orch, "r-call", json!({"score": 7}))
                .await
                .unwrap(),
            "a fresh conforming result is captured"
        );
        assert_eq!(artifact_count(&db, "j-call").await, 1);

        assert!(
            !super::capture_call_structured_output(&orch, "r-call", json!({"score": 9}))
                .await
                .unwrap(),
            "capture is a no-op once the artifact exists"
        );
        assert_eq!(artifact_count(&db, "j-call").await, 1);
    }

    #[tokio::test]
    async fn rejects_non_conforming_output_without_storing() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "j-bad", "r-bad", Some(score_contract())).await;

        assert!(
            super::capture_call_structured_output(&orch, "r-bad", json!({"nope": true}))
                .await
                .is_err()
        );
        assert_eq!(artifact_count(&db, "j-bad").await, 0);
    }

    #[tokio::test]
    async fn no_op_when_run_carries_no_output_contract() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "j-node", "r-node", None).await;

        assert!(
            !super::capture_call_structured_output(&orch, "r-node", json!({"score": 7}))
                .await
                .unwrap()
        );
        assert_eq!(artifact_count(&db, "j-node").await, 0);
    }
}
