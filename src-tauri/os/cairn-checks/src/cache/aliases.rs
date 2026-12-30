use super::attachment::{
    attach_manual_check_observation_conn, HandleAttachment, ObservationWriteError,
};
use super::observation::{CachedCheckObservationWrite, FreshCheckObservationWrite};
use super::rows::{
    revision_source, run_checkpoint_cache_db, RowFamily, CHECK_RESULT_CACHE_KEY_INDEX,
};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::{params, Value};
use std::sync::Arc;

pub(super) fn result_answers_the_lane(
    passed: bool,
    failure_kind: Option<&str>,
    target_results_json: Option<&str>,
) -> bool {
    let parsed = target_results_json.and_then(|json| {
        serde_json::from_str::<crate::check_parsers::ParsedCheckResult>(json).ok()
    });
    crate::verdict::row_existence(
        passed,
        failure_kind,
        None,
        parsed
            .as_ref()
            .map(|parsed| parsed.verdict_facts())
            .as_ref(),
    )
    .answers_the_lane()
}

pub(super) fn projected_verdict_row_sql() -> String {
    format!(
        "SELECT source_observation_id, passed, failure_kind, target_results_json
           FROM check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND environment_fingerprint = ?4 AND result_schema_version = ?5
            AND {}",
        RowFamily::Verdict.predicate("row_family"),
    )
}

// WHY: Turso does not push outer filters through this union when it joins the observation table, so
// each arm carries the key predicates.
pub(super) fn check_aliases_sql(predicate: &str, workspace_suffix: &str) -> String {
    format!(
        "(SELECT project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
            source_observation_id,tree_hash,input_hash,disposition,evaluated_at,defined_by_commit_sha,
            CASE WHEN defined_by_commit_sha IS NOT NULL THEN 'in_tree' END AS config_source,
            NULL AS config_project_id,NULL AS config_store_sha FROM check_result_commit_aliases
           WHERE {predicate}
         UNION ALL SELECT project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
            source_observation_id,tree_hash,input_hash,disposition,evaluated_at,NULL,'workspace',project_id,config_store_sha
           FROM check_result_workspace_aliases
          WHERE {predicate} {workspace_suffix})"
    )
}
pub(super) const ALIAS_ENVIRONMENT_KEY: &str =
    "project_id = ?1 AND commit_sha = ?2 AND check_name = ?3
    AND environment_fingerprint = ?4 AND result_schema_version = ?5";

pub(super) fn config_source_family_sql(param: &str, column: &str) -> String {
    format!(
        "(({param}='in_tree' AND {column} IS NOT 'workspace') \
          OR ({param}='workspace' AND {column}='workspace'))"
    )
}

fn aliased_observation_sql() -> String {
    let aliases = check_aliases_sql(ALIAS_ENVIRONMENT_KEY, "AND config_store_sha = ?7");
    format!(
        "SELECT o.id, o.verdict, o.failure_kind, o.input_hash
       FROM {aliases} a
       JOIN check_result_observations o ON o.id = a.source_observation_id
      WHERE {} AND a.config_store_sha IS ?7",
        config_source_family_sql("?6", "a.config_source"),
    )
}

struct ProjectedVerdict {
    source_observation_id: Option<String>,
    passed: bool,
    failure_kind: Option<String>,
    target_results_json: Option<String>,
}

async fn projected_verdict(
    conn: &cairn_core_base::storage::TrackedConnection,
    observation: &FreshCheckObservationWrite,
    input_hash: &str,
) -> DbResult<Option<ProjectedVerdict>> {
    let mut rows = conn
        .query(
            &projected_verdict_row_sql(),
            params![
                observation.project_id.as_str(),
                observation.check_name.as_str(),
                input_hash,
                observation.environment_fingerprint.as_str(),
                observation.result_schema_version
            ],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(ProjectedVerdict {
        source_observation_id: row.opt_text(0)?,
        passed: row.i64(1)? != 0,
        failure_kind: row.opt_text(2)?,
        target_results_json: row.opt_text(3)?,
    }))
}

pub(super) async fn projection_holds_an_answer(
    conn: &cairn_core_base::storage::TrackedConnection,
    observation: &FreshCheckObservationWrite,
) -> DbResult<bool> {
    Ok(
        projected_verdict(conn, observation, &observation.input_hash)
            .await?
            .is_some_and(|row| {
                result_answers_the_lane(
                    row.passed,
                    row.failure_kind.as_deref(),
                    row.target_results_json.as_deref(),
                )
            }),
    )
}

pub(super) async fn alias_names_an_answer(
    conn: &cairn_core_base::storage::TrackedConnection,
    observation: &FreshCheckObservationWrite,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            &aliased_observation_sql(),
            params![
                observation.project_id.as_str(),
                observation.commit_sha.as_str(),
                observation.check_name.as_str(),
                observation.environment_fingerprint.as_str(),
                observation.result_schema_version,
                revision_source(&observation.governing_revision),
                observation
                    .governing_revision
                    .workspace_commit()
                    .map(|(_, s)| s)
            ],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(false);
    };
    let (id, verdict, failure_kind, input_hash) =
        (row.text(0)?, row.text(1)?, row.opt_text(2)?, row.text(3)?);
    drop(rows);
    let target_results_json = projected_verdict(conn, observation, &input_hash)
        .await?
        .filter(|row| row.source_observation_id.as_deref() == Some(id.as_str()))
        .and_then(|row| row.target_results_json);
    Ok(result_answers_the_lane(
        verdict == "passed",
        failure_kind.as_deref(),
        target_results_json.as_deref(),
    ))
}

pub(super) async fn write_check_alias(
    conn: &cairn_core_base::storage::TrackedConnection,
    observation: &CachedCheckObservationWrite,
    disposition: &str,
) -> DbResult<u64> {
    let workspace = observation.governing_revision.workspace_commit();
    let (table, revision_column, revision_value) = match workspace {
        Some((_, sha)) => (
            "check_result_workspace_aliases",
            "config_store_sha",
            Some(sha),
        ),
        None => (
            "check_result_commit_aliases",
            "defined_by_commit_sha",
            observation.governing_revision.in_tree_commit(),
        ),
    };
    let revision_key = if workspace.is_some() {
        " AND config_store_sha=?6"
    } else {
        ""
    };
    if disposition == "fresh" {
        let mut values: Vec<Value> = vec![
            observation.project_id.clone().into(),
            observation.commit_sha.clone().into(),
            observation.check_name.clone().into(),
            observation.environment_fingerprint.clone().into(),
            observation.result_schema_version.into(),
        ];
        if workspace.is_some() {
            values.push(revision_value.into());
        }
        conn.execute(format!("DELETE FROM {table} WHERE project_id=?1 AND commit_sha=?2 AND check_name=?3 AND environment_fingerprint=?4 AND result_schema_version=?5{revision_key}"), values).await?;
    }
    conn.execute(format!("INSERT INTO {table} (project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
        source_observation_id,tree_hash,input_hash,disposition,evaluated_at,{revision_column})
        SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11 WHERE EXISTS (
            SELECT 1 FROM check_result_observations WHERE id=?6 AND project_id=?1 AND check_name=?3
              AND environment_fingerprint=?4 AND result_schema_version=?5 AND input_hash=?8
              AND (?9='fresh' OR (reusable=1 AND config_source=?12)))
        ON CONFLICT DO NOTHING"), params![observation.project_id.as_str(), observation.commit_sha.as_str(), observation.check_name.as_str(),
        observation.environment_fingerprint.as_str(), observation.result_schema_version, observation.source_observation_id.as_str(),
        observation.tree_hash.as_str(), observation.input_hash.as_str(), disposition, observation.evaluated_at, revision_value,
        revision_source(&observation.governing_revision)]).await.map_err(Into::into)
}

#[allow(dead_code)]
pub fn record_cached_check_observation(
    db: Arc<LocalDb>,
    observation: CachedCheckObservationWrite,
) -> Result<HandleAttachment, ObservationWriteError> {
    observation
        .governing_revision
        .validate_for_project(&observation.project_id)
        .map_err(ObservationWriteError::Refused)?;
    let attachment = run_checkpoint_cache_db(async move {
        Ok(db
            .write(|conn| {
                let observation = observation.clone();
                Box::pin(async move {
                    let mut source = conn
                        .query(
                            "SELECT 1 FROM check_result_observations
                        WHERE id=?1 AND project_id=?2 AND check_name=?3 AND input_hash=?4
                          AND environment_fingerprint=?5 AND result_schema_version=?6
                          AND reusable=1 AND config_source=?7",
                            params![
                                observation.source_observation_id.as_str(),
                                observation.project_id.as_str(),
                                observation.check_name.as_str(),
                                observation.input_hash.as_str(),
                                observation.environment_fingerprint.as_str(),
                                observation.result_schema_version,
                                revision_source(&observation.governing_revision)
                            ],
                        )
                        .await?;
                    if source.next().await?.is_none() {
                        return Err(cairn_core_base::storage::DbError::internal(
                            "cached alias requires eligible source provenance",
                        ));
                    }
                    drop(source);
                    write_check_alias(conn, &observation, "cached").await?;
                    attach_manual_check_observation_conn(
                        conn,
                        &observation.project_id,
                        observation.manual_handle.as_deref(),
                        &observation.source_observation_id,
                        &observation.commit_sha,
                        &observation.tree_hash,
                        &observation.input_hash,
                        "cached",
                    )
                    .await
                })
            })
            .await
            .map_err(|error| {
                ObservationWriteError::from_store(
                    "Failed to record cached check observation",
                    error,
                )
            }))
    })
    .map_err(ObservationWriteError::Transient)??;
    cairn_db::admission_hint::evidence_changed();
    Ok(attachment)
}
