use super::aliases::{
    alias_names_an_answer, projection_holds_an_answer, result_answers_the_lane, write_check_alias,
};
use super::attachment::{
    attach_manual_check_observation_conn, HandleAttachment, ObservationWriteError,
};
use super::infra::reset_streak_sql;
use super::observation::{
    CachedCheckObservationWrite, CheckTestResultRow, FreshCheckObservationWrite,
};
use super::observation_read::observation_outcomes;
use super::rows::{revision_source, run_checkpoint_cache_db, RowFamily};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use std::sync::Arc;

// WHY: the observation number is drawn in its own transaction before the write; holding the
// project's counter row across the manifest write made concurrent lanes fail each other.
#[allow(dead_code)]
pub fn record_fresh_check_observation(
    db: Arc<LocalDb>,
    observation: FreshCheckObservationWrite,
) -> Result<HandleAttachment, ObservationWriteError> {
    observation
        .governing_revision
        .validate_for_project(&observation.project_id)
        .map_err(ObservationWriteError::Refused)?;
    if !observation.sealed_coordinate.matches(&observation) {
        return Err(ObservationWriteError::Refused(
            "check observation does not match its sealed check coordinate".to_string(),
        ));
    }
    let attachment = run_checkpoint_cache_db(async move {
        use cairn_db::storage::address_numbers::{reserve, Numbered};
        let number = match reserve(&db, Numbered::CheckObservation, &observation.project_id).await {
            Ok(number) => number,
            Err(error) => {
                return Ok(Err(ObservationWriteError::from_store(
                    "draw a check observation number",
                    error,
                )))
            }
        };
        Ok(write_fresh_check_observation(&db, observation, number).await)
    })
    .map_err(ObservationWriteError::Transient)??;
    cairn_db::admission_hint::evidence_changed();
    Ok(attachment)
}

pub(super) async fn write_fresh_check_observation(
    db: &LocalDb,
    observation: FreshCheckObservationWrite,
    number: u64,
) -> Result<HandleAttachment, ObservationWriteError> {
    let compact = compact_verdict_result(observation.target_results_json.as_deref());
    let observation = observation.claiming_only_what_its_rows_carry(compact.as_deref());
    let stored_result =
        crate::check_parsers::stored_result_json(observation.target_results_json.clone());
    let written = db
        .write(|conn| {
            let observation = observation.clone();
            let compact = compact.clone();
            let stored_result = stored_result.clone();
            Box::pin(async move {
                // WHY: the trailing provenance travels as one value to stay under Turso's positional
                // bind limit.
                let phases = observation.phases.as_ref();
                let trailing_provenance = serde_json::json!({
                    "definedByCommitSha": observation.governing_revision.in_tree_commit(),
                    "configSource": revision_source(&observation.governing_revision),
                    "configProjectId": observation.governing_revision.workspace_commit().map(|(p,_)| p),
                    "configStoreSha": observation.governing_revision.workspace_commit().map(|(_,s)| s),
                    "publicHandle": observation.public_handle,
                    "publicationId": observation.publication_id,
                    "verdictResultJson": compact,
                    "verdictPlatform": observation.verdict_platform,
                    "verdictArch": observation.verdict_arch,
                    "verdictEnvironmentHash": observation.verdict_environment_hash,
                    "selection": observation.selection,
                    "deferredCount": observation.deferred_count,
                    "phaseSetupMs": phases.map(|p| p.setup_ms),
                    "phaseCompileMs": phases.map(|p| p.compile_ms),
                    "phaseTestMs": phases.map(|p| p.test_ms),
                    "phaseDoctestMs": phases.map(|p| p.doctest_ms),
                    "phasePublishMs": phases.map(|p| p.publish_ms),
                    "phaseOrigin": phases.map(|p| p.origin.as_str()),
                    "compiledUnits": phases.and_then(|p| p.compiled_units),
                    "phasePassesJson": phases
                        .map(|p| serde_json::to_string(&p.passes).unwrap_or_else(|_| "[]".to_string())),
                    "executionWarmth": observation.execution_warmth,
                    "cellOriginKind": observation.cell_origin.as_ref().map(|o| o.kind.as_str()),
                    "cellOriginDistanceFiles": observation.cell_origin.as_ref().and_then(|o| o.distance_files),
                    "cellOriginDistanceCrates": observation.cell_origin.as_ref().and_then(|o| o.distance_crates),
                    "cellClassAgeMs": observation.cell_origin.as_ref().and_then(|o| o.class_age_ms),
                    "buildJobs": observation.build_jobs.map(|jobs| jobs.jobs),
                    "buildJobsJson": observation.build_jobs
                        .and_then(|jobs| serde_json::to_string(&jobs).ok()),
                    "failureSignature": observation.failure_signature,
                    "compileDiagnosticJson": observation.compile_diagnostic_json,
                    "placementFacts": observation.placement_facts,
                    "substrateShape": observation.substrate_shape,
                    "planAuditState": observation.plan_audit_state,
                    "planAuditNote": observation.plan_audit_note,
                    "nestedSandboxLane": observation.nested_sandbox_lane,
                    "executorProtocolVersion": observation.executor_protocol_version,
                    "checkSemanticsId": observation.check_semantics_id,
                    "number": number,
                })
                .to_string();
                let mut existing = conn
                    .query(
                        "SELECT COUNT(*) FROM check_result_observations
                         WHERE id=?1 AND project_id=?2 AND commit_sha=?3 AND tree_hash=?4
                           AND check_name=?5 AND input_hash=?6 AND environment_fingerprint=?7
                           AND exit_code=?8 AND verdict=?9 AND failure_kind IS ?10
                           AND complete=?11 AND reusable=?12 AND non_reusable_reason IS ?13
                           AND parser_version=?14 AND result_schema_version=?15 AND ran_at=?16
                           AND duration_ms=?17 AND job_id IS ?18 AND run_id IS ?19 AND cadence=?20
                           AND executor_id IS ?21 AND executor_device_id IS ?22
                           AND executor_connection_generation IS ?23 AND executor_slot_id IS ?24
                           AND executor_lease_epoch IS ?25 AND executor_started_at_unix_ms IS ?26
                           AND executor_finished_at_unix_ms IS ?27 AND runner_build_id IS ?28
                           AND toolchain_fingerprint IS ?29 AND output_tail=?30
                           AND defined_by_commit_sha IS json_extract(?31,'$.definedByCommitSha')
                           AND config_source IS json_extract(?31,'$.configSource')
                           AND config_project_id IS json_extract(?31,'$.configProjectId')
                           AND config_store_sha IS json_extract(?31,'$.configStoreSha')
                           AND public_handle IS json_extract(?31,'$.publicHandle')
                           AND publication_id IS json_extract(?31,'$.publicationId')
                           AND verdict_result_json IS json_extract(?31,'$.verdictResultJson')
                           AND verdict_platform IS json_extract(?31,'$.verdictPlatform')
                           AND verdict_arch IS json_extract(?31,'$.verdictArch')
                           AND verdict_environment_hash IS json_extract(?31,'$.verdictEnvironmentHash')
                           AND selection IS json_extract(?31,'$.selection')
                           AND deferred_count = json_extract(?31,'$.deferredCount')
                           AND phase_setup_ms IS json_extract(?31,'$.phaseSetupMs')
                           AND phase_compile_ms IS json_extract(?31,'$.phaseCompileMs')
                           AND phase_test_ms IS json_extract(?31,'$.phaseTestMs')
                           AND phase_doctest_ms IS json_extract(?31,'$.phaseDoctestMs')
                           AND phase_publish_ms IS json_extract(?31,'$.phasePublishMs')
                           AND phase_origin IS json_extract(?31,'$.phaseOrigin')
                           AND compiled_units IS json_extract(?31,'$.compiledUnits')
                           AND phase_passes_json IS json_extract(?31,'$.phasePassesJson')
                           AND execution_warmth IS json_extract(?31,'$.executionWarmth')
                           AND cell_origin_kind IS json_extract(?31,'$.cellOriginKind')
                           AND cell_origin_distance_files IS json_extract(?31,'$.cellOriginDistanceFiles')
                           AND cell_origin_distance_crates IS json_extract(?31,'$.cellOriginDistanceCrates')
                           AND cell_class_age_ms IS json_extract(?31,'$.cellClassAgeMs')
                           AND build_jobs IS json_extract(?31,'$.buildJobs')
                           AND build_jobs_json IS json_extract(?31,'$.buildJobsJson')
                           AND failure_signature IS json_extract(?31,'$.failureSignature')
                           AND compile_diagnostic_json IS json_extract(?31,'$.compileDiagnosticJson')
                           AND placement_facts IS json_extract(?31,'$.placementFacts')
                           AND substrate_shape IS json_extract(?31,'$.substrateShape')
                           AND plan_audit_state IS json_extract(?31,'$.planAuditState')
                           AND plan_audit_note IS json_extract(?31,'$.planAuditNote')
                           AND nested_sandbox_lane IS json_extract(?31,'$.nestedSandboxLane')
                           AND executor_protocol_version IS json_extract(?31,'$.executorProtocolVersion')
                           AND check_semantics_id IS json_extract(?31,'$.checkSemanticsId')",
                        params![observation.id.as_str(), observation.project_id.as_str(),
                            observation.commit_sha.as_str(), observation.tree_hash.as_str(),
                            observation.check_name.as_str(), observation.input_hash.as_str(),
                            observation.environment_fingerprint.as_str(), observation.exit_code as i64,
                            observation.verdict.as_str(), observation.failure_kind.as_deref(),
                            i64::from(observation.complete), i64::from(observation.reusable),
                            observation.non_reusable_reason.as_deref(), observation.parser_version,
                            observation.result_schema_version, observation.ran_at, observation.duration_ms,
                            observation.job_id.as_deref(), observation.run_id.as_deref(),
                            observation.cadence.as_str(), observation.executor_id.as_deref(),
                            observation.executor_device_id.as_deref(), observation.executor_connection_generation,
                            observation.executor_cell_id.as_deref(), observation.executor_lease_epoch,
                            observation.executor_started_at_unix_ms, observation.executor_finished_at_unix_ms,
                            observation.runner_build_id.as_deref(), observation.toolchain_fingerprint.as_deref(),
                            observation.output_tail.as_str(), trailing_provenance.as_str()],
                    )
                    .await?;
                let exact_existing = existing.next().await?.expect("COUNT returns a row").i64(0)? == 1;
                let mut any_existing = conn
                    .query("SELECT COUNT(*) FROM check_result_observations WHERE id=?1", params![observation.id.as_str()])
                    .await?;
                let id_exists = any_existing.next().await?.expect("COUNT returns a row").i64(0)? == 1;
                if id_exists {
                    if !exact_existing {
                        return Err(cairn_core_base::storage::DbError::internal(format!(
                            "observation id {} already exists with different immutable fields",
                            observation.id
                        )));
                    }
                    let stored: Vec<CheckTestResultRow> =
                        observation_outcomes(conn, &observation.id).await?
                            .iter().map(CheckTestResultRow::as_stored).collect();
                    let mut expected: Vec<CheckTestResultRow> = observation
                        .stored_rows().into_iter().map(CheckTestResultRow::as_stored).collect();
                    expected.sort_by(|a, b| a.test_id.cmp(&b.test_id));
                    if stored != expected {
                        return Err(cairn_core_base::storage::DbError::internal(format!(
                            "observation id {} already exists with a different test manifest",
                            observation.id
                        )));
                    }
                    return attach_manual_check_observation_conn(conn, &observation.project_id,
                        observation.manual_handle.as_deref(), &observation.id, &observation.commit_sha,
                        &observation.tree_hash, &observation.input_hash, "fresh").await;
                }

                conn.execute(
                    "INSERT INTO check_result_observations (
                        id, project_id, commit_sha, tree_hash, check_name, input_hash,
                        environment_fingerprint, exit_code, verdict, failure_kind, complete,
                        reusable, non_reusable_reason, parser_version, result_schema_version,
                        ran_at, duration_ms, job_id, run_id, cadence, executor_id,
                        executor_device_id, executor_connection_generation, executor_slot_id,
                        executor_lease_epoch, executor_started_at_unix_ms,
                        executor_finished_at_unix_ms, runner_build_id, toolchain_fingerprint,
                        output_tail, defined_by_commit_sha, public_handle, verdict_platform,
                        verdict_arch, verdict_environment_hash, selection, deferred_count,
                        phase_setup_ms, phase_compile_ms, phase_test_ms, phase_doctest_ms,
                        phase_publish_ms, phase_origin, compiled_units, phase_passes_json,
                        execution_warmth, cell_origin_kind, cell_origin_distance_files,
                        cell_origin_distance_crates, build_jobs, build_jobs_json,
                        failure_signature, compile_diagnostic_json, placement_facts, substrate_shape, verdict_result_json, publication_id,
                        plan_audit_state, plan_audit_note, nested_sandbox_lane, number,
                        cell_class_age_ms, executor_protocol_version, config_source, config_project_id, config_store_sha,
                        check_semantics_id
                    ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,
                              ?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,?29,?30,
                              json_extract(?31,'$.definedByCommitSha'),
                              json_extract(?31,'$.publicHandle'),
                              json_extract(?31,'$.verdictPlatform'),
                              json_extract(?31,'$.verdictArch'),
                              json_extract(?31,'$.verdictEnvironmentHash'),
                              json_extract(?31,'$.selection'),
                              json_extract(?31,'$.deferredCount'),
                              json_extract(?31,'$.phaseSetupMs'),
                              json_extract(?31,'$.phaseCompileMs'),
                              json_extract(?31,'$.phaseTestMs'),
                              json_extract(?31,'$.phaseDoctestMs'),
                              json_extract(?31,'$.phasePublishMs'),
                              json_extract(?31,'$.phaseOrigin'),
                              json_extract(?31,'$.compiledUnits'),
                              json_extract(?31,'$.phasePassesJson'),
                              json_extract(?31,'$.executionWarmth'),
                              json_extract(?31,'$.cellOriginKind'),
                              json_extract(?31,'$.cellOriginDistanceFiles'),
                              json_extract(?31,'$.cellOriginDistanceCrates'),
                              json_extract(?31,'$.buildJobs'),
                              json_extract(?31,'$.buildJobsJson'),
                              json_extract(?31,'$.failureSignature'),
                              json_extract(?31,'$.compileDiagnosticJson'),
                              json_extract(?31,'$.placementFacts'),
                              json_extract(?31,'$.substrateShape'),
                              json_extract(?31,'$.verdictResultJson'),
                              json_extract(?31,'$.publicationId'),
                              json_extract(?31,'$.planAuditState'),
                              json_extract(?31,'$.planAuditNote'),
                              json_extract(?31,'$.nestedSandboxLane'),
                              json_extract(?31,'$.number'),
                              json_extract(?31,'$.cellClassAgeMs'),
                              json_extract(?31,'$.executorProtocolVersion'),
                              json_extract(?31,'$.configSource'),
                              json_extract(?31,'$.configProjectId'),
                              json_extract(?31,'$.configStoreSha'),
                              json_extract(?31,'$.checkSemanticsId'))
                       ON CONFLICT(id) DO NOTHING",
                    Vec::<cairn_db::turso::Value>::from([
                        observation.id.as_str().into(), observation.project_id.as_str().into(),
                        observation.commit_sha.as_str().into(), observation.tree_hash.as_str().into(),
                        observation.check_name.as_str().into(), observation.input_hash.as_str().into(),
                        observation.environment_fingerprint.as_str().into(), (observation.exit_code as i64).into(),
                        observation.verdict.as_str().into(), observation.failure_kind.as_deref().into(),
                        i64::from(observation.complete).into(), i64::from(observation.reusable).into(),
                        observation.non_reusable_reason.as_deref().into(), observation.parser_version.into(),
                        observation.result_schema_version.into(), observation.ran_at.into(),
                        observation.duration_ms.into(), observation.job_id.as_deref().into(),
                        observation.run_id.as_deref().into(), observation.cadence.as_str().into(),
                        observation.executor_id.as_deref().into(), observation.executor_device_id.as_deref().into(),
                        observation.executor_connection_generation.into(), observation.executor_cell_id.as_deref().into(),
                        observation.executor_lease_epoch.into(), observation.executor_started_at_unix_ms.into(),
                        observation.executor_finished_at_unix_ms.into(), observation.runner_build_id.as_deref().into(),
                        observation.toolchain_fingerprint.as_deref().into(), observation.output_tail.as_str().into(),
                        trailing_provenance.as_str().into()
                    ]),
                ).await?;
                // WHY: the schema's one-outcome-per-test triggers cannot see the pass set, so this
                // write refuses a deferred test that also has a plain pass.
                let deferred: std::collections::HashSet<&str> = observation.tests.iter()
                    .filter(|test| test.status == "deferred")
                    .map(|test| test.test_id.as_str())
                    .collect();
                let mut plain_passes = Vec::new();
                for test in observation.stored_rows() {
                    if test.is_plain_pass() {
                        if deferred.contains(test.test_id.as_str()) {
                            return Err(cairn_core_base::storage::DbError::internal(format!(
                                "observation {}: a deferred test cannot also have a result row: {}",
                                observation.id, test.test_id
                            )));
                        }
                        plain_passes.push((test.test_id.clone(), test.duration_ms));
                        continue;
                    }
                    if test.status == "deferred" {
                        conn.execute(
                            "INSERT INTO check_deferred_tests (
                                observation_id, test_id, duration_ms, attempt_count
                             ) VALUES (?1,?2,?3,?4)
                             ON CONFLICT(observation_id, test_id) DO NOTHING",
                            params![observation.id.as_str(), test.test_id.as_str(),
                                test.duration_ms, test.attempt_count],
                        ).await?;
                        continue;
                    }
                    conn.execute(
                        "INSERT INTO check_test_results (
                            observation_id, test_id, status, duration_ms, attempt_count,
                            failure_excerpt, skip_reason, declaration_source, flaky,
                            started_offset_ms
                         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
                         ON CONFLICT(observation_id, test_id) DO NOTHING",
                        params![observation.id.as_str(), test.test_id.as_str(), test.status.as_str(),
                            test.duration_ms, test.attempt_count, test.failure_excerpt.as_deref(),
                            test.skip_reason.as_deref(), test.declaration_source.as_deref(),
                            i64::from(test.flaky), test.started_offset_ms],
                    ).await?;
                }
                cairn_db::storage::check_passes::record_plain_passes(
                    conn, &observation.id, &observation.project_id, &observation.check_name,
                    &plain_passes,
                ).await?;
                for finding in &observation.audit_findings {
                    conn.execute(
                        "INSERT INTO check_audit_findings (
                            observation_id, finding_id, status, rule, table_name, file,
                            statement, issue, known_shape, excerpt
                         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
                         ON CONFLICT(observation_id, finding_id) DO NOTHING",
                        params![observation.id.as_str(), finding.finding_id.as_str(),
                            finding.status.as_str(), finding.rule.as_str(),
                            finding.table_name.as_str(), finding.file.as_str(),
                            finding.statement.as_str(), finding.issue.as_deref(),
                            finding.known_shape.as_deref(), finding.excerpt.as_deref()],
                    ).await?;
                }
                let answers = result_answers_the_lane(
                    observation.verdict == "passed",
                    observation.failure_kind.as_deref(),
                    observation.target_results_json.as_deref(),
                );
                if answers || !alias_names_an_answer(conn, &observation).await? {
                let alias_inserted = write_check_alias(conn, &CachedCheckObservationWrite {
                    manual_handle: None, project_id: observation.project_id.clone(), commit_sha: observation.commit_sha.clone(),
                    governing_revision: observation.governing_revision.clone(), tree_hash: observation.tree_hash.clone(),
                    check_name: observation.check_name.clone(), input_hash: observation.input_hash.clone(),
                    environment_fingerprint: observation.environment_fingerprint.clone(), result_schema_version: observation.result_schema_version,
                    source_observation_id: observation.id.clone(), evaluated_at: observation.ran_at,
                }, "fresh").await?;
                if alias_inserted != 1 {
                    return Err(cairn_core_base::storage::DbError::internal(
                        "fresh observation could not establish its commit alias",
                    ));
                }
                }
                if answers || !projection_holds_an_answer(conn, &observation).await? {
                conn.execute(
                        "INSERT INTO check_result_cache (
                            project_id, tree_hash, input_hash, check_name, environment_fingerprint,
                            result_schema_version, source_observation_id, exit_code, passed,
                            output_tail, duration_ms, ran_at, job_id, cached, failure_kind,
                            executor_id, executor_device_id, executor_connection_generation,
                            executor_slot_id, executor_lease_epoch, executor_started_at_unix_ms,
                            executor_finished_at_unix_ms, toolchain_fingerprint,
                            defined_by_commit_sha, verdict_platform, verdict_arch, verdict_environment_hash,
                            row_family, config_source, config_project_id, config_store_sha
                         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,0,?14,
                                   ?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27, json_extract(?28,'$.configSource'), json_extract(?28,'$.configProjectId'), json_extract(?28,'$.configStoreSha'))
                         ON CONFLICT(project_id, check_name, input_hash, environment_fingerprint,
                                     result_schema_version) DO UPDATE SET
                            tree_hash=excluded.tree_hash, source_observation_id=excluded.source_observation_id,
                            source_observation_evicted=0,
                            exit_code=excluded.exit_code, passed=excluded.passed, output_tail=excluded.output_tail,
                            duration_ms=excluded.duration_ms, ran_at=excluded.ran_at, job_id=excluded.job_id,
                            cached=0, failure_kind=excluded.failure_kind, executor_id=excluded.executor_id,
                            executor_device_id=excluded.executor_device_id,
                            executor_connection_generation=excluded.executor_connection_generation,
                            executor_slot_id=excluded.executor_slot_id,
                            executor_lease_epoch=excluded.executor_lease_epoch,
                            executor_started_at_unix_ms=excluded.executor_started_at_unix_ms,
                            executor_finished_at_unix_ms=excluded.executor_finished_at_unix_ms,
                            toolchain_fingerprint=excluded.toolchain_fingerprint,
                            defined_by_commit_sha=excluded.defined_by_commit_sha,
                            config_source=excluded.config_source, config_project_id=excluded.config_project_id, config_store_sha=excluded.config_store_sha,
                            verdict_platform=excluded.verdict_platform,
                            verdict_arch=excluded.verdict_arch,
                            verdict_environment_hash=excluded.verdict_environment_hash",
                        params![observation.project_id.as_str(), observation.tree_hash.as_str(),
                            observation.input_hash.as_str(), observation.check_name.as_str(),
                            observation.environment_fingerprint.as_str(), observation.result_schema_version,
                            observation.id.as_str(), observation.exit_code as i64,
                            i64::from(observation.verdict == "passed"), observation.output_tail.as_str(),
                            observation.duration_ms, observation.ran_at, observation.job_id.as_deref(),
                            observation.failure_kind.as_deref(), observation.executor_id.as_deref(),
                            observation.executor_device_id.as_deref(), observation.executor_connection_generation,
                            observation.executor_cell_id.as_deref(), observation.executor_lease_epoch,
                            observation.executor_started_at_unix_ms, observation.executor_finished_at_unix_ms,
                            observation.toolchain_fingerprint.as_deref(),
                            observation.governing_revision.in_tree_commit(),
                            observation.verdict_platform.as_deref(), observation.verdict_arch.as_deref(),
                            observation.verdict_environment_hash.as_deref(), RowFamily::Verdict.as_str(), trailing_provenance.as_str()],
                    ).await?;
                    let target_sql = format!(
                        "UPDATE check_result_cache SET source_observation_evicted=0, target_results_json=?1
                          WHERE project_id=?2 AND check_name=?3 AND input_hash=?4
                            AND environment_fingerprint=?5 AND result_schema_version=?6
                            AND source_observation_id=?7 AND {}",
                        RowFamily::Verdict.predicate("row_family"),
                    );
                    conn.execute(
                        &target_sql,
                        params![stored_result.as_deref(), observation.project_id.as_str(),
                            observation.check_name.as_str(), observation.input_hash.as_str(),
                            observation.environment_fingerprint.as_str(), observation.result_schema_version,
                            observation.id.as_str()],
                    ).await?;
                }
                if answers && observation.cadence != "main" {
                    if let Some(job) = observation.job_id.as_deref() {
                        retire_answered_conn(
                            conn, job, &observation.commit_sha, &observation.check_name,
                            observation.ran_at, observation.publication_id.as_deref(),
                        ).await?;
                    }
                }
                let infrastructure = observation
                    .failure_kind
                    .as_deref()
                    .and_then(crate::failure::CheckFailureKind::from_stored)
                    .is_some_and(crate::failure::CheckFailureKind::is_infrastructure);
                if !infrastructure && !observation.infra_reset_scopes.is_empty() {
                    let reset_sql = reset_streak_sql(observation.infra_reset_scopes.len());
                    let mut values: Vec<cairn_db::turso::Value> = vec![
                        observation.project_id.clone().into(),
                        observation.check_name.clone().into(),
                        observation.input_hash.clone().into(),
                    ];
                    values.extend(
                        observation
                            .infra_reset_scopes
                            .iter()
                            .map(|scope| scope.clone().into()),
                    );
                    conn.execute(&reset_sql, values).await?;
                }
                attach_manual_check_observation_conn(conn, &observation.project_id,
                    observation.manual_handle.as_deref(), &observation.id, &observation.commit_sha,
                    &observation.tree_hash, &observation.input_hash, "fresh").await
            })
        }).await;
    written.map_err(|error| {
        ObservationWriteError::from_store("Failed to record fresh check observation", error)
    })
}

pub(super) fn compact_verdict_result(json: Option<&str>) -> Option<String> {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Summary {
        parser: String,
        #[serde(default)]
        complete: bool,
        #[serde(default)]
        selection: Option<String>,
        passed: usize,
        failed: usize,
        skipped: usize,
        #[serde(default)]
        deferred: usize,
        #[serde(default)]
        unverified: Option<String>,
        #[serde(default)]
        accounting: Option<serde_json::Value>,
        #[serde(default)]
        ingestion: Option<serde_json::Value>,
        #[serde(default)]
        report: Option<String>,
        #[serde(default)]
        lint_findings: Option<serde_json::Value>,
    }
    let summary: Summary = serde_json::from_str(json?).ok()?;
    let mut compact = serde_json::json!({
        "parser": summary.parser, "complete": summary.complete,
        "selection": summary.selection.unwrap_or_else(|| "unknown".into()),
        "passed": summary.passed, "failed": summary.failed,
        "skipped": summary.skipped, "deferred": summary.deferred,
        "unverified": summary.unverified, "failures": [],
    });
    if let Some(accounting) = summary.accounting {
        compact["accounting"] = accounting;
        compact["ingestion"] = summary.ingestion.unwrap_or(serde_json::Value::Null);
        compact["report"] = summary
            .report
            .as_deref()
            .and_then(|report| report.lines().next().map(str::to_string))
            .map_or(serde_json::Value::Null, serde_json::Value::String);
    } else if let Some(ingestion) = summary.ingestion {
        compact["ingestion"] = ingestion;
    }
    if let Some(findings) = summary.lint_findings.filter(|findings| !findings.is_null()) {
        compact["lintFindings"] = findings;
    }
    if let Some(report) = summary.report.as_deref() {
        if let Some(notice) = report
            .lines()
            .find(|line| line.starts_with("Check result transfer: "))
        {
            compact["report"] = notice.into();
        }
    }
    Some(compact.to_string())
}

#[cfg(test)]
pub fn compact_verdict_result_for_test(json: &str) -> Option<String> {
    compact_verdict_result(Some(json))
}

pub async fn retire_answered_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job: &str,
    head: &str,
    lane: &str,
    ran_at: i64,
    publication: Option<&str>,
) -> DbResult<()> {
    conn.execute(
        "UPDATE check_compile_holds
         SET state='retired',retire_reason='fresh verdict recorded',updated_at_ms=MAX(updated_at_ms,?4)
         WHERE job_id=?1 AND check_name=?3 AND held_at_ms<=?4
           AND (source_publication_id IS NULL OR source_publication_id IS NOT ?5)
           AND ((state='held' AND sealed_commit=?2)
             OR (state='rearm_pending' AND successor_commit=?2))",
        params![job, head, lane, ran_at, publication],
    )
    .await?;
    Ok(())
}
