use super::*;

#[cfg(any(test, feature = "test-utils"))]
pub(super) type ObservationInsertPause = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

#[cfg(any(test, feature = "test-utils"))]
pub(super) static OBSERVATION_INSERT_PAUSES: std::sync::LazyLock<
    std::sync::Mutex<HashMap<String, ObservationInsertPause>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn pause_next_observation_insert(
    id: String,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (reached, wait) = tokio::sync::oneshot::channel();
    let (resume, paused) = tokio::sync::oneshot::channel();
    assert!(OBSERVATION_INSERT_PAUSES
        .lock()
        .unwrap()
        .insert(id, (reached, paused))
        .is_none());
    (wait, resume)
}

#[derive(Clone, Copy)]
pub(super) enum ObservationReplay<'a> {
    Sealed,
    Physical { write_handle: Option<&'a str> },
}

pub(super) async fn recorded_observation(
    db: &LocalDb,
    observation: &crate::cache::FreshCheckObservationWrite,
    replay: ObservationReplay<'_>,
) -> Result<Option<cairn_domain::RecordedCheckObservation>, crate::cache::ObservationWriteError> {
    let read = |row: &cairn_db::turso::Row| {
        Ok(cairn_domain::RecordedCheckObservation {
            id: row.text(0)?,
            number: u64::try_from(row.i64(1)?).unwrap_or_default(),
            ran_at: row.i64(2)?,
            environment_fingerprint: row.text(3)?,
            executor_id: row.opt_text(4)?,
            reusable: row.i64(5)? != 0,
        })
    };
    match replay {
        ObservationReplay::Sealed => {
            let (source, commit, project, store) = match &observation.governing_revision {
                ConfigRevision::InTreeCommit(sha) => ("in_tree", Some(sha.as_str()), None, None),
                ConfigRevision::WorkspaceCommit { project_id, sha } => {
                    ("workspace", None, Some(project_id.as_str()), Some(sha.as_str()))
                }
                ConfigRevision::InTreeCheckout => {
                    unreachable!("a Live checkout cannot govern a sealed observation")
                }
            };
            db.query_opt(
                "SELECT id, number, ran_at, environment_fingerprint, executor_id, reusable
                 FROM check_result_observations
                 WHERE id=?1 AND project_id=?2 AND check_name=?3 AND input_hash=?4
                   AND commit_sha=?5 AND tree_hash=?6 AND config_source=?7
                   AND defined_by_commit_sha IS ?8 AND config_project_id IS ?9 AND config_store_sha IS ?10",
                cairn_db::turso::params![
                    observation.id.as_str(), observation.project_id.as_str(),
                    observation.check_name.as_str(), observation.input_hash.as_str(),
                    observation.commit_sha.as_str(), observation.tree_hash.as_str(),
                    source, commit, project, store,
                ],
                read,
            )
            .await
        }
        ObservationReplay::Physical { write_handle } => {
            // WHY: a finalized fixer can publish at its post-fix coordinate, not the grant's coordinate.
            db.query_opt(
                "SELECT o.id, o.number, o.ran_at, o.environment_fingerprint, o.executor_id, o.reusable
                 FROM check_result_observations o
                 WHERE o.id=?1 AND o.project_id=?2 AND o.check_name=?3
                   AND o.executor_id=?5 AND o.executor_slot_id=?6 AND o.executor_lease_epoch=?7
                   AND o.exit_code=?8 AND o.verdict=?9
                   AND (o.input_hash=?4 OR EXISTS (
                       SELECT 1 FROM check_requests r
                       WHERE r.id=?10 AND r.project_id=o.project_id AND r.suite=o.check_name
                         AND r.consumer='write' AND r.observation_id=o.id AND r.commit_sha=o.commit_sha
                         AND r.tree_hash=o.tree_hash AND r.input_hash=o.input_hash
                   ))",
                cairn_db::turso::params![
                    observation.id.as_str(),
                    observation.project_id.as_str(),
                    observation.check_name.as_str(),
                    observation.input_hash.as_str(),
                    observation.executor_id.as_deref(),
                    observation.executor_cell_id.as_deref(),
                    observation.executor_lease_epoch,
                    i64::from(observation.exit_code),
                    observation.verdict.as_str(),
                    write_handle,
                ],
                read,
            )
            .await
        }
    }
    .map_err(|error| {
        crate::cache::ObservationWriteError::from_store("read the stored observation", error)
    })
}

pub(super) fn warn_unattached(observation_id: &str, attachment: &crate::cache::HandleAttachment) {
    if let crate::cache::HandleAttachment::Unavailable { handle, reason } = attachment {
        log::warn!(
            "check observation {observation_id} is recorded without its request handle {handle}: {reason}"
        );
    }
}

#[doc(hidden)]
pub fn needs_execution(
    db: Arc<LocalDb>,
    project_id: &str,
    governing_revision: &ConfigRevision,
    plan: &CheckPlan,
    input_hash: &str,
    effective_env: &[(String, String)],
) -> bool {
    if !plan.allows_key_reuse() {
        return true;
    }
    get_reusable_check_result(
        db,
        ReusableCheckLookup {
            project_id,
            governing_revision,
            check_name: &plan.name,
            input_hash,
            verdict_platforms: &plan.verdict_platforms,
            executor_ids: plan.verdict_executor_ids.as_deref(),
            check_semantics_id: cairn_checkenv::check_semantics_identity(),
            verdict_environment_hash: &effective_verdict_environment_hash(plan, effective_env),
            result_schema_version: crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        },
    )
    .ok()
    .flatten()
    .is_none()
}

#[doc(hidden)]
pub fn check_environment_fingerprint(variable_names: impl IntoIterator<Item = String>) -> String {
    cairn_checkenv::local_fingerprint(variable_names)
}

#[doc(hidden)]
pub fn plan_environment_fingerprint(plan: &CheckPlan) -> String {
    check_environment_fingerprint(plan.verdict_environment_names.clone())
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn fresh_observation_write(
    project_id: &str,
    sealed_coordinate: &crate::cache::SealedCheckCoordinate,
    plan: &CheckPlan,
    job_id: &str,
    producer: &CheckProducer,
    exit_code: i32,
    failure_kind: Option<CheckFailureKind>,
    duration_ms: i64,
    output_tail: &str,
    observed_on: ObservedOn<'_>,
    parsed: Option<&ParsedCheckResult>,
    reuse: CheckReuseDecision,
    infra_reset_scopes: Vec<String>,
) -> FreshCheckObservationWrite {
    let provenance = observed_on.attestation();
    let coordinator_ran = observed_on.is_coordinator();
    let plan_audit = parsed.and_then(|result| result.plan_audit.as_ref());
    let tests = parsed
        .map(|result| result.tests.iter().map(CheckTestResultRow::from).collect())
        .unwrap_or_default();
    let remote_environment_unknown = provenance.is_some_and(|meta| {
        meta.executor_id != cairn_config::fleet::COLOCATED_EXECUTOR_ID
            && meta.environment_fingerprint.is_empty()
    });
    let reuse = if let Some(reason) = &plan.reuse_refusal {
        CheckReuseDecision {
            reusable: false,
            reason: Some(reason.clone()),
        }
    } else if !plan.workspace_inputs_reusable {
        CheckReuseDecision {
            reusable: false,
            reason: Some("Workspace population reads mutable checkout inputs".into()),
        }
    } else if remote_environment_unknown {
        CheckReuseDecision {
            reusable: false,
            reason: Some(
                "selected executor did not report a complete verdict environment identity"
                    .to_string(),
            ),
        }
    } else {
        reuse
    };
    let environment_fingerprint = provenance
        .filter(|meta| !meta.environment_fingerprint.is_empty())
        .map(|meta| meta.environment_fingerprint.clone())
        .unwrap_or_else(|| {
            if coordinator_ran {
                plan_environment_fingerprint(plan)
            } else {
                String::new()
            }
        });
    let (verdict_platform, verdict_arch) = observed_on.verdict_platform(&plan.verdict_platforms);
    let toolchain_fingerprint = observed_on.toolchain_fingerprint();
    let declared_environment = provenance
        .and_then(|meta| meta.verdict_environment_hash.clone())
        .or_else(|| {
            coordinator_ran.then(|| {
                cairn_checkenv::verdict_environment_hash(
                    plan.verdict_environment_names.clone(),
                    |name| std::env::var(name).ok(),
                )
            })
        });
    FreshCheckObservationWrite {
        manual_handle: producer.request_id.clone(),
        publication_id: None,
        sealed_coordinate: sealed_coordinate.clone(),
        id: uuid::Uuid::new_v4().to_string(),
        public_handle: uuid::Uuid::new_v4().simple().to_string()[..24].to_string(),
        project_id: project_id.to_string(),
        commit_sha: sealed_coordinate.evaluated_commit().to_string(),
        governing_revision: sealed_coordinate.governing_revision().clone(),
        tree_hash: sealed_coordinate.tree_hash().to_string(),
        check_name: plan.name.clone(),
        input_hash: sealed_coordinate.input_hash().to_string(),
        environment_fingerprint,
        verdict_platform,
        verdict_arch,
        verdict_environment_hash: observed_verdict_environment_hash(
            plan,
            declared_environment,
            toolchain_fingerprint.as_deref(),
        ),
        exit_code,
        verdict: if exit_code == 0 { "passed" } else { "failed" }.to_string(),
        failure_kind: failure_kind.map(|kind| kind.as_str().to_string()),
        complete: parsed
            .map(|result| {
                if is_lint_parser(&result.parser) {
                    result.complete
                } else {
                    !result.is_test_runner() || result.complete
                }
            })
            .unwrap_or_else(|| !crate::check_parsers::is_test_runner_command(&plan.command)),
        reusable: reuse.reusable,
        non_reusable_reason: reuse.reason,
        parser_version: crate::check_identity::CHECK_PARSER_VERSION as i64,
        result_schema_version: crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        ran_at: chrono::Utc::now().timestamp_millis(),
        duration_ms,
        job_id: Some(job_id.to_string()),
        run_id: producer.request_id.clone(),
        cadence: producer.consumer.cadence().to_string(),
        executor_id: observed_on.executor_id(),
        executor_device_id: provenance.map(|meta| meta.executor_device_id.clone()),
        executor_connection_generation: observed_on.connection_generation(),
        executor_cell_id: provenance.map(|meta| meta.cell_id.clone()),
        executor_lease_epoch: provenance.map(|meta| meta.cell_epoch as i64),
        executor_started_at_unix_ms: provenance.map(|meta| meta.started_at_unix_ms as i64),
        executor_finished_at_unix_ms: provenance.map(|meta| meta.finished_at_unix_ms as i64),
        runner_build_id: Some(cairn_checkenv::implementation_identity().to_string()),
        check_semantics_id: Some(cairn_checkenv::check_semantics_identity().to_string()),
        toolchain_fingerprint,
        output_tail: output_tail.to_string(),
        target_results_json: parsed.and_then(|result| serde_json::to_string(result).ok()),
        selection: if plan.scope == CheckScope::Partial {
            Some("partial".to_string())
        } else {
            parsed.map(|result| result.selection.clone())
        },
        deferred_count: parsed.map(|result| result.deferred as i64).unwrap_or(0),
        plan_audit_state: plan_audit.map(|audit| audit.state.clone()),
        plan_audit_note: plan_audit.and_then(|audit| audit.note.clone()),
        audit_findings: plan_audit
            .map(|audit| {
                audit
                    .rows
                    .iter()
                    .map(|row| crate::cache::CheckAuditFindingRow {
                        finding_id: row.id.clone(),
                        status: row.status.clone(),
                        rule: row.rule.clone(),
                        table_name: row.table.clone(),
                        file: row.file.clone(),
                        statement: row.statement.clone(),
                        issue: row.issue.clone(),
                        known_shape: row.known_shape.clone(),
                        excerpt: row.excerpt.clone(),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        phases: parsed.and_then(|result| result.phases.clone()),
        execution_warmth: provenance
            .and_then(|meta| meta.warmth)
            .map(|warmth| warmth.as_str().to_string()),
        cell_origin: provenance
            .and_then(|meta| meta.cell_origin.as_ref())
            .map(crate::cache::ObservedCellOrigin::from_executor),
        build_jobs: provenance
            .and_then(|meta| meta.allocation.as_ref())
            .and_then(|allocation| allocation.build_jobs),
        tests,
        infra_reset_scopes,
        compile_diagnostic_json: None,
        failure_signature: None,
        placement_facts: None,
        substrate_shape: None,
        nested_sandbox_lane: nested_sandbox_lane(provenance),
        executor_protocol_version: provenance
            .and_then(|meta| meta.executor_protocol_version)
            .map(i64::from),
    }
}
