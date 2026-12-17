use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::config::project_settings::{CheckCommand, CheckWhen};
use crate::execution::inputs::{ResolvedInputs, TreeSnapshot};
use crate::execution::selection::{guaranteed_rust_compile, CheckPlan};
use cairn_core_base::jj::{GraphFileChange, JjEnv};
use cairn_core_base::storage::LocalDb;

use super::evaluator::{evaluate, CompileHoldReason, CompileMatch, Evaluation, LaneProof};
use super::store::HoldOrigin;

pub(crate) fn hold_line(record: &super::store::HoldRecord) -> Option<String> {
    let evidence = &record.evidence;
    Some(
        CompileHoldReason {
            merge_base: evidence.merge_base.clone(),
            observed_commit: evidence.observed_commit.clone(),
            observation_id: evidence.observation_id.clone(),
            observation: evidence.observation_uri.clone(),
            repair: evidence.incident_uri.clone(),
            fingerprint: serde_json::from_str(&evidence.fingerprint_json).ok()?,
        }
        .line(),
    )
}

pub(crate) fn review_compile_proofs(
    plans: &[CheckPlan],
    checks: &HashMap<String, CheckCommand>,
    inputs: &ResolvedInputs,
    changed: &[GraphFileChange],
    tree: &TreeSnapshot<'_>,
) -> HashMap<String, LaneProof> {
    plans
        .iter()
        .filter_map(|plan| {
            let check = checks.get(&plan.name)?;
            if check.when != CheckWhen::Review {
                return None;
            }
            let compile = guaranteed_rust_compile(plan, check, inputs, changed, tree)?;
            // The eligible OS constraint narrows the same platform predicate the
            // queue applies. Keeping platforms for currently offline machines is
            // intentional: a check can stand for one to reattach.
            let required = check
                .executor
                .as_ref()
                .and_then(|executor| executor.os.as_deref());
            let platforms = plan
                .verdict_platforms
                .iter()
                .filter(|platform| required.is_none_or(|os| os.eq_ignore_ascii_case(platform)))
                .map(|platform| platform.to_ascii_lowercase())
                .collect::<BTreeSet<_>>();
            (!platforms.is_empty()).then(|| (plan.name.clone(), LaneProof { platforms, compile }))
        })
        .collect()
}

#[derive(Clone)]
pub(crate) struct ReviewCompileGate {
    pub(crate) db: Arc<LocalDb>,
    pub(crate) project: String,
    pub(crate) project_key: String,
    pub(crate) jj: JjEnv,
    pub(crate) repository: PathBuf,
    pub(crate) head: String,
    pub(crate) proofs: HashMap<String, LaneProof>,
}

impl ReviewCompileGate {
    pub(crate) async fn settle(
        &self,
        job: &str,
        attempt: &str,
        name: &str,
        input_hash: &str,
        reason: CompileHoldReason,
        origin: HoldOrigin,
    ) -> Result<bool, String> {
        use super::store::{self, HoldEvidence, HoldKey};
        let now = chrono::Utc::now().timestamp_millis();
        let key = HoldKey {
            job_id: job.into(),
            attempt_id: attempt.into(),
            sealed_commit: self.head.clone(),
            check_name: name.into(),
        };
        let mut fingerprint =
            serde_json::to_value(&reason.fingerprint).map_err(|error| error.to_string())?;
        // A recheck judges the hold by the proof that admitted it.
        if let Some(proof) = self.proofs.get(name) {
            fingerprint["platforms"] =
                serde_json::to_value(&proof.platforms).map_err(|error| error.to_string())?;
            fingerprint["proof"] =
                serde_json::to_value(&proof.compile).map_err(|error| error.to_string())?;
        }
        let evidence = HoldEvidence {
            project_id: self.project.clone(),
            input_hash: input_hash.into(),
            origin,
            merge_base: reason.merge_base,
            observed_commit: reason.observed_commit,
            observation_id: reason.observation_id,
            observation_uri: reason.observation,
            incident_uri: reason.repair,
            fingerprint_json: fingerprint.to_string(),
        };
        store::settle(&self.db, key, evidence, now)
            .await
            .map_err(|error| error.to_string())
    }

    pub(crate) async fn refresh(&self) -> HashMap<String, CompileHoldReason> {
        self.evaluate(&self.proofs, CompileMatch::Admission(None))
            .await
    }

    pub(crate) async fn for_lane(&self, lane: &str) -> Option<CompileHoldReason> {
        let proof = self.proofs.get(lane)?.clone();
        self.evaluate(
            &HashMap::from([(lane.to_string(), proof)]),
            CompileMatch::Admission(None),
        )
        .await
        .remove(lane)
    }

    pub(super) async fn evaluate(
        &self,
        proofs: &HashMap<String, LaneProof>,
        mode: CompileMatch<'_>,
    ) -> HashMap<String, CompileHoldReason> {
        if proofs.is_empty() {
            return HashMap::new();
        }
        let result = async {
            let tip = default_tip(&self.db, &self.project, &self.repository).await?;
            evaluate(
                Evaluation {
                    db: &self.db,
                    project: &self.project,
                    project_key: &self.project_key,
                    jj: &self.jj,
                    repository: &self.repository,
                    head: &self.head,
                    default_tip: &tip,
                    now_ms: chrono::Utc::now().timestamp_millis(),
                },
                proofs,
                mode,
            )
            .await
        }
        .await;
        match result {
            Ok(held) => held,
            Err(error) => {
                log::debug!(
                    "review compile hold evidence unavailable for {}: {error}",
                    self.head
                );
                HashMap::new()
            }
        }
    }
}

/// A started review can be attributed only by what it actually reported.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn attribute_review_compile(
    orch: &crate::orchestrator::Orchestrator,
    db: Arc<LocalDb>,
    job: &str,
    project: &str,
    head: &str,
    attempt: &str,
    name: &str,
    input_hash: &str,
    platform: &str,
    output: &str,
    publication: Option<&str>,
) -> Option<crate::execution::checks::CheckOutcome> {
    use crate::execution::checks::{compile_failure, reported_cargo_packages, CheckOutcome};
    let raw = compile_failure(output, |path| Some(path.to_string()))?.fingerprint;
    let packages = reported_cargo_packages(output);
    let coords = crate::execution::checks_turn_end::resolve_job_coords(&db, job)
        .await
        .ok()
        .flatten()?;
    if coords.project_id != project {
        return None;
    }
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let config = orch.config_dir.clone();
    let worktree = PathBuf::from(coords.repository_path);
    let snapshot_jj = jj.clone();
    let commit = head.to_string();
    let (repository, signature) = tokio::task::spawn_blocking(move || {
        let repository =
            cairn_core_base::jj::coordinate_repository(&snapshot_jj, &config, &worktree)?;
        let entries = cairn_core_base::jj::tree_entries(&snapshot_jj, &repository, &commit)?;
        let blobs = crate::execution::inputs::TreeBlobs {
            jj: &snapshot_jj,
            repository: &repository,
        };
        let tree = TreeSnapshot::new(Some(&entries), &blobs);
        let inputs = ResolvedInputs::rust_for_tree(&tree);
        let signature = super::evaluator::normalize_fingerprint(raw, &entries, &inputs, &packages);
        Ok::<_, String>((repository, signature))
    })
    .await
    .ok()?
    .ok()?;
    let signature = signature?;
    let gate = ReviewCompileGate {
        db,
        project: project.into(),
        project_key: coords.project_key,
        jj,
        repository,
        head: head.into(),
        proofs: HashMap::from([(
            name.into(),
            LaneProof::observed(BTreeSet::from([platform.into()]), &signature.crates),
        )]),
    };
    let reason = gate
        .evaluate(&gate.proofs, CompileMatch::ObservedResult(&signature))
        .await
        .remove(name)?;
    let line = reason.line();
    match gate
        .settle(
            job,
            attempt,
            name,
            input_hash,
            reason,
            HoldOrigin::Result {
                publication: publication.map(str::to_string),
            },
        )
        .await
    {
        Ok(true) => Some(CheckOutcome::base_compile_held(name.to_string(), line)),
        Ok(false) => None,
        Err(error) => {
            log::warn!("could not settle attributed compile hold for {job}/{name}: {error}");
            None
        }
    }
}

/// Reconsider confirmed holds after evidence or branch coordinates change.
/// Every hold is attempted; an error names each read or write that failed,
/// so a caller that owes the recheck keeps owing it. A hold whose evidence no
/// longer applies (no coordinates, an ambiguous merge base) is not a failure.
pub(crate) async fn recheck_compile_holds(
    orch: &crate::orchestrator::Orchestrator,
    project: Option<&str>,
    only_job: Option<&str>,
) -> Result<(), String> {
    use super::store;
    let db = &orch.db.local;
    let held = store::held(db, project).await.map_err(|error| {
        log::warn!("could not read compile holds to recheck: {error}");
        format!("compile holds are unreadable: {error}")
    })?;
    let mut failed: Vec<String> = Vec::new();
    let mut by_job = std::collections::BTreeMap::<_, Vec<_>>::new();
    for hold in held {
        if only_job.is_none_or(|job| job == hold.key.job_id) {
            by_job
                .entry(hold.key.job_id.clone())
                .or_default()
                .push(hold);
        }
    }
    for (job, holds) in by_job {
        if matches!(
            crate::execution::checks_turn_end::turn_end_launchability(orch, &job).await,
            crate::execution::checks_turn_end::WaveLaunchability::Withdrawn(_)
        ) {
            if let Err(error) = store::retire_job(
                db,
                &job,
                "review owner is no longer active",
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            {
                failed.push(format!("retiring {job}'s holds: {error}"));
            }
            continue;
        }
        let coords = match crate::execution::checks_turn_end::resolve_job_coords(db, &job).await {
            Ok(Some(coords)) => coords,
            Ok(None) => continue,
            Err(error) => {
                failed.push(format!("{job}'s coordinates: {error}"));
                continue;
            }
        };
        let head = match crate::execution::cache::resolve_job_logical_head(orch, &job).await {
            Ok(head) => head,
            Err(error) => {
                failed.push(format!("{job}'s head: {error}"));
                continue;
            }
        };
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let read_jj = jj.clone();
        let config = orch.config_dir.clone();
        let worktree = PathBuf::from(&coords.repository_path);
        let repository = match tokio::task::spawn_blocking(move || {
            cairn_core_base::jj::coordinate_repository(&read_jj, &config, &worktree)
        })
        .await
        {
            Ok(Ok(repository)) => repository,
            Ok(Err(error)) => {
                failed.push(format!("{job}'s repository: {error}"));
                continue;
            }
            Err(error) => {
                failed.push(format!("{job}'s repository: {error}"));
                continue;
            }
        };
        let tip = match default_tip(db, &coords.project_id, &repository).await {
            Ok(tip) => tip,
            Err(error) => {
                failed.push(format!("{job}'s default tip: {error}"));
                continue;
            }
        };
        let read_jj = jj.clone();
        let read_repo = repository.clone();
        let read_head = head.clone();
        let read_tip = tip.clone();
        let bases = match tokio::task::spawn_blocking(move || {
            let jj = read_jj.pin_immutable_read(&read_repo, &[&read_head, &read_tip])?;
            cairn_core_base::jj::merge_bases(&jj, &read_repo, &read_head, &read_tip)
        })
        .await
        {
            Ok(Ok(bases)) => bases,
            Ok(Err(error)) => {
                failed.push(format!("{job}'s merge base: {error}"));
                continue;
            }
            Err(error) => {
                failed.push(format!("{job}'s merge base: {error}"));
                continue;
            }
        };
        let [base] = bases.as_slice() else {
            continue;
        };
        let gate = ReviewCompileGate {
            db: db.clone(),
            project: coords.project_id.clone(),
            project_key: coords.project_key,
            jj,
            repository,
            head: head.clone(),
            proofs: HashMap::new(),
        };
        let mut resolved = Vec::new();
        for hold in holds {
            // Re-evaluate against the original witness even at the same
            // coordinates: a newer observation may now answer the lane. The
            // lane keeps exactly the proof that admitted the hold; a hold
            // recorded without one fails open.
            let held_proof = (hold.key.sealed_commit == head && hold.evidence.merge_base == *base)
                .then(|| held_proof(&hold.evidence.fingerprint_json))
                .flatten();
            if let Some((signature, proof)) = held_proof {
                let name = &hold.key.check_name;
                let proofs = HashMap::from([(name.clone(), proof)]);
                let mode = match hold.evidence.origin {
                    HoldOrigin::Admission => CompileMatch::Admission(Some(&signature)),
                    HoldOrigin::Result { .. } => CompileMatch::ObservedResult(&signature),
                };
                let standing = gate.evaluate(&proofs, mode).await;
                if standing.contains_key(name)
                    && !default_tip_lifts_hold(&gate, base, &tip, &proofs, &signature).await
                {
                    if let Ok(repair) =
                        crate::execution::main_incidents_store::open_repair_for_observation(
                            db,
                            &coords.project_id,
                            &hold.evidence.observation_id,
                            &hold.evidence.observation_uri,
                        )
                        .await
                    {
                        if matches!(
                            store::refresh_incident(db, &hold.key, repair.as_deref()).await,
                            Ok(true)
                        ) {
                            orch.invalidate_node_check_status(&job, "compile-hold-repair-citation");
                        }
                    }
                    continue;
                }
            }
            resolved.push(hold.key);
        }
        if !resolved.is_empty() {
            match store::request_rearm(
                db,
                &resolved,
                &head,
                base,
                "review coordinates or main compile evidence changed",
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            {
                Ok(outcome) if outcome.newly_pending > 0 => log::debug!(
                    "compile-hold successor {} for {job}: {} new lane(s), coalesced={}",
                    outcome.successor.attempt_id,
                    outcome.newly_pending,
                    outcome.coalesced
                ),
                Ok(_) => {}
                Err(error) => {
                    log::warn!("could not persist compile-hold successor for {job}: {error}");
                    failed.push(format!("{job}'s successor: {error}"));
                }
            }
        }
    }
    let pending = match store::pending_rearms(db, project).await {
        Ok(pending) => pending,
        Err(error) => {
            failed.push(format!("pending successors are unreadable: {error}"));
            Vec::new()
        }
    };
    for demand in pending {
        if only_job.is_some_and(|job| job != demand.job_id) {
            continue;
        }
        if let crate::execution::checks_turn_end::WaveLaunchability::Withdrawn(withdrawal) =
            crate::execution::checks_turn_end::turn_end_launchability(orch, &demand.job_id).await
        {
            if let Err(error) = store::retire(
                db,
                &demand.lanes,
                &withdrawal.describe(),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            {
                log::warn!(
                    "could not retire compile-hold successor for {}: {error}",
                    demand.job_id
                );
                failed.push(format!("retiring {}'s successor: {error}", demand.job_id));
            }
            continue;
        }
        log::trace!(
            "arming compile-hold successor for {} at {} ({}): {}",
            demand.job_id,
            demand.successor.commit,
            demand.successor.merge_base,
            demand.reason
        );
        crate::orchestrator::lifecycle::arm_reserved_compile_recovery(
            orch,
            &demand.job_id,
            &demand.successor.attempt_id,
        );
    }
    if failed.is_empty() {
        Ok(())
    } else {
        log::warn!(
            "compile-hold recheck left work undone: {}",
            failed.join("; ")
        );
        Err(failed.join("; "))
    }
}

/// The signature a hold was settled on and the proof that admitted it.
fn held_proof(
    fingerprint_json: &str,
) -> Option<(crate::execution::checks::CompileFingerprint, LaneProof)> {
    #[derive(serde::Deserialize)]
    struct PlacementProof {
        platforms: BTreeSet<String>,
        proof: crate::execution::inputs::RustCompileProof,
    }
    let signature = serde_json::from_str(fingerprint_json).ok()?;
    let PlacementProof { platforms, proof } = serde_json::from_str(fingerprint_json).ok()?;
    Some((
        signature,
        LaneProof {
            platforms,
            compile: proof,
        },
    ))
}

// The branch may still point at the broken tree. Use the tip only to
// decide whether to reserve work; the successor carries and gates its actual tree.
pub(super) async fn default_tip_lifts_hold(
    gate: &ReviewCompileGate,
    base: &str,
    tip: &str,
    proofs: &HashMap<String, LaneProof>,
    signature: &crate::execution::checks::CompileFingerprint,
) -> bool {
    base != tip
        && matches!(
            evaluate(
                Evaluation {
                    db: &gate.db,
                    project: &gate.project,
                    project_key: &gate.project_key,
                    jj: &gate.jj,
                    repository: &gate.repository,
                    head: tip,
                    default_tip: tip,
                    now_ms: chrono::Utc::now().timestamp_millis(),
                },
                proofs,
                CompileMatch::Admission(Some(signature)),
            )
            .await,
            Ok(held) if held.is_empty()
        )
}

async fn default_tip(db: &LocalDb, project: &str, repository: &Path) -> Result<String, String> {
    let default = db
        .query_opt_text(
            "SELECT default_branch FROM projects WHERE id=?1 AND default_branch IS NOT NULL",
            (project.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or("the project has no default branch")?;
    cairn_vcs::resolve_coordinate(repository, &default)
        .await
        .map_err(|error| error.to_string())
}
