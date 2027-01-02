use super::*;

#[doc(hidden)]
pub async fn submit_turn_end_check_with_compile_gate(
    orch: &Orchestrator,
    request: PlannedCheckRequest,
    gate: &crate::execution::checks_base_compile::ReviewCompileGate,
    project_caches: Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>,
) -> Result<Option<CheckOutcome>, String> {
    debug_assert_eq!(request.producer.consumer, CheckConsumer::TurnEnd);
    if unknown_executor_name_warning(&orch.fleet, request.item.executor.as_ref()).is_some() {
        let mut batch = request.into_batch(MutationPolicy::PureVerdict);
        batch.project_caches = project_caches;
        submit_admitted_check_batch(orch, batch).await?;
        return Ok(None);
    }
    let name = &request.item.name;
    let mut gate = gate.clone();
    if let Some(proof) = gate.proofs.get_mut(name) {
        proof.platforms = request
            .item
            .verdict_platforms
            .iter()
            .filter(|platform| {
                orch.fleet
                    .unplaceable_reason(
                        request.item.executor.as_ref(),
                        std::slice::from_ref(*platform),
                        &cairn_checks::run::wire::item_cross_verdict_targets(&request.item),
                    )
                    .is_none()
            })
            .map(|os| os.to_ascii_lowercase())
            .collect();
    }
    if let Some(reason) = gate.for_lane(name).await {
        let line = reason.line();
        if gate
            .settle(
                &request.requesting_job_id,
                &request.producer.consumer_ref,
                name,
                &request.item.input_hash,
                reason,
                crate::execution::checks_base_compile::store::HoldOrigin::Admission,
            )
            .await?
        {
            return Ok(Some(CheckOutcome::base_compile_held(name.clone(), line)));
        }
    }
    let _registration = orch.parked_review_lanes.register(
        gate,
        crate::execution::checks_base_compile::review::ParkedOwner::Wave {
            job: request.requesting_job_id.clone(),
            attempt: request.producer.consumer_ref.clone(),
        },
        name.clone(),
        request.item.input_hash.clone(),
    );
    let mut batch = request.into_batch(MutationPolicy::PureVerdict);
    batch.project_caches = project_caches;
    submit_admitted_check_batch(orch, batch).await?;
    Ok(None)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchAdvance {
    Commit,
    MergePreserved,
    BaseReplay {
        comparison: crate::orchestrator::base_advance::ReplayComparison,
    },
}

impl BranchAdvance {
    pub(crate) fn supersedes_review(&self) -> bool {
        matches!(
            self,
            Self::Commit
                | Self::BaseReplay {
                    comparison: crate::orchestrator::base_advance::ReplayComparison::Changed { .. }
                        | crate::orchestrator::base_advance::ReplayComparison::RegenerableOnly
                }
        )
    }

    #[doc(hidden)]
    pub fn describe(&self) -> String {
        match self {
            Self::Commit => "commit: branch advanced".to_string(),
            Self::MergePreserved => {
                "replay: merge mode, own patch kept by construction".to_string()
            }
            Self::BaseReplay { comparison } => comparison.describe(),
        }
    }
}

pub async fn cancel_stale_review_on_branch_advance(
    orch: &Orchestrator,
    job_id: &str,
    advance: BranchAdvance,
) {
    cancel_stale_review_on_branch_advance_except(orch, job_id, advance, None).await;
}

pub(crate) async fn cancel_stale_review_on_branch_advance_except(
    orch: &Orchestrator,
    job_id: &str,
    advance: BranchAdvance,
    except: Option<&str>,
) {
    let jobs = match cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
        Ok(db) => jobs_sharing_branch(&db, job_id).await,
        Err(error) => {
            log::error!("review branch owners for job {job_id} could not be read: {error}");
            vec![job_id.to_string()]
        }
    };
    // WHY: Signal all captured waves before awaiting a write; a wave released during the write already owes a successor.
    let waves: Vec<_> = jobs
        .iter()
        .cloned()
        .filter_map(|stale| {
            if except == Some(stale.as_str()) {
                return None;
            }
            let wave = orch.turn_end_wave_handle(&stale)?;
            if advance.supersedes_review() {
                wave.cancel(crate::orchestrator::TurnEndCancelReason::BranchAdvanced);
            }
            Some((stale, wave))
        })
        .collect();
    if advance.supersedes_review() {
        for stale in &jobs {
            match (
                cairn_core_base::routing::owning_db_for_job(&orch.db, stale).await,
                crate::execution::cache::resolve_job_logical_head(orch, stale).await,
            ) {
                (Ok(db), Ok(head)) => {
                    super::requests::cancel_pin_bump_requests(
                        orch,
                        &db,
                        stale,
                        &head,
                        true,
                        "branch advanced",
                    )
                    .await;
                    off_frame(|| {
                        super::requests::withdraw_superseded_own_head_requests(orch, &db, stale)
                    })
                    .await;
                }
                (db, head) => log::warn!(
                    "could not locate superseded check requests for {stale}: {:?}, {:?}",
                    db.err(),
                    head.err(),
                ),
            }
        }
    }
    for (stale, wave) in waves {
        let recorded = match cairn_core_base::routing::owning_db_for_job(&orch.db, &stale).await {
            Ok(db) => {
                crate::execution::checks_turn_end::record_branch_advance(
                    &db,
                    &stale,
                    wave.attempt_id(),
                    &advance,
                )
                .await
            }
            Err(error) => Err(error.to_string()),
        };
        if let Err(error) = recorded {
            log::error!(
                "review branch-advance evidence for job {} attempt {} could not be recorded: {error}",
                stale,
                wave.attempt_id()
            );
        }
        orch.invalidate_node_check_status(&stale, "branch-advance-evidence");
        log::info!(
            "review wave for job {}: {} — {}",
            &stale[..stale.len().min(8)],
            if advance.supersedes_review() {
                "superseded"
            } else {
                "kept"
            },
            advance.describe()
        );
    }
}

pub(crate) async fn jobs_sharing_branch(db: &LocalDb, job_id: &str) -> Vec<String> {
    let owner = job_id.to_string();
    let siblings = db
        .read(|conn| {
            let owner = owner.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id FROM jobs
                         WHERE branch IS NOT NULL
                           AND branch <> ''
                           AND branch = (SELECT branch FROM jobs WHERE id = ?1)
                           AND project_id = (SELECT project_id FROM jobs WHERE id = ?1)",
                        (owner.as_str(),),
                    )
                    .await?;
                let mut ids = Vec::new();
                while let Some(row) = rows.next().await? {
                    ids.push(row.text(0)?);
                }
                Ok(ids)
            })
        })
        .await
        .unwrap_or_default();
    let mut jobs = vec![job_id.to_string()];
    jobs.extend(siblings.into_iter().filter(|id| id != job_id));
    jobs
}
