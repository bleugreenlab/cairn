use super::*;

pub async fn declares_batch_suites(
    orch: &Orchestrator,
    job_id: &str,
    head: &str,
) -> Result<bool, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let coords = resolve_job_coords(&db, job_id)
        .await?
        .ok_or_else(|| format!("job {job_id} has no node coordinates"))?;
    let (checks, _) = crate::execution::checks_status::declared_and_applicable_at(
        orch, &db, job_id, &coords, head,
    )
    .await
    .ok_or_else(|| format!("the checks contract at {head} is unreadable"))?;
    Ok(checks.values().any(|check| check.when == CheckWhen::Batch))
}

pub async fn member_batch_suites(
    orch: &Orchestrator,
    job_id: &str,
    head: &str,
) -> Result<Vec<String>, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let coords = resolve_job_coords(&db, job_id)
        .await?
        .ok_or_else(|| format!("job {job_id} has no node coordinates"))?;
    let (checks, applicable) = crate::execution::checks_status::declared_and_applicable_at(
        orch, &db, job_id, &coords, head,
    )
    .await
    .ok_or_else(|| format!("the checks contract at {head} is unreadable"))?;
    let in_a_batch = BatchCadenceContext {
        batched_merge_enabled: true,
        is_batch_issue: true,
    };
    Ok(batch_suites(&checks, in_a_batch, applicable.as_ref()))
}

pub async fn missing_lanes(
    orch: &Orchestrator,
    job_id: &str,
    head: &str,
) -> Result<Vec<String>, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let coords = resolve_job_coords(&db, job_id)
        .await?
        .ok_or_else(|| format!("job {job_id} has no node coordinates"))?;
    let checks =
        crate::execution::checks_status::armed_merge_checks_at_head(orch, job_id, head).await?;
    let open = requests::open_requests_answering(&db, &coords.project_id, job_id, head).await?;
    Ok(checks
        .unverified
        .into_iter()
        .filter(|suite| open.iter().all(|row| row.suite != *suite))
        .collect())
}

// WHY: write and review lanes are filed by an agent's commits and turns, and a batch has neither
// until its remediation starts, so its merge would wait on them for ever.
pub fn file_missing_lanes<'a>(
    orch: &'a Orchestrator,
    job_id: &'a str,
    head: &'a str,
) -> SendFuture<'a, Result<Vec<String>, String>> {
    Box::pin(async move {
        let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
            .await
            .map_err(|error| error.to_string())?;
        let coords = resolve_job_coords(&db, job_id)
            .await?
            .ok_or_else(|| format!("job {job_id} has no node coordinates"))?;
        let mut filed: Vec<String> = match arm_at_submission(orch, job_id, head).await? {
            Armed::Wave { filed, owed, .. } => filed
                .into_iter()
                .chain(owed)
                .map(|request| request.suite)
                .collect(),
            Armed::NotShipping | Armed::Batched | Armed::NoHead(_) => Vec::new(),
        };
        let missing = missing_lanes(orch, job_id, head).await?;
        if !missing.is_empty() {
            if let Armed::Wave { filed: more, .. } = file_wave(
                orch,
                &db,
                &coords,
                job_id,
                head,
                &missing,
                CARRIED,
                Refile::Recorded,
            )
            .await?
            {
                filed.extend(more.into_iter().map(|request| request.suite));
            }
        }
        Ok(filed)
    })
}

// WHY: a handoff leaves batch suites to the batch, and arming, or turning batching off, can later
// make the pull request land by itself. Only a suite never requested at this head is filed, so a
// lost or cancelled request is not repeated each time a waiting merge is judged.
pub fn file_unrequested_batch_suites<'a>(
    orch: &'a Orchestrator,
    job_id: &'a str,
    head: &'a str,
) -> SendFuture<'a, Result<Vec<String>, String>> {
    Box::pin(async move {
        let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
            .await
            .map_err(|error| error.to_string())?;
        if !job_ships_a_pr(&db, job_id).await? {
            return Ok(Vec::new());
        }
        let coords = resolve_job_coords(&db, job_id)
            .await?
            .ok_or_else(|| format!("job {job_id} has no node coordinates"))?;
        let (checks, applicable) = crate::execution::checks_status::declared_and_applicable_at(
            orch, &db, job_id, &coords, head,
        )
        .await
        .ok_or_else(|| format!("the checks contract at {head} is unreadable"))?;
        if checks.values().all(|check| check.when != CheckWhen::Batch) {
            return Ok(Vec::new());
        }
        let context =
            crate::execution::checks::batch_context::batch_cadence_context(orch, job_id).await;
        let carries = Carries::read(&db, &coords, head).await?;
        let mut filed = Vec::new();
        for (cadence, mut suites) in [
            (
                HANDOFF,
                handoff_suites(&checks, context, applicable.as_ref()),
            ),
            (BATCH, batch_suites(&checks, context, applicable.as_ref())),
        ] {
            suites.retain(|suite| checks[suite].when == CheckWhen::Batch);
            if suites.is_empty() {
                continue;
            }
            let earlier = requests::requests_of_cadence(&db, job_id, cadence, 200).await?;
            suites.retain(|suite| {
                !earlier.iter().any(|row| {
                    let at = row.commit_sha.as_deref().or(row.revision_spec.as_deref());
                    row.suite == *suite
                        && (row.is_open()
                            || at.is_some_and(|at| {
                                at == head || (cadence == BATCH && carries.unchanged.contains(at))
                            }))
                })
            });
            if suites.is_empty() {
                continue;
            }
            file_wave(
                orch,
                &db,
                &coords,
                job_id,
                head,
                &suites,
                cadence,
                Refile::Open,
            )
            .await?;
            filed.extend(suites);
        }
        Ok(filed)
    })
}
