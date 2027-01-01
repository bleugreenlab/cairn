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
