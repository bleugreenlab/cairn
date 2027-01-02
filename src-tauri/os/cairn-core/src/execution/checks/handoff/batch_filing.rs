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
    crate::execution::checks_status::armed_merge_checks_at_head(orch, job_id, head)
        .await
        .map(|checks| checks.unrequested)
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ArmedSuites {
    pub filed: Vec<String>,
    pub stranded: Vec<String>,
}

pub fn answer_armed_suites<'a>(
    orch: &'a Orchestrator,
    job_id: &'a str,
    head: &'a str,
) -> SendFuture<'a, Result<ArmedSuites, String>> {
    Box::pin(async move {
        let context =
            crate::execution::checks::batch_context::batch_cadence_context(orch, job_id).await;
        if context.is_batch_issue {
            return Ok(ArmedSuites {
                filed: file_unrequested_batch_suites(orch, job_id, head).await?,
                stranded: Vec::new(),
            });
        }
        let unanswered = unanswered_suites(orch, job_id, head).await?;
        if unanswered.is_empty() {
            return Ok(ArmedSuites::default());
        }
        #[cfg(any(test, feature = "test-utils"))]
        testing::between_reads(orch, job_id).await;
        let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
            .await
            .map_err(|error| error.to_string())?;
        let coords = resolve_job_coords(&db, job_id)
            .await?
            .ok_or_else(|| format!("job {job_id} has no node coordinates"))?;
        let (declared, applicable) = crate::execution::checks_status::declared_and_applicable_at(
            orch, &db, job_id, &coords, head,
        )
        .await
        .ok_or_else(|| format!("the checks contract at {head} is unreadable"))?;
        let at_handoff = handoff_suites(&declared, context, applicable.as_ref());
        let (handoff, carried): (Vec<_>, Vec<_>) = unanswered
            .into_iter()
            .partition(|suite| at_handoff.contains(suite));
        let mut answered = ArmedSuites::default();
        let mut ended = Vec::new();
        for (cadence, suites) in [(HANDOFF, handoff), (CARRIED, carried)] {
            let mut owed = Vec::new();
            for suite in suites {
                match requests::newest_request_at(&db, &coords.project_id, &suite, head).await? {
                    Some(row) if row.is_open() => {}
                    Some(row) if filed_since_boot(orch, &row) => ended.push(row),
                    _ => owed.push(suite),
                }
            }
            if owed.is_empty() {
                continue;
            }
            if let Armed::Wave { filed, .. } = file_wave(
                orch,
                &db,
                &coords,
                job_id,
                head,
                &owed,
                cadence,
                Refile::Recorded,
            )
            .await?
            {
                answered
                    .filed
                    .extend(filed.into_iter().map(|request| request.suite));
            }
        }
        if !ended.is_empty() {
            // WHY: A request can be filed and pass after the first reading and before its row was
            // read. Its verdict is stored before it closes, so a reading taken now shows it.
            let unanswered = unanswered_suites(orch, job_id, head).await?;
            answered.stranded = ended
                .iter()
                .filter(|row| unanswered.contains(&row.suite))
                .map(|row| format!("`{}` ({})", row.suite, ending(row)))
                .collect();
        }
        Ok(answered)
    })
}

async fn unanswered_suites(
    orch: &Orchestrator,
    job_id: &str,
    head: &str,
) -> Result<Vec<String>, String> {
    let checks =
        crate::execution::checks_status::armed_merge_checks_at_head(orch, job_id, head).await?;
    Ok(checks
        .unrequested
        .into_iter()
        .filter(|suite| !checks.recovering.contains(suite))
        .collect())
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;
    use std::path::PathBuf;

    type Step = Pin<Box<dyn Future<Output = ()> + Send>>;
    static STEPS: LazyLock<Mutex<HashMap<(PathBuf, String), Step>>> =
        LazyLock::new(Default::default);

    pub fn run_once_between_reads(
        orch: &Orchestrator,
        job_id: &str,
        step: impl Future<Output = ()> + Send + 'static,
    ) {
        STEPS.lock().unwrap().insert(
            (orch.config_dir.clone(), job_id.to_string()),
            Box::pin(step),
        );
    }

    pub(super) async fn between_reads(orch: &Orchestrator, job_id: &str) {
        let step = STEPS
            .lock()
            .unwrap()
            .remove(&(orch.config_dir.clone(), job_id.to_string()));
        if let Some(step) = step {
            step.await;
        }
    }
}

// WHY: A restart can replace the check semantics an answer was keyed by, and can lose the lane it
// cut off long after startup recovery has filed again what it found lost. One more request for each
// boot covers both, and a request of this boot that ends unanswered has nothing left to replace it.
fn filed_since_boot(orch: &Orchestrator, row: &CheckRequestRow) -> bool {
    row.accepted_at_ms >= orch.boot_at_ms
}

fn ending(row: &CheckRequestRow) -> String {
    match CheckRequestAnswer::of_settled(row) {
        Some(CheckRequestAnswer::Complete { result })
            if result.no_verdict.is_none()
                && result.placement_unmet.is_none()
                && result.verified =>
        {
            "its recorded result does not answer this head".into()
        }
        Some(answer) => requests::verdict_words(&answer)
            .lines()
            .next()
            .unwrap_or_default()
            .to_string(),
        None => format!("its request ended {}", row.state),
    }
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

// WHY: The batch coordinator files a batch's lost lanes again and bounds how often, so only a suite
// never requested at this head is filed here.
fn file_unrequested_batch_suites<'a>(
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
