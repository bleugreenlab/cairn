use cairn_core_base::merge_requests::landing_journal::short;
use cairn_core_base::merge_requests::submission::{
    submit_published_head_conn, Provenance, PublishedHead, SubmitOutcome,
};
use cairn_db::storage::pr_submissions::{self, Submission, Submit};
use cairn_db::storage::RowExt;

// WHY: Use the sync's own artifact and head, not a later read that could pair its prose with a
// concurrent write's head.
pub async fn submit_after_publish(
    orch: &crate::orchestrator::Orchestrator,
    db: &cairn_db::storage::LocalDb,
    job_id: &str,
    synced_artifact_id: &str,
    published: PublishedHead,
) -> SubmitOutcome {
    match pr_submissions::job_is_gated(db, job_id).await {
        Ok(true) => {}
        Ok(false) => return SubmitOutcome::NotGated,
        Err(error) => return SubmitOutcome::Unrecorded(error.to_string()),
    }
    let head = match published {
        PublishedHead::Origin(head) => Ok(head),
        PublishedHead::Local => crate::artifacts::resolve_written_at_commit(orch, db, job_id).await,
    };
    let head = match head {
        Ok(Some(head)) => head,
        Ok(None) => {
            return SubmitOutcome::Unrecorded("the published head could not be read back".into())
        }
        Err(error) => return SubmitOutcome::Unrecorded(error),
    };
    let job = job_id.to_string();
    let provenance = Provenance {
        synced_artifact_id: Some(synced_artifact_id.to_string()),
        ..Default::default()
    };
    let (outcome, reviewer) = db
        .write(move |conn| {
            let (job, head, provenance) = (job.clone(), head.clone(), provenance.clone());
            Box::pin(async move {
                let outcome = submit_published_head_conn(
                    conn,
                    &job,
                    &head,
                    &provenance,
                    chrono::Utc::now().timestamp_millis(),
                )
                .await?;
                use crate::execution::review_rounds::{request_revision_conn, Revision};
                let revision = match &outcome {
                    SubmitOutcome::Submitted(Submit::Recorded(_)) => Revision::Head(&head),
                    SubmitOutcome::Submitted(Submit::Unchanged(_)) => {
                        Revision::ResubmittedHead(&head)
                    }
                    _ => return Ok((outcome, None)),
                };
                let owner_wrote_revision = {
                    let mut rows = conn
                        .query(
                            "SELECT 1 FROM artifacts
                              WHERE id = ?1 AND written_by_job_id = ?2 AND version > 1",
                            (provenance.synced_artifact_id.as_deref(), job.as_str()),
                        )
                        .await?;
                    rows.next().await?.is_some()
                };
                if !owner_wrote_revision {
                    return Ok((outcome, None));
                }
                let reviewer = request_revision_conn(conn, &job, revision).await?;
                let outcome = match outcome {
                    SubmitOutcome::Submitted(Submit::Unchanged(submission))
                        if reviewer.is_some() =>
                    {
                        SubmitOutcome::ResubmittedForReview(submission)
                    }
                    outcome => outcome,
                };
                Ok((outcome, reviewer))
            })
        })
        .await
        .unwrap_or_else(|error| (SubmitOutcome::Unrecorded(error.to_string()), None));
    crate::execution::review_rounds::notify_revision(orch, reviewer);
    if let Some(submission) = outcome.recorded() {
        after_recorded(orch, submission).await;
    }
    outcome
}

pub(crate) async fn carry(
    orch: &crate::orchestrator::Orchestrator,
    db: &cairn_db::storage::LocalDb,
    job_id: &str,
    head_before: &str,
    head_after: &str,
    base_commit: &str,
    published: bool,
) {
    if head_before == head_after {
        return;
    }
    let (job, before, after, base) = (
        job_id.to_string(),
        head_before.to_string(),
        head_after.to_string(),
        base_commit.to_string(),
    );
    let outcome = db
        .write(move |conn| {
            let (job, before, after, base) =
                (job.clone(), before.clone(), after.clone(), base.clone());
            Box::pin(async move {
                let Some(current) = pr_submissions::current_for_job_conn(conn, &job).await? else {
                    return Ok(None);
                };
                if current.head.head_oid != before {
                    return Ok(None);
                }
                if !published {
                    let mut rows = conn
                        .query(
                            "SELECT is_local FROM merge_requests WHERE id = ?1",
                            (current.head.merge_request_id.as_str(),),
                        )
                        .await?;
                    let local = match rows.next().await? {
                        Some(row) => row.opt_i64(0)?.unwrap_or(0) != 0,
                        None => false,
                    };
                    if !local {
                        return Ok(None);
                    }
                }
                submit_published_head_conn(
                    conn,
                    &job,
                    &after,
                    &Provenance {
                        carried_from: Some(current.head.submission_id.clone()),
                        base_oid: Some(base),
                        ..Default::default()
                    },
                    chrono::Utc::now().timestamp_millis(),
                )
                .await
                .map(Some)
            })
        })
        .await;
    match outcome {
        Ok(Some(outcome)) => {
            if let Some(submission) = outcome.recorded() {
                after_recorded(orch, submission).await;
            }
        }
        Ok(None) => {}
        Err(error) => log::warn!("carried submission for job {job_id}: {error}"),
    }
}

const AUTOMATIC_COMMIT_WALK: usize = 32;

#[allow(clippy::too_many_arguments)]
pub(crate) async fn follow_automatic_commits(
    orch: &crate::orchestrator::Orchestrator,
    db: &cairn_db::storage::LocalDb,
    project_id: &str,
    job_id: &str,
    store: &std::path::Path,
    branch: &str,
    head: &str,
    published: bool,
) -> Result<(), String> {
    let Some(current) = pr_submissions::current_for_job(db, job_id)
        .await
        .map_err(|error| format!("read the current submission of `{branch}`: {error}"))?
    else {
        return Ok(());
    };
    let submitted = current.head.head_oid.as_str();
    if submitted == head {
        return Ok(());
    }
    if let Some(base) =
        base_of_automatic_commits(db, project_id, store, branch, submitted, head).await?
    {
        carry(orch, db, job_id, submitted, head, &base, published).await;
    }
    Ok(())
}

// WHY: Any commit that is neither an accepted base carry nor a recorded regeneration ends the
// walk, so a head holding work its author has not submitted is never submitted for them.
async fn base_of_automatic_commits(
    db: &cairn_db::storage::LocalDb,
    project_id: &str,
    store: &std::path::Path,
    branch: &str,
    submitted: &str,
    head: &str,
) -> Result<Option<String>, String> {
    let mut cursor = head.to_string();
    let mut base = None;
    for _ in 0..AUTOMATIC_COMMIT_WALK {
        if cursor == submitted {
            return Ok(base);
        }
        let carried = db
            .query_opt(
                "SELECT head_before, base_commit FROM branch_advance_acceptances
                  WHERE head_after = ?1 AND project_id = ?2 AND branch = ?3
                    AND status = 'accepted'
                  ORDER BY created_at DESC LIMIT 1",
                (cursor.clone(), project_id.to_string(), branch.to_string()),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .map_err(|error| format!("read the base carries of `{branch}`: {error}"))?;
        if let Some((before, onto)) = carried {
            base.get_or_insert(onto);
            cursor = before;
            continue;
        }
        let regenerated = db
            .query_opt(
                "SELECT base_commit FROM branch_regenerations
                  WHERE project_id = ?1 AND bookmark = ?2 AND commit_id = ?3
                  ORDER BY id DESC LIMIT 1",
                (project_id.to_string(), branch.to_string(), cursor.clone()),
                |row| row.text(0),
            )
            .await
            .map_err(|error| format!("read the regenerations of `{branch}`: {error}"))?;
        let Some(onto) = regenerated else {
            return Ok(None);
        };
        base.get_or_insert(onto);
        cursor = first_parent(store, &cursor).await?;
    }
    Ok(None)
}

async fn first_parent(store: &std::path::Path, commit: &str) -> Result<String, String> {
    let git_dir = cairn_core_base::jj::store_git_dir(store)
        .ok_or_else(|| format!("resolve the backing repository of {}", store.display()))?;
    let revision = format!("{commit}^1");
    tokio::task::spawn_blocking(move || {
        crate::runs::publication::git_output(
            &git_dir,
            &["--git-dir=.", "rev-parse", "--verify", &revision],
            "read a regeneration's parent",
        )
    })
    .await
    .map_err(|error| format!("the parent lookup worker failed: {error}"))?
}

pub async fn after_recorded(orch: &crate::orchestrator::Orchestrator, submission: &Submission) {
    let head = &submission.head;
    log::info!(
        "submitted {} generation {} for job {}",
        short(&head.head_oid),
        head.generation,
        head.job_id
    );
    file_handoff_lanes(orch, submission).await;
    if !head.issue_id.is_empty() {
        crate::orchestrator::lifecycle::evaluate_review_readiness(orch, &head.issue_id).await;
    }
    orch.pr().merge_inputs_changed(orch, &head.job_id);
}

async fn file_handoff_lanes(orch: &crate::orchestrator::Orchestrator, submission: &Submission) {
    let head = &submission.head;
    match crate::execution::checks::handoff::arm_at_submission(orch, &head.job_id, &head.head_oid)
        .await
    {
        Ok(armed) => {
            crate::execution::checks::handoff::note_submission_filed(
                &head.job_id,
                &head.submission_id,
            );
            log::info!(
                "handoff checks for submission {} of job {}: {}",
                head.submission_id,
                head.job_id,
                armed.summary()
            )
        }
        Err(error) => log::warn!(
            "handoff checks for submission {} of job {}: {error}",
            head.submission_id,
            head.job_id
        ),
    }
}

pub async fn recover_on_startup(orch: &crate::orchestrator::Orchestrator) -> usize {
    let current = match pr_submissions::all_current(&orch.db.local).await {
        Ok(current) => current,
        Err(error) => {
            log::warn!("submission recovery: {error}");
            return 0;
        }
    };
    let mut filed = 0;
    for submission in &current {
        let open = orch
            .db
            .local
            .query_opt(
                "SELECT 1 FROM merge_requests WHERE id = ?1 AND status = 'open'",
                (submission.head.merge_request_id.clone(),),
                |row| row.i64(0),
            )
            .await
            .ok()
            .flatten()
            .is_some();
        if open {
            file_handoff_lanes(orch, submission).await;
            filed += 1;
        }
    }
    filed
}
