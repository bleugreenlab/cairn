use cairn_db::storage::pr_submissions::{self, NewSubmission, Submission, Submit};
use cairn_db::storage::{DbResult, RowExt, TrackedConnection};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitOutcome {
    NotGated,
    NoArtifact,
    NoMergeRequest,
    Moved {
        published: String,
        written_at: String,
    },
    Superseded {
        by_version: i64,
    },
    Submitted(Submit),
    ResubmittedForReview(Box<Submission>),
    Unrecorded(String),
}

impl SubmitOutcome {
    pub fn reply_line(&self) -> Option<String> {
        match self {
            Self::NotGated => None,
            Self::NoArtifact | Self::NoMergeRequest => {
                Some("Publishing: the head is submitted once the PR is open.".to_string())
            }
            Self::Submitted(Submit::Recorded(submission)) => Some(format!(
                "Submitted `{}` (generation {}) for review.",
                short(&submission.head.head_oid),
                submission.head.generation
            )),
            Self::Submitted(Submit::Unchanged(submission)) => Some(format!(
                "Unchanged: `{}` is already submitted (generation {}); only the PR's prose was \
                 updated, so no review or checks were started.",
                short(&submission.head.head_oid),
                submission.head.generation
            )),
            Self::ResubmittedForReview(submission) => Some(format!(
                "Already submitted: `{}` (generation {}). The earlier approval does not cover it, \
                 so the reviewer was notified and starts another round if any remain.",
                short(&submission.head.head_oid),
                submission.head.generation
            )),
            Self::Moved {
                published,
                written_at,
            } => Some(format!(
                "Superseded: the head moved to `{}` before the push, so `{}` was not submitted. \
                 Write create-pr again to submit the new head.",
                short(published),
                short(written_at)
            )),
            Self::Superseded { by_version } => Some(format!(
                "Superseded: create-pr version {by_version} was written while this sync ran, so \
                 this version was not submitted; that write submits its own head."
            )),
            Self::Unrecorded(reason) => Some(format!(
                "Not submitted: {reason}. Write create-pr again to submit the head."
            )),
        }
    }

    #[doc(hidden)]
    pub fn recorded(&self) -> Option<&Submission> {
        match self {
            Self::Submitted(Submit::Recorded(submission)) => Some(submission.as_ref()),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct Provenance {
    #[doc(hidden)]
    pub publish_attempt_id: Option<String>,
    #[doc(hidden)]
    pub carried_from: Option<String>,
    #[doc(hidden)]
    pub base_oid: Option<String>,
    #[doc(hidden)]
    pub synced_artifact_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishedHead {
    Origin(Option<String>),
    Local,
}

struct Context {
    gated: bool,
    project_id: String,
    issue_id: Option<String>,
    execution_id: Option<String>,
    node_id: Option<String>,
    branch: Option<String>,
    artifact: Option<(String, i64, Option<String>)>,
    merge_request: Option<(String, Option<i64>, String)>,
}

const CONTEXT_SQL: &str = "SELECT j.submission_gate, j.project_id, j.issue_id, j.execution_id,
            j.recipe_node_id, j.branch,
            a.id, a.version, a.written_at_commit,
            mr.id, mr.github_pr_number, mr.source_branch
       FROM jobs j
       LEFT JOIN artifacts a ON a.id = (
            SELECT latest.id FROM artifacts latest
             WHERE latest.job_id = j.id AND latest.artifact_type = 'create-pr'
             ORDER BY latest.version DESC LIMIT 1)
       LEFT JOIN merge_requests mr ON mr.job_id = j.id AND mr.status = 'open'
      WHERE j.id = ?1";

async fn context(conn: &TrackedConnection, job_id: &str) -> DbResult<Option<Context>> {
    let mut rows = conn.query(CONTEXT_SQL, (job_id,)).await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(Context {
        gated: row.opt_i64(0)?.unwrap_or(0) != 0,
        project_id: row.text(1)?,
        issue_id: row.opt_text(2)?,
        execution_id: row.opt_text(3)?,
        node_id: row.opt_text(4)?,
        branch: row.opt_text(5)?,
        artifact: match row.opt_text(6)? {
            Some(id) => Some((id, row.i64(7)?, row.opt_text(8)?)),
            None => None,
        },
        merge_request: match row.opt_text(9)? {
            Some(id) => Some((id, row.opt_i64(10)?, row.text(11)?)),
            None => None,
        },
    }))
}

#[doc(hidden)]
pub async fn submit_published_head_conn(
    conn: &TrackedConnection,
    job_id: &str,
    published_head: &str,
    provenance: &Provenance,
    now_ms: i64,
) -> DbResult<SubmitOutcome> {
    let Some(context) = context(conn, job_id).await? else {
        return Ok(SubmitOutcome::NotGated);
    };
    if !context.gated {
        return Ok(SubmitOutcome::NotGated);
    }
    let Some((artifact_id, artifact_version, written_at)) = context.artifact else {
        return Ok(SubmitOutcome::NoArtifact);
    };
    let Some((merge_request_id, pr_number, source_branch)) = context.merge_request else {
        return Ok(SubmitOutcome::NoMergeRequest);
    };
    if let Some(synced) = &provenance.synced_artifact_id {
        if *synced != artifact_id {
            return Ok(SubmitOutcome::Superseded {
                by_version: artifact_version,
            });
        }
    }
    if provenance.carried_from.is_none() {
        match written_at {
            Some(written_at) if written_at == published_head => {}
            Some(written_at) => {
                return Ok(SubmitOutcome::Moved {
                    published: published_head.to_string(),
                    written_at,
                })
            }
            None => {
                return Ok(SubmitOutcome::Unrecorded(
                    "the create-pr version records no commit it was written at".to_string(),
                ))
            }
        }
    }
    let submit = pr_submissions::submit_conn(
        conn,
        &NewSubmission {
            project_id: context.project_id,
            issue_id: context.issue_id.unwrap_or_default(),
            execution_id: context.execution_id.unwrap_or_default(),
            job_id: job_id.to_string(),
            node_id: context.node_id.unwrap_or_default(),
            merge_request_id,
            pr_number,
            branch: context.branch.unwrap_or(source_branch),
            head_oid: published_head.to_string(),
            base_oid: provenance.base_oid.clone(),
            artifact_id,
            artifact_version,
            publish_attempt_id: provenance.publish_attempt_id.clone(),
            carried_from: provenance.carried_from.clone(),
            now_ms,
        },
    )
    .await?;
    if submit.is_recorded() {
        crate::execution::handoff_followup::end_episode_conn(conn, job_id, now_ms / 1000).await?;
    }
    Ok(SubmitOutcome::Submitted(submit))
}

pub(crate) async fn latest_publish_attempt_id_conn(
    conn: &TrackedConnection,
    action_run_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT id FROM pr_publish_attempts WHERE action_run_id = ?1
              ORDER BY cycle DESC, attempt DESC LIMIT 1",
            (action_run_id,),
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(row.text(0)?)),
        None => Ok(None),
    }
}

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
}

async fn file_handoff_lanes(orch: &crate::orchestrator::Orchestrator, submission: &Submission) {
    let head = &submission.head;
    match crate::execution::checks::handoff::arm_at_submission(orch, &head.job_id, &head.head_oid)
        .await
    {
        Ok(armed) => log::info!(
            "handoff checks for submission {} of job {}: {}",
            head.submission_id,
            head.job_id,
            armed.summary()
        ),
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

pub async fn node_status_line(
    orch: &crate::orchestrator::Orchestrator,
    db: &cairn_db::storage::LocalDb,
    job_id: &str,
) -> Option<String> {
    if !pr_submissions::job_is_gated(db, job_id).await.ok()? {
        return None;
    }
    let current = pr_submissions::current_for_job(db, job_id).await.ok()?;
    let head = crate::execution::cache::resolve_job_logical_head(orch, job_id)
        .await
        .ok();
    Some(match (current, head) {
        (Some(current), Some(head)) if current.head.head_oid == head => format!(
            "Submitted: `{}` (generation {}), the branch's head",
            short(&head),
            current.head.generation
        ),
        (Some(current), Some(head)) => format!(
            "Submitted: `{}` (generation {}); head `{}` not submitted",
            short(&current.head.head_oid),
            current.head.generation,
            short(&head)
        ),
        (Some(current), None) => format!(
            "Submitted: `{}` (generation {})",
            short(&current.head.head_oid),
            current.head.generation
        ),
        (None, Some(head)) => format!(
            "Submitted: nothing yet; head `{}` not submitted",
            short(&head)
        ),
        (None, None) => "Submitted: nothing yet".to_string(),
    })
}

pub(crate) fn short(oid: &str) -> &str {
    &oid[..oid.len().min(12)]
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_db::storage::LocalDb;

    async fn producer(name: &str, gated: bool, written_at: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        db.execute_script(format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'p', '/tmp/p', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i','p',1,'T','active',1,1);
             INSERT INTO executions(id, recipe_id, status, started_at) VALUES ('x','build','running',1);
             INSERT INTO jobs(id, execution_id, project_id, issue_id, recipe_node_id, branch, status,
                              submission_gate, handoff_followup_turn_id, created_at, updated_at)
               VALUES ('j','x','p','i','builder','agent/i','idle',{gate},'t-asked',1,1);
             INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name,
                                    created_at, updated_at, written_at_commit)
               VALUES ('a1','j','create-pr',1,'{{\"title\":\"T\"}}',1,'create-pr',1,1,'{written_at}');
             INSERT INTO merge_requests (id,job_id,project_id,issue_id,source_branch,target_branch,title,
                                         status,github_pr_number,opened_at,updated_at)
               VALUES ('mr','j','p','i','agent/i','main','PR','open',7,1,1);",
            gate = i64::from(gated),
        ))
        .await
        .unwrap();
        db
    }

    async fn submit(db: &LocalDb, head: &str, provenance: Provenance) -> SubmitOutcome {
        let head = head.to_string();
        db.write(move |conn| {
            let (head, provenance) = (head.clone(), provenance.clone());
            Box::pin(
                async move { submit_published_head_conn(conn, "j", &head, &provenance, 10).await },
            )
        })
        .await
        .unwrap()
    }

    async fn count(db: &LocalDb) -> i64 {
        db.query_opt("SELECT COUNT(*) FROM pr_submissions", (), |row| row.i64(0))
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn a_job_outside_the_contract_records_nothing() {
        let db = producer("submission-ungated", false, "h1").await;
        assert_eq!(
            submit(&db, "h1", Provenance::default()).await,
            SubmitOutcome::NotGated
        );
        assert_eq!(count(&db).await, 0);
    }

    #[tokio::test]
    async fn a_head_past_the_written_commit_is_never_labelled_with_the_older_write() {
        let db = producer("submission-moved", true, "h1").await;
        let outcome = submit(&db, "h2", Provenance::default()).await;
        assert_eq!(
            outcome,
            SubmitOutcome::Moved {
                published: "h2".into(),
                written_at: "h1".into()
            }
        );
        assert!(outcome.reply_line().unwrap().starts_with("Superseded"));
        assert_eq!(count(&db).await, 0);
    }

    #[tokio::test]
    async fn the_written_head_is_submitted_once_and_resets_the_follow_up_budget() {
        let db = producer("submission-recorded", true, "h1").await;
        let first = submit(&db, "h1", Provenance::default()).await;
        let submission = first.recorded().expect("the written head records").clone();
        assert_eq!(
            (submission.head.generation, submission.head.pr_number),
            (1, Some(7))
        );
        assert_eq!(submission.head.node_id, "builder");
        assert_eq!(
            db.query_opt_text(
                "SELECT handoff_followup_turn_id FROM jobs WHERE id = 'j'",
                ()
            )
            .await
            .unwrap(),
            None,
            "a new submission answers the missing-handoff follow-up"
        );

        let again = submit(&db, "h1", Provenance::default()).await;
        assert!(matches!(
            again,
            SubmitOutcome::Submitted(Submit::Unchanged(_))
        ));
        assert!(again.reply_line().unwrap().starts_with("Unchanged"));
        assert_eq!(count(&db).await, 1);
    }

    #[tokio::test]
    async fn a_rewrite_overtaken_by_a_newer_version_does_not_submit_it() {
        let db = producer("submission-overtaken", true, "h1").await;
        db.execute_script(
            "INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name,
                                    created_at, updated_at, written_at_commit)
               VALUES ('a2','j','create-pr',1,'{\"title\":\"T2\"}',2,'create-pr',2,2,'h2');",
        )
        .await
        .unwrap();
        let synced = |id: &str| Provenance {
            synced_artifact_id: Some(id.to_string()),
            ..Default::default()
        };

        let a = submit(&db, "h2", synced("a1")).await;
        assert_eq!(a, SubmitOutcome::Superseded { by_version: 2 });
        assert!(a.reply_line().unwrap().starts_with("Superseded"));
        assert_eq!(count(&db).await, 0);

        let b = submit(&db, "h2", synced("a2")).await;
        let b = b.recorded().expect("the newer version's sync submits");
        assert_eq!((b.head.head_oid.as_str(), b.head.generation), ("h2", 1));
    }

    #[tokio::test]
    async fn a_carry_vouches_for_its_head_and_names_what_it_carried() {
        let db = producer("submission-carry", true, "h1").await;
        let first = submit(&db, "h1", Provenance::default()).await;
        let first = first.recorded().unwrap().head.submission_id.clone();
        let carried = submit(
            &db,
            "h1-on-new-base",
            Provenance {
                carried_from: Some(first.clone()),
                base_oid: Some("base2".into()),
                ..Default::default()
            },
        )
        .await;
        let carried = carried.recorded().expect("a carry records").clone();
        assert_eq!(carried.head.generation, 2);
        assert_eq!(carried.carried_from.as_deref(), Some(first.as_str()));
        assert_eq!(carried.head.base_oid.as_deref(), Some("base2"));
    }
}
