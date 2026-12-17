//! Recording a published head as a PR submission (docs/recipe-execution.md,
//! "Submission").
//!
//! Two paths publish a delivery producer's head and both know what they
//! pushed: the recipe's PR step on first open, and a later `create-pr` write
//! that publishes the branch before editing the PR's prose. Each calls
//! [`submit_published_head_conn`] inside the transaction that settles its
//! publication, and only for a job stamped with `submission_gate`. A base
//! carry that republishes a submitted head records the next generation with
//! `carried_from`.
//!
//! The head recorded is the one observed on the forge, and only when it is
//! the commit the latest `create-pr` version was written at: a branch that
//! moved past the written commit before the push is reported as
//! [`SubmitOutcome::Moved`] and recorded as nothing, so a newer head is never
//! labelled with an older write. A rewrite also names the `create-pr` version
//! whose prose it sent; when another write stored a newer version before this
//! one settled, the outcome is [`SubmitOutcome::Superseded`] and the newer
//! version's own sync submits it, so a submission never cites a version whose
//! prose the forge did not receive from that sync.

use cairn_db::storage::pr_submissions::{self, NewSubmission, Submission, Submit};
use cairn_db::storage::{DbResult, RowExt, TrackedConnection};

/// What recording a published head did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitOutcome {
    /// The job keeps the artifact-triggered contract it was launched under.
    NotGated,
    /// The job has no `create-pr` version to submit.
    NoArtifact,
    /// The job has no open merge request to submit against.
    NoMergeRequest,
    /// The published head is not the commit the latest `create-pr` version was
    /// written at; nothing was recorded.
    Moved {
        published: String,
        written_at: String,
    },
    /// A newer `create-pr` version was stored while this sync ran; the version
    /// this sync published prose for is no longer the one to submit.
    Superseded {
        by_version: i64,
    },
    Submitted(Submit),
    /// The published head could not be read back or recorded; the reason.
    Unrecorded(String),
}

impl SubmitOutcome {
    /// The sentence a `create-pr` write's reply carries, or `None` for a job
    /// outside the submission contract.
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

    /// The submission this outcome recorded as a new generation.
    pub(crate) fn recorded(&self) -> Option<&Submission> {
        match self {
            Self::Submitted(Submit::Recorded(submission)) => Some(submission.as_ref()),
            _ => None,
        }
    }
}

/// Where a published head came from, beyond the job that produced it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Provenance {
    /// The PR step's publish attempt, on first open.
    pub(crate) publish_attempt_id: Option<String>,
    /// The submission Cairn carried onto a new base to produce this head.
    pub(crate) carried_from: Option<String>,
    /// The base tip observed when the head was published.
    pub(crate) base_oid: Option<String>,
    /// The `create-pr` version whose prose this publication sent, on a
    /// rewrite. It must still be the latest version for the head to record.
    pub(crate) synced_artifact_id: Option<String>,
}

/// The head a `create-pr` rewrite published, as its sync observed it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishedHead {
    /// The head origin held after the push this sync, or the write before it,
    /// made; `None` when that push could not read it back.
    Origin(Option<String>),
    /// A merge request with no forge pull request: nothing is pushed, and its
    /// head is the job's sealed logical commit.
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

/// Record `published_head` as the job's current submission when the job is
/// gated and the head is the one its latest `create-pr` version was written
/// at. Runs in the caller's transaction; writes nothing for any outcome but a
/// newly recorded generation.
pub(crate) async fn submit_published_head_conn(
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
    // A carry republishes the submitted head onto a new base, so its head is
    // never the commit the write named; the carried submission vouches for it.
    // Otherwise the write must name the published commit: a version with no
    // recorded commit is no evidence it was written at this head.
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
        // A new submission ends the missing-handoff episode: the next
        // unsubmitted head starts its own steers and its own notice.
        conn.execute(
            "UPDATE jobs SET handoff_followup_turn_id = NULL, handoff_followup_head = NULL,
                             handoff_followup_nudges = 0, handoff_unwritten_at = NULL,
                             handoff_unwritten_reason = NULL, dead_air_anchor_at = NULL,
                             dead_air_escalations = 0, dead_air_operator_anchor = NULL
              WHERE id = ?1",
            (job_id,),
        )
        .await?;
        let _ = cairn_db::stored_status::notifications::child_dead_air_ended(
            conn,
            job_id,
            now_ms / 1000,
        )
        .await?;
    }
    Ok(SubmitOutcome::Submitted(submit))
}

/// The latest publish attempt of a PR action run, which the first-open
/// submission cites.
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

/// Record the head a `create-pr` rewrite just published for `job_id`, then
/// do what a new submission owes. `synced_artifact_id` is the version whose
/// prose the sync sent, and `published` the head its push left on origin:
/// both come from the sync itself, never from a later read that a concurrent
/// write could have moved. Never fails the sync it follows: the prose is
/// already edited.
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
    let outcome = db
        .write(move |conn| {
            let (job, head, provenance) = (job.clone(), head.clone(), provenance.clone());
            Box::pin(async move {
                submit_published_head_conn(
                    conn,
                    &job,
                    &head,
                    &provenance,
                    chrono::Utc::now().timestamp_millis(),
                )
                .await
            })
        })
        .await
        .unwrap_or_else(|error| SubmitOutcome::Unrecorded(error.to_string()));
    if let Some(submission) = outcome.recorded() {
        after_recorded(orch, submission).await;
    }
    outcome
}

/// Record the head a base advance carried a submission onto as the next
/// generation, `carried_from` the submission it carried. Only a carry whose
/// head before was exactly the current submission's head qualifies: a branch
/// that held unsubmitted commits carries those too, and labelling them with
/// the older submission would submit work nobody submitted. `published` is
/// whether the carry reached origin; a project without a forge PR (a local
/// merge request) has nothing to publish, so its carry stands as published.
/// A carry announces no new review: its fingerprint is the carried
/// submission's (see the review push's `announced_submission`).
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

/// What a newly recorded submission owes once its transaction commits: the
/// handoff lanes at its exact head, and a review readiness evaluation, which
/// announces it to the filer once the issue rests. Both are idempotent, and
/// [`recover_on_startup`] refiles the lanes a restart cut off.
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
        // A checked-in branch is frozen, so a new head of it came from
        // outside Cairn (a push to the forge): the queued head is no longer
        // the PR's.
        use crate::orchestrator::merge_queue::ingress;
        ingress::withdraw_issue_logged(
            orch,
            &head.project_id,
            &head.issue_id,
            ingress::EntryMatch::MovedOff {
                branch: &head.branch,
                head: &head.head_oid,
            },
            cairn_db::storage::merge_queue::WithdrawReason::HeadMoved,
        )
        .await;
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

/// File the handoff lanes each current submission is owed. A restart between
/// a submission's commit and its filing would otherwise leave the head
/// without them. Never re-announces a review: the announcement is the review
/// push's own rearm.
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

/// The node read's one submission line for a gated job:
/// `Submitted: <sha> (generation N)`, and whether the job's logical head is
/// that head. `None` for a job outside the submission contract.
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

/// A short form of a commit id for prose.
pub(crate) fn short(oid: &str) -> &str {
    &oid[..oid.len().min(12)]
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_db::storage::LocalDb;

    /// A delivery producer with an open PR #7 and a `create-pr` written at
    /// `written_at`. `gated` stamps the submission contract.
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

        // A replay of the same publication, or a prose-only rewrite.
        let again = submit(&db, "h1", Provenance::default()).await;
        assert!(matches!(
            again,
            SubmitOutcome::Submitted(Submit::Unchanged(_))
        ));
        assert!(again.reply_line().unwrap().starts_with("Unchanged"));
        assert_eq!(count(&db).await, 1);
    }

    /// Write A names H1 but its push publishes H2; write B stores version 2 at
    /// H2 before A settles. A sent version 1's prose, so A records nothing,
    /// and B's own settlement submits H2 under version 2.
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
