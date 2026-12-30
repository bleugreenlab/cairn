use super::landing_journal::short;
use cairn_db::storage::pr_submissions::{self, NewSubmission, Submission, Submit};
use cairn_db::storage::{DbResult, RowExt, TrackedConnection};
use cairn_db::turso::params;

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
        end_episode_conn(conn, job_id, now_ms / 1000).await?;
    }
    Ok(SubmitOutcome::Submitted(submit))
}

pub async fn latest_publish_attempt_id_conn(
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

pub async fn end_episode_conn(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
    at: i64,
) -> DbResult<()> {
    let reset = conn
        .execute(
            "UPDATE jobs SET handoff_followup_turn_id = NULL, handoff_followup_head = NULL,
                             handoff_followup_nudges = 0, handoff_unwritten_at = NULL,
                             handoff_unwritten_reason = NULL, dead_air_anchor_at = NULL,
                             dead_air_escalations = 0, dead_air_operator_anchor = NULL
              WHERE id = ?1
                AND (handoff_followup_turn_id IS NOT NULL OR handoff_unwritten_at IS NOT NULL
                     OR dead_air_anchor_at IS NOT NULL)",
            params![job_id],
        )
        .await?;
    if reset > 0 {
        let _ =
            cairn_db::stored_status::notifications::child_dead_air_ended(conn, job_id, at).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_db::storage::LocalDb;

    async fn producer(name: &str, gated: bool, written_at: &str) -> LocalDb {
        let db = crate::storage::migrated_test_db(name).await;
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
