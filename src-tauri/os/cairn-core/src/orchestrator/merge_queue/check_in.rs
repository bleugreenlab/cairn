//! The harness's way into the queue: check an authorized exact head in,
//! inside the caller's own transaction, and withdraw it.

use cairn_db::storage::merge_queue::{
    self as store, CheckIn, EntryPriority, NewEntry, RiskTier, VerifiedPrecondition,
    WithdrawReason, Withdrawal,
};
use cairn_db::storage::{RowExt, TrackedConnection};
use cairn_db::turso::Value;

use super::policy::{gate_of_stored, PolicyGate};
use crate::judgment::check_in_risk::{CheckInEvalMeta, CheckInRiskKey};
use crate::orchestrator::Orchestrator;

/// An exact head the harness authorized to land.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedExactHead {
    pub project_id: String,
    pub issue_id: String,
    pub branch: String,
    pub head_sha: String,
    pub publication_id: String,
    pub execution_id: String,
    pub node_id: String,
    /// The frozen authorization the head lands under.
    pub authorization_ref: String,
    /// The harness submission the head came from.
    pub submission_id: Option<String>,
    /// The ejected entry this head re-enters after, as a fix round.
    pub reentry_of: Option<String>,
    pub fix_round: i64,
    pub precondition: Option<VerifiedPrecondition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckInOutcome {
    Inserted {
        entry_id: String,
    },
    /// The same head was already checked in.
    AlreadyActive {
        entry_id: String,
    },
}

impl CheckInOutcome {
    pub fn entry_id(&self) -> &str {
        match self {
            Self::Inserted { entry_id } | Self::AlreadyActive { entry_id } => entry_id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckInRefusal {
    /// The base-merge policy does not let the queue land.
    Policy(String),
    /// The head's pull request targets another branch than the default.
    NotDefaultTarget {
        target: String,
        default: String,
    },
    /// The branch has no open pull request.
    NoOpenPullRequest,
    /// The PR is active at another head, which must be withdrawn first.
    ActiveAtOtherHead {
        entry_id: String,
        head_sha: String,
    },
    ActiveUnderOtherPrecondition(String),
    /// The database could not answer.
    Store(String),
}

impl std::fmt::Display for CheckInRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Policy(reason) => write!(f, "the merge queue is closed: {reason}"),
            Self::NotDefaultTarget { target, default } => write!(
                f,
                "the merge queue lands only on `{default}`; this pull request targets `{target}`"
            ),
            Self::NoOpenPullRequest => f.write_str("the branch has no open pull request"),
            Self::ActiveAtOtherHead { entry_id, head_sha } => write!(
                f,
                "the pull request is already queued at {head_sha} (entry {entry_id}); withdraw \
                 it first"
            ),
            Self::ActiveUnderOtherPrecondition(entry_id) => write!(
                f,
                "the pull request is already queued at this head under another precondition \
                 (entry {entry_id}); withdraw it first"
            ),
            Self::Store(error) => write!(f, "the merge queue is unreadable: {error}"),
        }
    }
}

impl From<cairn_db::storage::DbError> for CheckInRefusal {
    fn from(error: cairn_db::storage::DbError) -> Self {
        Self::Store(error.to_string())
    }
}

impl From<cairn_db::turso::Error> for CheckInRefusal {
    fn from(error: cairn_db::turso::Error) -> Self {
        Self::Store(error.to_string())
    }
}

/// Check `head` in inside the caller's transaction `conn`. Idempotent for the
/// same head. After the caller commits, it calls [`after_check_in`].
pub async fn check_in(
    conn: &TrackedConnection,
    head: &AuthorizedExactHead,
    now_ms: i64,
) -> Result<CheckInOutcome, CheckInRefusal> {
    let mut rows = conn
        .query(
            "SELECT human_base_merge_policy, default_branch FROM projects WHERE id = ?1",
            vec![Value::Text(head.project_id.clone())],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Err(CheckInRefusal::Store(format!(
            "project {} does not exist",
            head.project_id
        )));
    };
    let (policy, default) = (row.opt_text(0)?, row.opt_text(1)?);
    drop(rows);
    if let PolicyGate::Refused(reason) = gate_of_stored(policy.as_deref()) {
        return Err(CheckInRefusal::Policy(reason));
    }
    let default = default.unwrap_or_else(|| "main".to_string());
    let mut rows = conn
        .query(
            "SELECT target_branch FROM merge_requests \
             WHERE project_id = ?1 AND source_branch = ?2 AND status = 'open' \
             ORDER BY opened_at DESC LIMIT 1",
            vec![
                Value::Text(head.project_id.clone()),
                Value::Text(head.branch.clone()),
            ],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Err(CheckInRefusal::NoOpenPullRequest);
    };
    let target = row.opt_text(0)?.unwrap_or_else(|| default.clone());
    drop(rows);
    if target != default {
        return Err(CheckInRefusal::NotDefaultTarget { target, default });
    }
    let fixes_main = crate::execution::placement::head_of_line::main_break_conn(
        conn,
        std::slice::from_ref(&head.issue_id),
    )
    .await?
    .get(&head.issue_id)
    .is_some_and(|reasons| !reasons.is_empty());
    let entry = NewEntry {
        project_id: head.project_id.clone(),
        issue_id: head.issue_id.clone(),
        branch: head.branch.clone(),
        head_sha: head.head_sha.clone(),
        authorization_ref: head.authorization_ref.clone(),
        priority: if fixes_main {
            EntryPriority::P0Unblock
        } else if head.fix_round > 0 {
            EntryPriority::QueueFix
        } else {
            EntryPriority::Ordinary
        },
        risk_tier: RiskTier::Ordinary,
        risk_reason: None,
        scope_json: None,
        reentry_of: head.reentry_of.clone(),
        fix_round: head.fix_round,
        publication_id: Some(head.publication_id.clone()),
        execution_id: Some(head.execution_id.clone()),
        node_id: Some(head.node_id.clone()),
        submission_id: head.submission_id.clone(),
        precondition: head.precondition.clone(),
        now_ms,
    };
    match store::check_in_tx(conn, &entry).await? {
        CheckIn::Inserted(entry_id) => Ok(CheckInOutcome::Inserted { entry_id }),
        CheckIn::AlreadyActive(entry_id) => Ok(CheckInOutcome::AlreadyActive { entry_id }),
        CheckIn::ActiveUnderOtherPrecondition(entry_id) => {
            Err(CheckInRefusal::ActiveUnderOtherPrecondition(entry_id))
        }
        CheckIn::ActiveAtOtherHead { entry_id, head_sha } => {
            Err(CheckInRefusal::ActiveAtOtherHead { entry_id, head_sha })
        }
    }
}

/// Wake `project_id`'s driver: a head was checked in.
pub fn note_check_in(orch: &Orchestrator, project_id: &str) {
    orch.merge_queue_ports()
        .check_in_signal(project_id)
        .notify_one();
}

/// What a committed check-in owes: the driver's wake, and, for a new entry, a
/// shadow risk evaluation against the base it would land on. The evaluation
/// is spawned and never awaited, and its failure is only logged.
pub fn after_check_in(orch: &Orchestrator, head: &AuthorizedExactHead, outcome: &CheckInOutcome) {
    note_check_in(orch, &head.project_id);
    let CheckInOutcome::Inserted { entry_id } = outcome else {
        return;
    };
    let Some(risk) = orch.merge_queue_ports().risk() else {
        return;
    };
    let (orch, project_id, head_sha, entry_id) = (
        orch.clone(),
        head.project_id.clone(),
        head.head_sha.clone(),
        entry_id.clone(),
    );
    cairn_common::task::spawn(async move {
        let base = match default_tip(&orch, &project_id).await {
            Ok(base) => base,
            Err(error) => {
                log::info!("merge queue {project_id}: no risk evaluation for {entry_id}: {error}");
                return;
            }
        };
        let key = CheckInRiskKey {
            project_id: project_id.clone(),
            head_sha,
            base_commit_sha: base,
        };
        let meta = CheckInEvalMeta {
            queue_entry_id: Some(entry_id.clone()),
        };
        if let Err(error) = risk.evaluate_check_in(&orch, key, meta).await {
            log::info!("merge queue {project_id}: risk evaluation of {entry_id} failed: {error}");
        }
    });
}

/// The commit the project store's default bookmark holds.
pub(crate) async fn default_tip(orch: &Orchestrator, project_id: &str) -> Result<String, String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let (repo_path, default) = db
        .query_opt(
            "SELECT repo_path, default_branch FROM projects WHERE id = ?1",
            (project_id.to_string(),),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .map_err(|error| format!("the project is unreadable: {error}"))?
        .ok_or_else(|| format!("project {project_id} does not exist"))?;
    let default = default.unwrap_or_else(|| "main".to_string());
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, std::path::Path::new(&repo_path));
    tokio::task::spawn_blocking(move || {
        cairn_core_base::jj::default_base_commit(&jj, &store, &default)
    })
    .await
    .map_err(|error| format!("read the default base: {error}"))??
    .ok_or_else(|| "the store has no default base".to_string())
}

/// Withdraw an entry. When it was a member of a live batch, that batch's
/// lanes are aborted: the candidate lost its authority. The withdrawal owes
/// the abort through the outbox in its own transaction; the abort is then
/// tried at once and the obligation acknowledged when it succeeds, so one the
/// execution port cannot take now (or that is not installed), or one a crash
/// interrupted, is finished by the drainer. An entry whose batch was already
/// admitted to publication answers [`Withdrawal::Publishing`] unchanged.
pub async fn withdraw(
    orch: &Orchestrator,
    project_id: &str,
    entry_id: &str,
    reason: WithdrawReason,
) -> Result<Withdrawal, String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let now_ms = chrono::Utc::now().timestamp_millis();
    let withdrawal = store::withdraw(&db, entry_id, reason, now_ms)
        .await
        .map_err(|error| format!("withdraw merge queue entry {entry_id}: {error}"))?;
    let Withdrawal::Withdrawn {
        live_batch: Some(batch_id),
    } = &withdrawal
    else {
        return Ok(withdrawal);
    };
    let abort_reason = format!("withdrawn:{}", reason.as_str());
    let aborted = match orch.merge_queue_ports().execution() {
        Some(execution) => execution
            .drain(orch, batch_id, &abort_reason)
            .await
            .map(drop),
        None => Err("the execution port is not installed".to_string()),
    };
    match aborted {
        Ok(()) => {
            if let Err(error) = store::mark_outbox_delivered_by_key(
                &db,
                project_id,
                &store::abort_batch_key(batch_id),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            {
                log::info!(
                    "merge queue {project_id}: batch {batch_id} aborted, but its owed abort was \
                     not acknowledged (the drainer repeats it): {error}"
                );
            }
        }
        Err(error) => log::info!(
            "merge queue {project_id}: abort of batch {batch_id} left to the outbox: {error}"
        ),
    }
    Ok(withdrawal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::LocalDb;
    use cairn_db::storage::merge_queue::{EntryState, EntryWait};

    const DISABLED: &str = r#"{"version":1,"state":"disabled"}"#;
    const ENABLED: &str = r#"{"version":1,"state":"enabled","approval_enrollment_id":"phone-1"}"#;

    async fn db(policy: &str, target: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("merge-queue-check-in.db").await;
        db.execute(cairn_db::storage::TEST_PROJECT_SQL, ())
            .await
            .unwrap();
        set_policy(&db, policy).await;
        db.execute(
            "INSERT INTO merge_requests (id, job_id, project_id, title, source_branch, \
             target_branch, status, is_local, opened_at, updated_at) \
             VALUES ('mr-1', 'job-1', 'project', 'PR', 'agent/a', ?1, 'open', 0, 1, 1)",
            (target.to_string(),),
        )
        .await
        .unwrap();
        db
    }

    async fn set_policy(db: &LocalDb, policy: &str) {
        db.execute(
            "UPDATE projects SET human_base_merge_policy = ?1 WHERE id = 'project'",
            (policy.to_string(),),
        )
        .await
        .unwrap();
    }

    fn head(sha: &str) -> AuthorizedExactHead {
        AuthorizedExactHead {
            project_id: "project".into(),
            issue_id: "issue-a".into(),
            branch: "agent/a".into(),
            head_sha: sha.into(),
            publication_id: "pub-1".into(),
            execution_id: "exec-1".into(),
            node_id: "node-1".into(),
            authorization_ref: format!("auth-{sha}"),
            submission_id: Some("sub-1".into()),
            reentry_of: None,
            fix_round: 0,
            precondition: None,
        }
    }

    /// Check `head` in inside one transaction that also writes a marker row,
    /// committing only when `commit`.
    async fn check_in_with(
        db: &LocalDb,
        head: &AuthorizedExactHead,
        commit: bool,
    ) -> Result<CheckInOutcome, CheckInRefusal> {
        let head = head.clone();
        db.write(move |conn| {
            let head = head.clone();
            Box::pin(async move {
                let outcome = check_in(conn, &head, 10).await;
                if !commit {
                    return Err(cairn_db::storage::DbError::internal("caller rolled back"));
                }
                Ok(outcome)
            })
        })
        .await
        .unwrap_or_else(|error| Err(CheckInRefusal::Store(error.to_string())))
    }

    async fn active(db: &LocalDb) -> usize {
        store::active_entries(db, "project").await.unwrap().len()
    }

    #[tokio::test]
    async fn a_check_in_rolls_back_with_its_caller_and_is_idempotent_per_head() {
        let db = db(DISABLED, "main").await;
        assert!(check_in_with(&db, &head("h1"), false).await.is_err());
        assert_eq!(active(&db).await, 0, "the caller's rollback took the row");

        let inserted = check_in_with(&db, &head("h1"), true).await.unwrap();
        let CheckInOutcome::Inserted { entry_id } = &inserted else {
            panic!("expected an insert, got {inserted:?}");
        };
        let entry = store::get_entry(&db, entry_id).await.unwrap().unwrap();
        assert_eq!(
            (entry.priority, entry.precondition),
            (EntryPriority::Ordinary, None)
        );
        assert_eq!(
            (
                entry.publication_id.as_deref(),
                entry.execution_id.as_deref(),
                entry.node_id.as_deref(),
                entry.submission_id.as_deref(),
                entry.state
            ),
            (
                Some("pub-1"),
                Some("exec-1"),
                Some("node-1"),
                Some("sub-1"),
                EntryState::Queued
            )
        );
        assert_eq!(
            check_in_with(&db, &head("h1"), true).await,
            Ok(CheckInOutcome::AlreadyActive {
                entry_id: entry_id.clone()
            })
        );
        assert!(matches!(
            check_in_with(&db, &head("h2"), true).await,
            Err(CheckInRefusal::ActiveAtOtherHead { .. })
        ));
    }

    #[tokio::test]
    async fn a_check_in_is_refused_unless_the_policy_is_disabled_and_the_target_is_default() {
        let db = db(ENABLED, "main").await;
        assert!(matches!(
            check_in_with(&db, &head("h1"), true).await,
            Err(CheckInRefusal::Policy(_))
        ));
        set_policy(&db, "{not json").await;
        assert!(matches!(
            check_in_with(&db, &head("h1"), true).await,
            Err(CheckInRefusal::Policy(_))
        ));
        assert_eq!(active(&db).await, 0);

        let other = db_with_target("release").await;
        assert!(matches!(
            check_in_with(&other, &head("h1"), true).await,
            Err(CheckInRefusal::NotDefaultTarget { .. })
        ));
    }

    async fn db_with_target(target: &str) -> LocalDb {
        db(DISABLED, target).await
    }

    async fn eject(db: &LocalDb, entry_id: &str) {
        db.execute(
            "UPDATE merge_queue_entries SET state = 'ejected' WHERE id = ?1",
            (entry_id.to_string(),),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_main_incident_fix_checks_in_as_a_p0_unblock_in_every_round() {
        let db = db(DISABLED, "main").await;
        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('inc','project',1,'Incident','active',1,1),
                     ('issue-a','project',2,'Fix','active',1,1);
             INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
               VALUES('project','fp',1,'rust-tests:linux','sig','no-verdict','inc',1);
             INSERT INTO main_incident_fixes(id,project_id,incident_issue_id,fix_issue_id,stamped_by_json,stamped_at,cleared_at)
               VALUES('inc-issue-a','project','inc','issue-a','{}',1,NULL);",
        )
        .await
        .unwrap();
        let entry = |outcome: CheckInOutcome| {
            let db = &db;
            async move {
                store::get_entry(db, outcome.entry_id())
                    .await
                    .unwrap()
                    .unwrap()
            }
        };

        let verified = VerifiedPrecondition {
            kind: store::EntryPrecondition::PinBump,
            base_sha: "base".into(),
        };
        let mut bump = head("h1");
        bump.precondition = Some(verified.clone());
        let first = entry(check_in_with(&db, &bump, true).await.unwrap()).await;
        assert_eq!(
            (first.priority, first.precondition),
            (EntryPriority::P0Unblock, Some(verified))
        );
        assert_eq!(
            check_in_with(&db, &head("h1"), true).await,
            Err(CheckInRefusal::ActiveUnderOtherPrecondition(
                first.id.clone()
            )),
            "an ordinary request never stands for the pin bump's exact-base guarantee"
        );

        eject(&db, &first.id).await;
        let mut round = head("h2");
        round.reentry_of = Some(first.id.clone());
        round.fix_round = 1;
        let second = entry(check_in_with(&db, &round, true).await.unwrap()).await;
        assert_eq!(second.priority, EntryPriority::P0Unblock, "a re-entry too");

        db.execute("UPDATE main_incident_fixes SET cleared_at = 2", ())
            .await
            .unwrap();
        eject(&db, &second.id).await;
        let mut ordinary = head("h3");
        ordinary.reentry_of = Some(second.id.clone());
        ordinary.fix_round = 2;
        let third = entry(check_in_with(&db, &ordinary, true).await.unwrap()).await;
        assert_eq!(third.priority, EntryPriority::QueueFix);
    }

    #[tokio::test]
    async fn a_pin_bump_request_is_refused_at_a_head_already_queued_without_one() {
        let db = db(DISABLED, "main").await;
        let ordinary = check_in_with(&db, &head("h1"), true).await.unwrap();
        let mut bump = head("h1");
        bump.precondition = Some(VerifiedPrecondition {
            kind: store::EntryPrecondition::PinBump,
            base_sha: "base".into(),
        });
        assert_eq!(
            check_in_with(&db, &bump, true).await,
            Err(CheckInRefusal::ActiveUnderOtherPrecondition(
                ordinary.entry_id().to_string()
            ))
        );
        let entry = store::get_entry(&db, ordinary.entry_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(entry.precondition, None);
    }

    #[tokio::test]
    async fn a_policy_flip_blocks_entries_without_withdrawing_them() {
        let db = db(DISABLED, "main").await;
        let outcome = check_in_with(&db, &head("h1"), true).await.unwrap();
        set_policy(&db, ENABLED).await;
        assert!(matches!(
            super::super::policy::guard(&db, "project", 20).await,
            PolicyGate::Refused(_)
        ));
        let entry = store::get_entry(&db, outcome.entry_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(entry.state, EntryState::Queued);
        assert_eq!(entry.wait, Some(EntryWait::PolicyBlocked));
        assert_eq!(entry.authorization_ref, "auth-h1");
    }
}
