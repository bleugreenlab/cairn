//! Pending approvals: the one definition of "a gated artifact is waiting on its
//! approver".
//!
//! A job's approval is pending when the job is top-level and has not ended, it
//! owns no pull request (a PR's lifecycle is its own approval), its issue is
//! unresolved, and the newest version of one of its artifact chains is
//! unconfirmed. The per-job rule is `cairn_db::pending_approval_artifact_sql!`,
//! which the issue's `needs_approval` attention and its attention wake read
//! too, so an issue needs approval when this census lists one not deferred. The
//! census, the notification center, the gated-artifact affordance and the
//! ask-condition sweep all read it here, with the issue-resolution check added.
//!
//! ## Not keyed on `blocked`
//!
//! A planner whose plan waits can still be stored `running` (a warm run, or a
//! follow-up turn), so a check on `jobs.status = 'blocked'`
//! misses it. Confirmability is already decoupled from `blocked`
//! (`cairn_workflow::checkpoints::validate_confirmable`, CAIRN-1576); this is
//! the same rule.
//!
//! ## Which chain is the gate, without the snapshot
//!
//! Confirmation targets the job's gated chain, whose name comes from the
//! execution snapshot or from a parked wait. Loading a snapshot here would read
//! hundreds of kilobytes per job on every census. It is not needed: the write
//! path gives a `user` confirm policy only to the terminal name (or the generic
//! alias) and to a `context-self` resume gate (`addressed_confirm_policy` in
//! `mcp::handlers::comments_artifacts`), and each is told apart by its own row:
//!
//! - A terminal chain's versions carry `resumes_producer = 0`. Once it is
//!   confirmed every later write keeps it confirmed (`resolve_confirmed`), so
//!   its unconfirmed newest version is the terminal artifact awaiting a human.
//! - A resume gate's versions carry `resumes_producer = 1`, and each one is
//!   stored unconfirmed. Its newest version is pending only while a parked
//!   `artifact_gate` wait names its chain (`cairn_db::pending_artifact_gate_sql!`):
//!   a version whose wait ended on the gate owner's feedback stays unconfirmed
//!   and waits on no one.
//!
//! A legacy chain may have a NULL `output_name` (written before names were
//! stored); its versions are compared among themselves by a separate probe,
//! because `NULL = NULL` is never true.
//!
//! ## Index-only on `artifacts`
//!
//! Every artifact column these statements take is in
//! `idx_artifacts_awaiting_confirmation` (partial on `confirmed = 0`), and the
//! newer-version probe is covered by `idx_artifacts_output_job_version`, so no
//! artifact row is ever read. The tests pin both plans.
//!
//! ## The review state line
//!
//! [`review_state_conn`] answers where one job's gated artifact stands for a
//! single reader: awaiting its approver, deferred (until what, by whom, since
//! when), confirmed, or closed without a verdict. Its [`ReviewState::line`] is
//! the one sentence the artifact's read, its node's summary and the artifact's
//! reference preview (and so a review wake, resolved at delivery) all print,
//! so a late wake for a version already deferred or confirmed says so from the
//! same derivation the read does. Publishing a new version clears an open
//! deferral on the old one (the sweep latches it `cleared` and wakes nobody),
//! and the new version's line says that it did.

use std::collections::HashMap;

use cairn_db::turso::Value as SqlValue;

use crate::execution::gates::authoring::gate_vocabulary;
use crate::routes::TriggerClause;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

/// How long an undeferred approval may wait before it reads `stale`. A mark,
/// never a wake: nothing is sent when an approval crosses it (cairn/5708).
pub const STALE_AFTER_SECS: i64 = 7 * 86_400;

/// The `ask_conditions.ask_kind` of a pending gated artifact.
pub const ASK_KIND_ARTIFACT: &str = "artifact";

/// A deferral that has not fired: the approver asked to be woken when `until`
/// comes true.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenDeferral {
    pub condition_id: String,
    pub until: Vec<TriggerClause>,
    /// The clauses as the held-execution census renders them, joined by `and`.
    pub until_rendered: String,
    pub created_at: i64,
    /// Who deferred: the deferring node's home, `operator`, or unrecorded.
    pub created_by: Option<String>,
}

/// One gated artifact waiting on its approver.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingApproval {
    pub job_id: String,
    pub issue_id: String,
    pub issue_number: i64,
    pub issue_title: String,
    /// The node's display name (`node_name`, else its URI segment).
    pub node_name: String,
    pub exec_seq: Option<i64>,
    /// The exact pending version.
    pub artifact_id: String,
    pub version: i64,
    pub output_name: Option<String>,
    /// The artifact's canonical named address (`/plan`, never the `/artifact`
    /// alias, CAIRN-1219).
    pub artifact_uri: String,
    /// The producing node's own address (its `/messages` is where feedback
    /// goes).
    pub node_uri: String,
    /// When this version was written: the age of the wait.
    pub pending_since: i64,
    pub deferral: Option<OpenDeferral>,
    /// The newest deferral on this version that fired because its cause came
    /// true or could no longer come true. Its id makes the operator's
    /// re-surfaced notification a new occurrence.
    pub resurfaced_by: Option<String>,
}

impl PendingApproval {
    /// What is waiting, by name: `plan`, `create-pr`, or `output` for an
    /// unnamed checkpoint artifact.
    pub fn what(&self) -> &str {
        self.output_name.as_deref().unwrap_or("output")
    }

    pub fn age(&self, now: i64) -> i64 {
        now.saturating_sub(self.pending_since).max(0)
    }

    /// Stale means waiting longer than [`STALE_AFTER_SECS`] with no deferral.
    /// A deferral is its own explanation, so a deferred approval never is.
    pub fn is_stale(&self, now: i64) -> bool {
        self.deferral.is_none() && self.age(now) > STALE_AFTER_SECS
    }

    /// The first instant [`Self::is_stale`] holds, for an undeferred approval
    /// that is not stale yet, so a cached projection knows when to rebuild.
    pub fn stale_from(&self) -> Option<i64> {
        self.deferral
            .is_none()
            .then_some(self.pending_since + STALE_AFTER_SECS + 1)
    }
}

/// Which jobs to look at.
#[derive(Debug, Clone)]
pub enum ApprovalScope {
    Issues(Vec<String>),
    Jobs(Vec<String>),
    Project(String),
}

/// The pending-approval statement, scope clause appended. Exposed to the tests
/// that pin its plan.
const PENDING_SQL: &str = concat!(
    "SELECT j.id, j.issue_id, COALESCE(j.node_name, j.uri_segment), j.uri_segment,
        e.seq, i.number, p.key, a.id, a.output_name, a.version, a.created_at, i.title
   FROM jobs j
   JOIN artifacts a ON a.job_id = j.id
   JOIN issues i ON i.id = j.issue_id
   JOIN projects p ON p.id = i.project_id
   LEFT JOIN executions e ON e.id = j.execution_id
  WHERE ",
    cairn_db::pending_approval_artifact_sql!(),
    "
    AND i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")"
);

const CONDITIONS_SQL: &str = "SELECT id, ask_id, until_json, created_at, fired_at, fired_kind,
        created_by
   FROM ask_conditions
  WHERE ask_kind = 'artifact' AND ask_id IN";

fn scoped_statements(scope: &ApprovalScope) -> Vec<(String, Vec<SqlValue>)> {
    let listed = |column: &str, ids: &[String]| {
        ids.chunks(cairn_db::sql::IN_LIST_CHUNK)
            .map(|chunk| {
                (
                    format!(
                        "{PENDING_SQL} AND {column} IN ({})",
                        cairn_db::sql::placeholders(chunk.len())
                    ),
                    chunk.iter().cloned().map(SqlValue::Text).collect(),
                )
            })
            .collect()
    };
    match scope {
        ApprovalScope::Issues(ids) => listed("j.issue_id", ids),
        ApprovalScope::Jobs(ids) => listed("j.id", ids),
        ApprovalScope::Project(project_id) => vec![(
            format!("{PENDING_SQL} AND j.project_id = ?"),
            vec![SqlValue::Text(project_id.clone())],
        )],
    }
}

/// Every pending approval in `scope`, at most one per job (its newest pending
/// chain), each with its open deferral and its last re-surfacing cause.
pub async fn pending_approvals_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    scope: &ApprovalScope,
) -> DbResult<Vec<PendingApproval>> {
    let mut newest: HashMap<String, (i64, i64, PendingApproval)> = HashMap::new();
    for (sql, params) in scoped_statements(scope) {
        let mut rows = conn.query(&sql, params).await?;
        while let Some(row) = rows.next().await? {
            let job_id = row.text(0)?;
            let segment = row.opt_text(3)?;
            let exec_seq = row.opt_i64(4)?;
            let number = row.i64(5)?;
            let project_key = row.text(6)?;
            let output_name = row.opt_text(8)?;
            let version = row.i64(9)?;
            let created_at = row.i64(10)?;
            let (artifact_uri, node_uri) = match (exec_seq, segment.as_deref()) {
                (Some(seq), Some(segment)) => (
                    cairn_uri::build_node_artifact_uri_named(
                        &project_key,
                        number as i32,
                        seq as i32,
                        segment,
                        output_name.as_deref(),
                    ),
                    cairn_uri::build_job_base_uri(
                        &project_key,
                        number as i32,
                        seq as i32,
                        segment,
                        None,
                    ),
                ),
                _ => {
                    let issue = cairn_uri::build_issue_uri(&project_key, number as i32);
                    (issue.clone(), issue)
                }
            };
            let approval = PendingApproval {
                job_id: job_id.clone(),
                issue_id: row.text(1)?,
                issue_number: number,
                issue_title: row.text(11)?,
                node_name: row.opt_text(2)?.unwrap_or_else(|| "node".to_string()),
                exec_seq,
                artifact_id: row.text(7)?,
                version,
                output_name,
                artifact_uri,
                node_uri,
                pending_since: created_at,
                deferral: None,
                resurfaced_by: None,
            };
            let replaces = newest
                .get(&job_id)
                .is_none_or(|(at, v, _)| (created_at, version) > (*at, *v));
            if replaces {
                newest.insert(job_id, (created_at, version, approval));
            }
        }
    }
    let mut approvals: Vec<PendingApproval> = newest
        .into_values()
        .map(|(_, _, approval)| approval)
        .collect();
    approvals.sort_by(|a, b| (a.pending_since, &a.job_id).cmp(&(b.pending_since, &b.job_id)));
    attach_conditions(conn, &mut approvals).await?;
    Ok(approvals)
}

/// [`pending_approvals_conn`] on its own read.
pub async fn pending_approvals(
    db: &LocalDb,
    scope: ApprovalScope,
) -> DbResult<Vec<PendingApproval>> {
    db.read(move |conn| {
        let scope = scope.clone();
        Box::pin(async move { pending_approvals_conn(conn, &scope).await })
    })
    .await
}

/// The artifact a job's review surface shows, and whether it is the version
/// its gate awaits: the pending version when one waits (whatever was written
/// after it, on any chain), else the job's latest artifact. Write recency never
/// hides an outstanding gate.
pub async fn artifact_for_review(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<(crate::models::Artifact, bool)>, String> {
    let pending = pending_approvals(db, ApprovalScope::Jobs(vec![job_id.to_string()]))
        .await
        .map_err(|error| error.to_string())?
        .into_iter()
        .next();
    if let Some(approval) = pending {
        return cairn_db::artifacts::get(db, &approval.artifact_id)
            .await
            .map(|artifact| Some((artifact, true)));
    }
    Ok(crate::artifacts::queries::get_latest(db, job_id)
        .await?
        .map(|artifact| (artifact, false)))
}

/// The pending approval on one job, if there is one.
pub async fn pending_approval_for_job_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<PendingApproval>> {
    Ok(
        pending_approvals_conn(conn, &ApprovalScope::Jobs(vec![job_id.to_string()]))
            .await?
            .into_iter()
            .next(),
    )
}

async fn attach_conditions(
    conn: &cairn_core_base::storage::TrackedConnection,
    approvals: &mut [PendingApproval],
) -> DbResult<()> {
    if approvals.is_empty() {
        return Ok(());
    }
    let vocabulary = gate_vocabulary();
    let index: HashMap<String, usize> = approvals
        .iter()
        .enumerate()
        .map(|(at, approval)| (approval.artifact_id.clone(), at))
        .collect();
    let ids: Vec<String> = index.keys().cloned().collect();
    for chunk in ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
        let sql = format!(
            "{CONDITIONS_SQL} ({}) ORDER BY created_at ASC, id ASC",
            cairn_db::sql::placeholders(chunk.len())
        );
        let params: Vec<SqlValue> = chunk.iter().cloned().map(SqlValue::Text).collect();
        let mut rows = conn.query(&sql, params).await?;
        while let Some(row) = rows.next().await? {
            let condition_id = row.text(0)?;
            let Some(&at) = index.get(&row.text(1)?) else {
                continue;
            };
            let approval = &mut approvals[at];
            let fired_at = row.opt_i64(4)?;
            match (fired_at, row.opt_text(5)?.as_deref()) {
                (None, _) => {
                    let until = parse_until(&row.text(2)?);
                    approval.deferral = Some(OpenDeferral {
                        condition_id,
                        until_rendered: render_until(&vocabulary, &until),
                        until,
                        created_at: row.i64(3)?,
                        created_by: row.opt_text(6)?,
                    });
                }
                (Some(_), Some("satisfied" | "foreclosed")) => {
                    approval.resurfaced_by = Some(condition_id);
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// Where a gated artifact's review stands, for one reader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReviewState {
    /// Waiting on `approver` since version `version` was published at `since`.
    /// `cleared` is the deferral an older version carried, which publishing a
    /// newer one cleared.
    Awaiting {
        approver: String,
        version: i64,
        since: i64,
        cleared: Option<ClearedDeferral>,
    },
    /// Set aside by `by` at `since` until every clause of `until` holds.
    Deferred {
        by: Option<String>,
        until: String,
        since: i64,
        version: i64,
    },
    /// Version `version` was confirmed at `at`.
    Confirmed { version: i64, at: i64 },
    /// Unconfirmed, and no longer waiting on anyone.
    Closed { version: i64 },
    /// A resume gate's version that its gate owner answered with feedback
    /// instead of confirming: its producer resumed to revise it.
    Answered { version: i64 },
}

/// A deferral on an older version that a newer version's publication cleared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClearedDeferral {
    pub version: i64,
    pub until: String,
}

impl ReviewState {
    /// Whether the version needs a verdict now.
    pub fn is_pending(&self) -> bool {
        matches!(self, Self::Awaiting { .. } | Self::Deferred { .. })
    }

    /// The status line: one sentence, the same wherever it is printed.
    pub fn line(&self) -> String {
        let stamp = |at: i64| crate::clock::stamp(at).unwrap_or_else(|| at.to_string());
        match self {
            Self::Awaiting {
                approver,
                version,
                since,
                cleared,
            } => {
                let cleared = cleared
                    .as_ref()
                    .map(|cleared| {
                        format!(
                            "; the deferral on v{} (until {}) was cleared when a newer version was published",
                            cleared.version, cleared.until
                        )
                    })
                    .unwrap_or_default();
                format!(
                    "Review: awaiting {approver} (v{version}, published {}){cleared}",
                    stamp(*since)
                )
            }
            Self::Deferred {
                by,
                until,
                since,
                version,
            } => {
                let by = match by.as_deref() {
                    Some("operator") => " by the operator".to_string(),
                    Some(by) => format!(" by {by}"),
                    None => String::new(),
                };
                format!(
                    "Review: deferred{by} until {until} (since {}; v{version}). Already handled: no verdict is owed until then.",
                    stamp(*since)
                )
            }
            Self::Confirmed { version, at } => format!(
                "Review: confirmed at {} (v{version}). Already handled: no verdict is owed.",
                stamp(*at)
            ),
            Self::Closed { version } => format!(
                "Review: closed without a verdict (v{version}): its node ended, its issue resolved, or it opened a pull request."
            ),
            Self::Answered { version } => format!(
                "Review: answered with feedback (v{version}); its producer resumed to revise it, and its next version waits for confirmation again."
            ),
        }
    }
}

/// Where `job_id`'s gated artifact stands, or `None` when the job has no gate.
/// `chain` is the artifact name a reader is looking at; another chain's state
/// is not its. A non-pending gate is read from the execution snapshot, so this
/// is for single reads, never a census.
pub async fn review_state_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    chain: Option<&str>,
) -> DbResult<Option<ReviewState>> {
    let shows = |name: Option<&str>| match (chain, name) {
        (Some(shown), Some(name)) => shown == name,
        _ => true,
    };
    if let Some(approval) = pending_approval_for_job_conn(conn, job_id).await? {
        if shows(approval.output_name.as_deref()) {
            let state = match approval.deferral.clone() {
                Some(deferral) => ReviewState::Deferred {
                    by: deferral.created_by,
                    until: deferral.until_rendered,
                    since: deferral.created_at,
                    version: approval.version,
                },
                None => ReviewState::Awaiting {
                    approver: approver_conn(conn, &approval.issue_id).await?,
                    version: approval.version,
                    since: approval.pending_since,
                    cleared: cleared_deferral_conn(conn, &approval).await?,
                },
            };
            return Ok(Some(state));
        }
    }
    if let Some(state) = settled_resume_gate_conn(conn, job_id, chain).await? {
        return Ok(Some(state));
    }
    let Some(gate) = crate::execution::checkpoints::gate_record_conn(conn, job_id).await? else {
        return Ok(None);
    };
    if !shows(gate.chain.as_deref()) {
        return Ok(None);
    }
    Ok(match (gate.confirmed, gate.newest_version) {
        (Some((version, at)), _) => Some(ReviewState::Confirmed { version, at }),
        (None, Some(version)) => Some(ReviewState::Closed { version }),
        (None, None) => None,
    })
}

/// Where a resume gate's newest version stands once nothing waits on it:
/// confirmed, or answered with feedback. `None` when `chain` is not a resume
/// gate (its newest version was not written as one).
async fn settled_resume_gate_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    chain: Option<&str>,
) -> DbResult<Option<ReviewState>> {
    let Some(chain) = chain else {
        return Ok(None);
    };
    let mut rows = conn
        .query(
            "SELECT version, confirmed, updated_at, resumes_producer FROM artifacts
              WHERE job_id = ?1 AND output_name = ?2
              ORDER BY version DESC LIMIT 1",
            cairn_db::turso::params![job_id, chain],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    if row.i64(3)? == 0 {
        return Ok(None);
    }
    let version = row.i64(0)?;
    Ok(Some(if row.i64(1)? != 0 {
        ReviewState::Confirmed {
            version,
            at: row.i64(2)?,
        }
    } else {
        ReviewState::Answered { version }
    }))
}

/// Whom a pending approval waits on, by address.
async fn approver_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<String> {
    use cairn_attention::wakes::GateOwner;
    let (owner, label) = crate::execution::checkpoints::gate_owner_conn(conn, issue_id).await?;
    Ok(match (owner, label) {
        (GateOwner::Operator, _) => "the operator".to_string(),
        (_, Some(label)) => label,
        (_, None) => "this issue's gate owner".to_string(),
    })
}

/// The deferral an older version of `approval`'s chain carried when a newer
/// version was published: its newest condition, when that was still open or
/// was latched `cleared` (the sweep's verdict on a superseded version).
async fn cleared_deferral_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    approval: &PendingApproval,
) -> DbResult<Option<ClearedDeferral>> {
    let mut rows = conn
        .query(
            "SELECT a.version, c.until_json, c.fired_kind
               FROM artifacts a
               JOIN ask_conditions c ON c.ask_kind = 'artifact' AND c.ask_id = a.id
              WHERE a.job_id = ?1 AND a.output_name IS ?2 AND a.version < ?3
              ORDER BY c.created_at DESC, c.id DESC
              LIMIT 1",
            cairn_db::turso::params![
                approval.job_id.as_str(),
                approval.output_name.as_deref(),
                approval.version
            ],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    if !matches!(row.opt_text(2)?.as_deref(), None | Some("cleared")) {
        return Ok(None);
    }
    Ok(Some(ClearedDeferral {
        version: row.i64(0)?,
        until: render_until(&gate_vocabulary(), &parse_until(&row.text(1)?)),
    }))
}

/// A stored `until_json`, as clauses. A row this code wrote is always an array
/// of objects; anything else reads as no clauses rather than failing a census.
pub fn parse_until(until_json: &str) -> Vec<TriggerClause> {
    serde_json::from_str(until_json).unwrap_or_default()
}

/// Clauses as prose, the way the held-execution census renders `after:` gates.
pub fn render_until(
    vocabulary: &crate::execution::gates::vocabulary::GateVocabulary,
    until: &[TriggerClause],
) -> String {
    until
        .iter()
        .map(|clause| vocabulary.render(clause))
        .collect::<Vec<_>>()
        .join(" and ")
}

/// Fixtures this module's tests share with other modules' and crates' tests.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    /// Project `prj`, issue 4 on execution 1 with a planner job (stored
    /// `running`, as 4527's was while its plan waited).
    pub async fn approvals_fixture(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i4','p',4,'Four','active','none',1,1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e4','recipe','i4','p','running',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('j-plan','e4','i4','p','running','planner','Planner',1,1);",
        )
        .await
        .unwrap();
        db
    }

    pub async fn write_plan(db: &LocalDb, id: &str, version: i64, confirmed: i64, at: i64) {
        db.execute(
            "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
             VALUES (?1, 'j-plan', 'plan', '{}', ?2, 'plan', ?3, ?4, ?4)",
            cairn_db::turso::params![id, version, confirmed, at],
        )
        .await
        .unwrap();
    }

    pub async fn query_plan(db: &LocalDb, sql: String, params: Vec<SqlValue>) -> String {
        db.read(move |conn| {
            let sql = format!("EXPLAIN QUERY PLAN {sql}");
            let params = params.clone();
            Box::pin(async move {
                let mut rows = conn.query(&sql, params).await?;
                let mut plan = Vec::new();
                while let Some(row) = rows.next().await? {
                    plan.push(row.text(3)?);
                }
                Ok(plan.join("\n"))
            })
        })
        .await
        .unwrap()
    }

    /// The plan steps that read `alias`, whether Turso names it bare
    /// (`SCAN a …`) or with its table (`SCAN executions AS ex …`).
    pub fn steps_reaching<'a>(plan: &'a str, alias: &str) -> Vec<&'a str> {
        plan.lines()
            .filter(|line| {
                let words: Vec<&str> = line.split_whitespace().collect();
                words.get(1) == Some(&alias)
                    || (words.get(2) == Some(&"AS") && words.get(3) == Some(&alias))
            })
            .collect()
    }

    /// Every plan step that reaches `alias` reads only an index.
    pub fn assert_index_only(plan: &str, aliases: &[&str]) {
        for alias in aliases {
            let steps = steps_reaching(plan, alias);
            assert!(!steps.is_empty(), "no step reaches {alias}:\n{plan}");
            for step in steps {
                assert!(
                    step.contains("COVERING INDEX"),
                    "{alias} is read from its table, which assembles the whole wide row:\n{plan}"
                );
            }
        }
        assert!(!plan.contains("AUTOMATIC"), "{plan}");
    }
}

#[cfg(test)]
pub(crate) mod tests {
    pub use super::testing::*;
    use super::*;
    async fn pending(db: &LocalDb) -> Vec<PendingApproval> {
        pending_approvals(db, ApprovalScope::Issues(vec!["i4".into()]))
            .await
            .unwrap()
    }
    #[tokio::test]
    async fn a_running_planner_with_an_unconfirmed_plan_is_pending() {
        let db = approvals_fixture("approvals-running.db").await;
        write_plan(&db, "a1", 1, 0, 500).await;
        let listed = pending(&db).await;
        assert_eq!(listed.len(), 1, "{listed:#?}");
        let approval = &listed[0];
        assert_eq!(approval.artifact_id, "a1");
        assert_eq!(approval.node_name, "Planner");
        assert_eq!(approval.pending_since, 500);
        assert_eq!(approval.artifact_uri, "cairn://p/prj/4/1/planner/plan");
        assert_eq!(approval.what(), "plan");
        for scope in [
            ApprovalScope::Jobs(vec!["j-plan".into()]),
            ApprovalScope::Project("p".into()),
        ] {
            assert_eq!(pending_approvals(&db, scope).await.unwrap(), listed);
        }
    }
    #[tokio::test]
    async fn the_newest_unconfirmed_version_is_the_one_pending() {
        let db = approvals_fixture("approvals-revised.db").await;
        write_plan(&db, "a1", 1, 0, 500).await;
        write_plan(&db, "a2", 2, 0, 700).await;
        let listed = pending(&db).await;
        assert_eq!(
            listed
                .iter()
                .map(|a| a.artifact_id.as_str())
                .collect::<Vec<_>>(),
            vec!["a2"]
        );
        assert_eq!(listed[0].pending_since, 700, "a revision restarts the wait");
    }
    #[tokio::test]
    async fn nothing_is_pending_once_it_cannot_be_approved() {
        let cases: [(&str, &str); 6] = [
            ("confirmed", "UPDATE artifacts SET confirmed = 1"),
            (
                "a confirmed later version",
                "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
                 VALUES ('a9', 'j-plan', 'plan', '{}', 2, 'plan', 1, 900, 900)",
            ),
            ("the job ended", "UPDATE jobs SET status = 'complete'"),
            ("the issue merged", "UPDATE issues SET status = 'merged'"),
            (
                "the job owns a PR",
                "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
                 VALUES ('mr', 'j-plan', 'p', 'i4', 'T', 'b', 'main', 'open', 1, 1)",
            ),
            ("a task job", "UPDATE jobs SET parent_job_id = 'j-plan'"),
        ];
        for (index, (case, sql)) in cases.into_iter().enumerate() {
            let db = approvals_fixture(&format!("approvals-not-pending-{index}.db")).await;
            write_plan(&db, "a1", 1, 0, 500).await;
            db.execute(sql, ()).await.unwrap();
            assert!(pending(&db).await.is_empty(), "{case}");
        }
    }
    /// A legacy chain with no `output_name` (openpnp-mcp/5's plan): only its
    /// newest version is pending, and confirming that one settles it.
    #[tokio::test]
    async fn an_unnamed_legacy_chain_is_pending_only_at_its_newest_version() {
        let db = approvals_fixture("approvals-unnamed.db").await;
        for (id, version, at) in [("u1", 1, 500), ("u2", 2, 600)] {
            db.execute(
                "INSERT INTO artifacts(id, job_id, artifact_type, data, version, confirmed, created_at, updated_at)
                 VALUES (?1, 'j-plan', 'plan', '{}', ?2, 0, ?3, ?3)",
                cairn_db::turso::params![id, version, at],
            )
            .await
            .unwrap();
        }
        let listed = pending(&db).await;
        assert_eq!(
            listed
                .iter()
                .map(|a| a.artifact_id.as_str())
                .collect::<Vec<_>>(),
            vec!["u2"]
        );
        db.execute("UPDATE artifacts SET confirmed = 1 WHERE id = 'u2'", ())
            .await
            .unwrap();
        assert!(
            pending(&db).await.is_empty(),
            "the older version is not pending"
        );
    }
    #[tokio::test]
    async fn stale_is_a_week_undeferred() {
        let db = approvals_fixture("approvals-stale.db").await;
        write_plan(&db, "a1", 1, 0, 0).await;
        let approval = pending(&db).await.remove(0);
        assert!(!approval.is_stale(STALE_AFTER_SECS));
        assert!(approval.is_stale(STALE_AFTER_SECS + 1));
        assert_eq!(approval.stale_from(), Some(STALE_AFTER_SECS + 1));
        let deferred = PendingApproval {
            deferral: Some(OpenDeferral {
                condition_id: "c".into(),
                until: Vec::new(),
                until_rendered: String::new(),
                created_at: 0,
                created_by: None,
            }),
            ..approval
        };
        assert!(!deferred.is_stale(10 * STALE_AFTER_SECS));
        assert_eq!(deferred.stale_from(), None);
    }
    /// The issue needs approval exactly when this census lists one, because
    /// both read `cairn_db::pending_approval_artifact_sql!`. A blocked job
    /// that waits on its own agent (a missing output, a task's return) rests
    /// idle. The one deliberate asymmetry is an open merge request: the issue
    /// arm counts it as an approval the census does not model.
    #[tokio::test]
    async fn the_issue_needs_approval_exactly_when_the_census_lists_one() {
        const PLAN: &str = "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
             VALUES ('a1', 'j-plan', 'plan', '{}', 1, 'plan', 0, 500, 500);";
        const GATE: &str = "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('s','j-plan','claude','open',1,1,1);
             INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
               VALUES('r','p','j-plan','s','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t','s','r','j-plan',1,'yielded','initial',1,1);
             INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, resumes_producer, created_at, updated_at)
               VALUES ('g1','j-plan','proposal','{}',1,'proposal',0,1,500,500);
             INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
               VALUES('w','j-plan','r','s','t','call','{\"output_name\":\"proposal\",\"version\":1}','pending',1,'artifact_gate');";
        const REOPENED: &str = "a reopened resume gate on a job owning an open PR";
        const OPEN_MR: &str = "an unconfirmed plan on a job owning an open PR";
        const CREATE_PR: &str = "UPDATE jobs SET status = 'idle', delivery_lifecycle = 1;
             INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
               VALUES ('pr1', 'j-plan', 'create-pr', '{}', 1, 'create-pr', 1, 500, 500);";
        const PUBLISHED: &str =
            "an Idle delivery builder whose auto-confirmed create-pr opened its PR";
        const OPEN_PR: &str = "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
               VALUES ('mr', 'j-plan', 'p', 'i4', 'T', 'b', 'main', 'open', 1, 1);
             INSERT INTO action_runs(id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, created_at, parent_job_id)
               VALUES ('ar-pr', 'e4', 'pr', 'builtin:pr', 'i4', 'p', 'blocked', 2, 'j-plan');";
        let queue_entry = |state: &str, owner: &str| {
            format!(
                "INSERT INTO merge_queue_entries(id, project_id, issue_id, branch, head_sha, authorization_ref,
                   priority, risk_tier, checked_in_at_ms, first_checked_in_at_ms, state, state_since_ms,
                   updated_ms, owner_batch_id)
                 VALUES ('q', 'p', 'i4', 'b', 'h', 'auth', 'normal', 'ordinary', 1, 1, '{state}', 1, 1, {owner});"
            )
        };
        const DEFERRAL: &str = "INSERT INTO ask_conditions(id, ask_kind, ask_id, job_id, issue_id, effect, until_json, created_at)
               VALUES ('c', 'artifact', 'a1', 'j-plan', 'i4', 'resurface', '[]', 600);";
        const DEFERRED: &str = "an unconfirmed plan its approver deferred";
        const EJECTED: &str = "an open PR the merge queue ejected";
        let cases: [(&str, String, &str); 18] = [
            (DEFERRED, format!("{PLAN} {DEFERRAL}"), "none"),
            (
                "an unconfirmed plan whose deferral fired",
                format!("{PLAN} {DEFERRAL} UPDATE ask_conditions SET fired_at = 700, fired_kind = 'satisfied';"),
                "needs_approval",
            ),
            (
                "a deferral on an older version of a revised plan",
                format!(
                    "{PLAN} {DEFERRAL} INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
                       VALUES ('a2', 'j-plan', 'plan', '{{}}', 2, 'plan', 0, 700, 700);"
                ),
                "needs_approval",
            ),
            (
                "an open PR queued in the merge queue",
                format!("{CREATE_PR} {OPEN_PR} {}", queue_entry("queued", "NULL")),
                "idle",
            ),
            (
                "an open PR batched in the merge queue",
                format!("{CREATE_PR} {OPEN_PR} {}", queue_entry("batched", "'batch'")),
                "idle",
            ),
            (
                EJECTED,
                format!("{CREATE_PR} {OPEN_PR} {}", queue_entry("ejected", "NULL")),
                "needs_approval",
            ),
            (
                "an Idle delivery builder's auto-confirmed create-pr",
                CREATE_PR.to_string(),
                "idle",
            ),
            (
                PUBLISHED,
                format!(
                    "{CREATE_PR} INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
                       VALUES ('mr', 'j-plan', 'p', 'i4', 'T', 'b', 'main', 'open', 1, 1);"
                ),
                "needs_approval",
            ),
            (
                "blocked on an unconfirmed plan",
                format!("{PLAN} UPDATE jobs SET status = 'blocked';"),
                "needs_approval",
            ),
            (
                "running a turn with an unconfirmed plan",
                PLAN.to_string(),
                "needs_approval",
            ),
            (
                "running on a parked resume gate",
                GATE.to_string(),
                "needs_approval",
            ),
            (
                "a resume gate whose wait was answered",
                format!("{GATE} UPDATE agent_waits SET state = 'resolved';"),
                "none",
            ),
            (
                "v1 unconfirmed under a confirmed v2",
                format!(
                    "{PLAN} INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
                       VALUES ('a2', 'j-plan', 'plan', '{{}}', 2, 'plan', 1, 600, 600);"
                ),
                "none",
            ),
            (
                "confirmed and complete",
                format!(
                    "{PLAN} UPDATE artifacts SET confirmed = 1; UPDATE jobs SET status = 'complete';"
                ),
                "none",
            ),
            (
                "blocked on a missing output",
                "UPDATE jobs SET status = 'blocked';".to_string(),
                "idle",
            ),
            (
                "a blocked task job owing its return",
                format!("{PLAN} UPDATE jobs SET status = 'blocked', parent_job_id = 'j-plan';"),
                "idle",
            ),
            (
                OPEN_MR,
                format!(
                    "{PLAN} INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
                       VALUES ('mr', 'j-plan', 'p', 'i4', 'T', 'b', 'main', 'open', 1, 1);"
                ),
                "needs_approval",
            ),
            (
                REOPENED,
                format!(
                    r#"{PLAN} {GATE}
                       INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
                         VALUES ('mr', 'j-plan', 'p', 'i4', 'T', 'b', 'main', 'open', 1, 1);
                       INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, resumes_producer, created_at, updated_at)
                         VALUES ('g2','j-plan','proposal','{{}}',2,'proposal',0,1,600,600);
                       UPDATE agent_waits SET condition_json = '{{"output_name":"proposal","version":2}}';"#
                ),
                "needs_approval",
            ),
        ];
        for (index, (case, setup, expected)) in cases.into_iter().enumerate() {
            let db = approvals_fixture(&format!("approvals-parity-{index}.db")).await;
            db.execute_script(setup).await.unwrap();
            db.write(|conn| {
                Box::pin(async move {
                    crate::transitions::outcome::recompute_issue_status_conn(conn, "i4").await
                })
            })
            .await
            .unwrap();
            let attention = db
                .query_opt_text("SELECT attention FROM issues WHERE id = 'i4'", ())
                .await
                .unwrap()
                .unwrap();
            let approvals = pending(&db).await;
            if case == REOPENED {
                assert_eq!(approvals.iter().map(|a| a.version).collect::<Vec<_>>(), [2]);
                let (lookup, state) = db
                    .read(|conn| {
                        Box::pin(async move {
                            Ok((
                                pending_approval_for_job_conn(conn, "j-plan").await?,
                                review_state_conn(conn, "j-plan", Some("proposal")).await?,
                            ))
                        })
                    })
                    .await
                    .unwrap();
                assert_eq!(lookup.unwrap().version, 2);
                assert!(
                    matches!(state, Some(ReviewState::Awaiting { version: 2, .. })),
                    "{state:?}"
                );
            }
            let listed = !approvals.is_empty();
            assert_eq!(attention, expected, "{case}");
            if case == OPEN_MR || case == PUBLISHED || case == EJECTED {
                assert!(!listed, "a PR's lifecycle is its own approval: {case}");
            } else if case == DEFERRED {
                assert!(listed, "the census still lists a deferred approval");
                assert!(approvals[0].deferral.is_some(), "{approvals:#?}");
            } else {
                assert_eq!(listed, attention == "needs_approval", "{case}");
            }
        }
    }
    #[tokio::test]
    async fn queue_entry_activity_recomputes_the_issue_attention() {
        use cairn_db::storage::merge_queue::{
            self as mq, BatchAssembly, BatchPurpose, BatchState, BatchTransition, CheckIn,
            EntryDisposition, EntryPriority, Fenced, NewBatch, NewEntry, Pool, RiskTier,
            WithdrawReason,
        };
        crate::orchestrator::merge_queue::install_issue_projection();
        let db = approvals_fixture("approvals-queue-activity.db").await;
        db.execute_script(
            "UPDATE jobs SET status = 'idle';
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
               VALUES ('mr', 'j-plan', 'p', 'i4', 'T', 'b', 'main', 'open', 1, 1);
             INSERT INTO action_runs(id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, created_at, parent_job_id)
               VALUES ('ar-pr', 'e4', 'pr', 'builtin:pr', 'i4', 'p', 'blocked', 2, 'j-plan');",
        )
        .await
        .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                crate::transitions::outcome::recompute_issue_status_conn(conn, "i4").await
            })
        })
        .await
        .unwrap();
        let attention = || async {
            db.query_opt_text("SELECT attention FROM issues WHERE id = 'i4'", ())
                .await
                .unwrap()
                .unwrap()
        };
        assert_eq!(attention().await, "needs_approval");
        let new = NewEntry {
            project_id: "p".into(),
            issue_id: "i4".into(),
            branch: "b".into(),
            head_sha: "h".into(),
            authorization_ref: "auth".into(),
            priority: EntryPriority::Ordinary,
            risk_tier: RiskTier::Ordinary,
            risk_reason: None,
            scope_json: None,
            reentry_of: None,
            fix_round: 0,
            publication_id: None,
            execution_id: None,
            node_id: None,
            submission_id: None,
            precondition: None,
            now_ms: 1,
        };
        let CheckIn::Inserted(landing) = mq::check_in(&db, &new).await.unwrap() else {
            panic!("check in")
        };
        assert_eq!(attention().await, "idle", "a queued PR needs no approval");
        let BatchAssembly::Created(batch) = mq::create_batch(
            &db,
            &NewBatch {
                project_id: "p".into(),
                pool: Pool::H,
                purpose: BatchPurpose::Ordinary,
                parent_batch_id: None,
                incident_ref: None,
                base_sha: "base".into(),
                entry_ids: vec![landing.clone()],
                now_ms: 2,
            },
        )
        .await
        .unwrap() else {
            panic!("batch")
        };
        mq::seal_candidate(&db, &batch, 0, "cand", "tree", "{}", 3)
            .await
            .unwrap();
        let step = |generation, to, entries| BatchTransition {
            batch_id: batch.clone(),
            expected_generation: generation,
            to,
            wait: None,
            reason: None,
            entries,
            outbox: Vec::new(),
            incident: None,
            now_ms: 4,
        };
        mq::transition_batch(&db, &step(1, BatchState::Running, Vec::new()))
            .await
            .unwrap();
        let landed = step(
            2,
            BatchState::Landed,
            vec![(landing, EntryDisposition::Landed)],
        );
        assert_eq!(
            mq::transition_batch(&db, &landed).await.unwrap(),
            Fenced::Applied { generation: 3 }
        );
        assert_eq!(
            attention().await,
            "idle",
            "landing leaves the PR to its own resolution"
        );
        let CheckIn::Inserted(entry) = mq::check_in(&db, &new).await.unwrap() else {
            panic!("check in again")
        };
        assert_eq!(attention().await, "idle");
        mq::withdraw(&db, &entry, WithdrawReason::FilerRequested, 5)
            .await
            .unwrap();
        assert_eq!(
            attention().await,
            "needs_approval",
            "out of the queue again"
        );
    }
    /// The loader runs on every census, notification rebuild and affordance
    /// render, so it must never read an artifact row (cairn/5894: a row read
    /// assembles the row's `data`). Every scope's plan is index-only on both
    /// artifact aliases.
    #[tokio::test]
    async fn the_pending_approval_reads_never_touch_an_artifact_row() {
        let db = approvals_fixture("approvals-plan.db").await;
        for scope in [
            ApprovalScope::Issues(vec!["i4".into(), "i5".into()]),
            ApprovalScope::Jobs(vec!["j-plan".into()]),
            ApprovalScope::Project("p".into()),
        ] {
            for (sql, params) in scoped_statements(&scope) {
                let plan = query_plan(&db, sql, params).await;
                assert!(
                    plan.contains("idx_artifacts_awaiting_confirmation"),
                    "{scope:?}:\n{plan}"
                );
                assert!(
                    !plan.contains("SCAN j") && !plan.contains("SCAN a"),
                    "{scope:?}:\n{plan}"
                );
            }
        }
        let plan = query_plan(
            &db,
            format!("{CONDITIONS_SQL} (?, ?) ORDER BY created_at ASC, id ASC"),
            vec![SqlValue::Text("a".into()), SqlValue::Text("b".into())],
        )
        .await;
        assert!(plan.contains("idx_ask_conditions_ask"), "{plan}");
        assert!(!plan.contains("SCAN ask_conditions"), "{plan}");
    }
    /// The executions step is one primary-key seek per pending approval. It is
    /// index-only once cairn/5894's `idx_executions_hold_facts` (keyed by id,
    /// carrying `seq`) exists, applied here with that migration's exact DDL.
    #[tokio::test]
    async fn the_execution_seq_is_index_only_under_the_hold_facts_index() {
        let db = approvals_fixture("approvals-plan-executions.db").await;
        let pinned = query_plan(
            &db,
            scoped_statements(&ApprovalScope::Jobs(vec!["j-plan".into()]))
                .remove(0)
                .0,
            vec![SqlValue::Text("j-plan".into())],
        )
        .await;
        assert!(!pinned.contains("SCAN e"), "{pinned}");
        db.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_executions_hold_facts
                ON executions(id, issue_id, seq, lifecycle, released_at, runner_device_id,
                              release_override_json)",
        )
        .await
        .unwrap();
        for scope in [
            ApprovalScope::Issues(vec!["i4".into()]),
            ApprovalScope::Jobs(vec!["j-plan".into()]),
            ApprovalScope::Project("p".into()),
        ] {
            for (sql, params) in scoped_statements(&scope) {
                let plan = query_plan(&db, sql, params).await;
                assert_index_only(&plan, &["a", "n", "u", "e"]);
            }
        }
    }
}
