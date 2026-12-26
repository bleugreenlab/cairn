use std::collections::HashMap;

use cairn_db::turso::Value as SqlValue;

use crate::execution::gates::authoring::gate_vocabulary;
use crate::routes::TriggerClause;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

pub const STALE_AFTER_SECS: i64 = 7 * 86_400;

pub const ASK_KIND_ARTIFACT: &str = "artifact";

#[derive(Debug, Clone, PartialEq)]
pub struct OpenDeferral {
    pub condition_id: String,
    pub until: Vec<TriggerClause>,
    pub until_rendered: String,
    pub created_at: i64,
    pub created_by: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PendingApproval {
    pub job_id: String,
    pub issue_id: String,
    pub issue_number: i64,
    pub issue_title: String,
    pub node_name: String,
    pub exec_seq: Option<i64>,
    pub artifact_id: String,
    pub version: i64,
    pub output_name: Option<String>,
    pub artifact_uri: String,
    pub node_uri: String,
    pub pending_since: i64,
    pub deferral: Option<OpenDeferral>,
    pub resurfaced_by: Option<String>,
}

impl PendingApproval {
    pub fn what(&self) -> &str {
        self.output_name.as_deref().unwrap_or("output")
    }

    pub fn age(&self, now: i64) -> i64 {
        now.saturating_sub(self.pending_since).max(0)
    }

    pub fn is_stale(&self, now: i64) -> bool {
        self.deferral.is_none() && self.age(now) > STALE_AFTER_SECS
    }

    pub fn stale_from(&self) -> Option<i64> {
        self.deferral
            .is_none()
            .then_some(self.pending_since + STALE_AFTER_SECS + 1)
    }
}

#[derive(Debug, Clone)]
pub enum ApprovalScope {
    Issues(Vec<String>),
    Jobs(Vec<String>),
    Project(String),
}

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

#[doc(hidden)]
pub const CONDITIONS_SQL: &str = "SELECT id, ask_id, until_json, created_at, fired_at, fired_kind,
        created_by
   FROM ask_conditions
  WHERE ask_kind = 'artifact' AND ask_id IN";

#[doc(hidden)]
pub fn scoped_statements(scope: &ApprovalScope) -> Vec<(String, Vec<SqlValue>)> {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReviewState {
    Awaiting {
        approver: String,
        version: i64,
        since: i64,
        cleared: Option<ClearedDeferral>,
    },
    Deferred {
        by: Option<String>,
        until: String,
        since: i64,
        version: i64,
    },
    Confirmed {
        version: i64,
        at: i64,
    },
    Closed {
        version: i64,
    },
    Answered {
        version: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClearedDeferral {
    pub version: i64,
    pub until: String,
}

impl ReviewState {
    pub fn is_pending(&self) -> bool {
        matches!(self, Self::Awaiting { .. } | Self::Deferred { .. })
    }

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

pub fn parse_until(until_json: &str) -> Vec<TriggerClause> {
    serde_json::from_str(until_json).unwrap_or_default()
}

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

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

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

    pub fn steps_reaching<'a>(plan: &'a str, alias: &str) -> Vec<&'a str> {
        plan.lines()
            .filter(|line| {
                let words: Vec<&str> = line.split_whitespace().collect();
                words.get(1) == Some(&alias)
                    || (words.get(2) == Some(&"AS") && words.get(3) == Some(&alias))
            })
            .collect()
    }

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
