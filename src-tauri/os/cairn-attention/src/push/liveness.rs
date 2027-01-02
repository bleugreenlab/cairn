use std::collections::{HashMap, HashSet};

use cairn_db::sql::placeholders;
use cairn_db::turso::{params, Value};
use cairn_domain::Wake;
use cairn_uri::parse_uri;

use crate::storage::{DbError, DbResult, LocalDb, RowExt};

use super::enqueue::issue_uri_of_push_key;
use super::model::Push;

pub async fn lazy_resolve_live(db: &LocalDb, push: &Push) -> DbResult<bool> {
    Ok(resolve_live(db, std::slice::from_ref(push)).await?[0])
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Referent {
    Review,
    Question,
    Permission,
    Resolution,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Subject {
    referent: Referent,
    project_key: String,
    number: i32,
}

fn subject_of(key: &str, content_ref: &str) -> Option<Subject> {
    let prefix = key.split_once(':').map(|(p, _)| p).unwrap_or(key);
    let referent = match prefix {
        "review" => Referent::Review,
        "question" => Referent::Question,
        "permission" => Referent::Permission,
        "resolved" => Referent::Resolution,
        _ => return None,
    };
    let parsed = parse_uri(content_ref)?;
    let project_key = parsed.project().map(cairn_uri::canonical_project)?;
    let number = parsed.issue_number()?;
    Some(Subject {
        referent,
        project_key,
        number,
    })
}

pub(crate) fn push_subject_issue(key: &str, content_ref: &str) -> Option<(String, i32)> {
    subject_of(key, content_ref).map(|subject| (subject.project_key, subject.number))
}

fn text_params(values: &[String]) -> Vec<Value> {
    values.iter().cloned().map(Value::Text).collect()
}

// WHY: no project-key predicate: with one, the planner loads every issue of the
// named projects. The key is matched in Rust.
pub(super) fn subject_issues_sql(numbers: usize) -> String {
    format!(
        "SELECT p.key, i.number, i.id, i.status
           FROM issues i JOIN projects p ON p.id = i.project_id
          WHERE i.number IN ({})",
        placeholders(numbers)
    )
}

pub(super) fn review_merge_requests_sql(issues: usize) -> String {
    format!(
        "SELECT issue_id, status, opened_at, job_id FROM merge_requests WHERE issue_id IN ({})",
        placeholders(issues)
    )
}

// WHY: no artifact_type predicate: with one, Turso drives from
// idx_artifacts_type; the join must stay driven from jobs(issue_id).
pub(super) fn review_artifact_facts_sql(issues: usize) -> String {
    format!(
        "SELECT j.issue_id, a.artifact_type, a.confirmed, a.created_at, a.job_id,
                j.parent_job_id
           FROM jobs j JOIN artifacts a ON a.job_id = j.id
          WHERE j.issue_id IN ({})
            AND NOT EXISTS (
                SELECT 1 FROM artifacts newer INDEXED BY idx_artifacts_output_job_version
                 WHERE newer.job_id = a.job_id
                   AND newer.output_name IS a.output_name
                   AND newer.version > a.version
            )",
        placeholders(issues)
    )
}

// WHY: these strings are the CHECK vocabulary of migration 0196; a new reason
// needs a migration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetirementReason {
    QueuePlacementSettled,
    ReviewResolved,
    QuestionResolved,
    PermissionResolved,
}

impl RetirementReason {
    pub fn as_str(self) -> &'static str {
        match self {
            RetirementReason::QueuePlacementSettled => "queue_placement_settled",
            RetirementReason::ReviewResolved => "review_resolved",
            RetirementReason::QuestionResolved => "question_resolved",
            RetirementReason::PermissionResolved => "permission_resolved",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Live,
    Suspended,
    Terminal(RetirementReason),
}

impl Verdict {
    pub fn is_live(self) -> bool {
        matches!(self, Verdict::Live)
    }

    pub fn retirement_reason(self) -> Option<RetirementReason> {
        match self {
            Verdict::Terminal(reason) => Some(reason),
            Verdict::Live | Verdict::Suspended => None,
        }
    }
}

pub async fn resolve_live(db: &LocalDb, pushes: &[Push]) -> DbResult<Vec<bool>> {
    Ok(resolve_verdicts(db, pushes)
        .await?
        .into_iter()
        .map(Verdict::is_live)
        .collect())
}

pub async fn resolve_verdicts(db: &LocalDb, pushes: &[Push]) -> DbResult<Vec<Verdict>> {
    let refs: Vec<(&str, &str)> = pushes
        .iter()
        .map(|push| (push.key.as_str(), push.content_ref.as_str()))
        .collect();
    resolve_verdict_refs(db, &refs).await
}

pub async fn resolve_live_refs(db: &LocalDb, refs: &[(&str, &str)]) -> DbResult<Vec<bool>> {
    Ok(resolve_verdict_refs(db, refs)
        .await?
        .into_iter()
        .map(Verdict::is_live)
        .collect())
}

pub(super) fn pushes_for_keys_sql(keys: usize) -> String {
    format!(
        "SELECT ap.\"key\", ap.recipient, ap.wake, ap.created_at
           FROM attention_pushes ap
          WHERE ap.\"key\" IN ({}) AND ap.retired_at IS NULL",
        placeholders(keys)
    )
}

pub async fn asks_held_by_agent(db: &LocalDb, keys: &[&str]) -> DbResult<HashMap<String, i64>> {
    // WHY: push rows store canonical keys, so a raw key matches nothing.
    let canonical: Vec<String> = keys
        .iter()
        .map(|key| cairn_uri::canonicalize_uri_identity(key))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    if canonical.is_empty() {
        return Ok(HashMap::new());
    }

    let sql = pushes_for_keys_sql(canonical.len());
    let binds = text_params(&canonical);
    let rows: Vec<(String, String, String, i64)> = db
        .read(move |conn| {
            let sql = sql.clone();
            let binds = binds.clone();
            Box::pin(async move {
                let mut rows = conn.query(&sql, binds).await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)?));
                }
                Ok(out)
            })
        })
        .await?;

    let candidates: Vec<(String, String, i64)> = rows
        .into_iter()
        .filter(|(_, _, wake, _)| wake.as_str() != Wake::Passive.as_str())
        .map(|(key, recipient, _, created_at)| (key, recipient, created_at))
        .collect();
    if candidates.is_empty() {
        return Ok(HashMap::new());
    }

    let recipients: Vec<String> = candidates
        .iter()
        .map(|(_, recipient, _)| recipient.clone())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let answerable = answerable_recipients(db, &recipients).await?;

    let mut held: HashMap<String, i64> = HashMap::new();
    let mut stood_down: HashMap<(String, String, String), bool> = HashMap::new();
    for (key, recipient, created_at) in candidates {
        if !answerable.contains(&recipient) {
            continue;
        }
        let (Some(issue_uri), Some((fact_kind, _))) =
            (issue_uri_of_push_key(&key), key.split_once(':'))
        else {
            continue;
        };
        let scope = (recipient.clone(), issue_uri.clone(), fact_kind.to_string());
        let stood = match stood_down.get(&scope) {
            Some(known) => *known,
            None => {
                let known =
                    crate::wakes::issue_watch_stood_down(db, &recipient, &issue_uri, fact_kind)
                        .await
                        .map_err(DbError::Row)?;
                stood_down.insert(scope, known);
                known
            }
        };
        if stood {
            continue;
        }
        held.entry(key)
            .and_modify(|held_since| *held_since = (*held_since).min(created_at))
            .or_insert(created_at);
    }
    Ok(held)
}

async fn answerable_recipients(db: &LocalDb, recipients: &[String]) -> DbResult<HashSet<String>> {
    let sql = format!(
        "SELECT id, status FROM jobs WHERE id IN ({})",
        placeholders(recipients.len())
    );
    let binds = text_params(recipients);
    let statuses: Vec<(String, String)> = db
        .read(move |conn| {
            let sql = sql.clone();
            let binds = binds.clone();
            Box::pin(async move {
                let mut rows = conn.query(&sql, binds).await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push((row.text(0)?, row.text(1)?));
                }
                Ok(out)
            })
        })
        .await?;

    let mut answerable = HashSet::new();
    for (id, status) in statuses {
        if crate::wakes::job_is_terminal(&status) {
            continue;
        }
        if cairn_db::lineage::is_dormant_thread_session(db, &id).await {
            continue;
        }
        answerable.insert(id);
    }
    Ok(answerable)
}

pub async fn resolve_verdict_refs(db: &LocalDb, refs: &[(&str, &str)]) -> DbResult<Vec<Verdict>> {
    let subjects: Vec<Option<Subject>> = refs
        .iter()
        .map(|(key, content_ref)| subject_of(key, content_ref))
        .collect();
    let distinct: Vec<Subject> = subjects
        .iter()
        .flatten()
        .cloned()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    if distinct.is_empty() {
        return Ok(vec![Verdict::Live; refs.len()]);
    }
    let resolved = resolve_subjects(db, &distinct).await?;
    Ok(subjects
        .iter()
        .map(|subject| match subject {
            None => Verdict::Live,
            Some(subject) => resolved.get(subject).copied().unwrap_or(Verdict::Live),
        })
        .collect())
}

async fn resolve_subjects(
    db: &LocalDb,
    subjects: &[Subject],
) -> DbResult<HashMap<Subject, Verdict>> {
    let project_keys: HashSet<String> = subjects
        .iter()
        .map(|subject| subject.project_key.clone())
        .collect();
    let numbers: Vec<i64> = subjects
        .iter()
        .map(|subject| subject.number as i64)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let subjects = subjects.to_vec();

    db.read(move |conn| {
        let subjects = subjects.clone();
        let project_keys = project_keys.clone();
        let numbers = numbers.clone();
        Box::pin(async move {
            let sql = subject_issues_sql(numbers.len());
            let binds: Vec<Value> = numbers.iter().copied().map(Value::Integer).collect();
            let mut issue_id_of: HashMap<(String, i32), String> = HashMap::new();
            let mut terminal: HashSet<String> = HashSet::new();
            let mut resolved: HashSet<String> = HashSet::new();
            let mut rows = conn.query(&sql, binds).await?;
            while let Some(row) = rows.next().await? {
                let project_key = cairn_uri::canonical_project(row.text(0)?);
                if !project_keys.contains(&project_key) {
                    continue;
                }
                let number = row.i64(1)? as i32;
                let issue_id = row.text(2)?;
                let status = row
                    .opt_text(3)?
                    .and_then(|status| status.parse::<crate::models::IssueStatus>().ok());
                if status.as_ref().is_some_and(|status| status.is_terminal()) {
                    terminal.insert(issue_id.clone());
                }
                if status.as_ref().is_some_and(|status| status.is_finished()) {
                    resolved.insert(issue_id.clone());
                }
                issue_id_of.insert((project_key, number), issue_id);
            }

            let ids_for = |referent: Referent| -> Vec<String> {
                subjects
                    .iter()
                    .filter(|subject| subject.referent == referent)
                    .filter_map(|subject| {
                        issue_id_of.get(&(subject.project_key.clone(), subject.number))
                    })
                    .cloned()
                    .collect::<HashSet<_>>()
                    .into_iter()
                    .collect()
            };

            let review_ids = ids_for(Referent::Review);
            let mut open_mr = HashSet::new();
            let mut any_mr = HashSet::new();
            let mut newest_mr_opened_at: HashMap<String, i64> = HashMap::new();
            // WHY: `merge_requests.job_id` is unique (`idx_mr_job`), so a job
            // opened one PR or none.
            let mut jobs_with_mr: HashSet<String> = HashSet::new();
            let mut unconfirmed_output = HashSet::new();
            let mut any_output = HashSet::new();
            let mut create_pr = HashSet::new();
            let mut create_pr_awaiting_mr = HashSet::new();
            if !review_ids.is_empty() {
                let sql = review_merge_requests_sql(review_ids.len());
                let mut rows = conn.query(&sql, text_params(&review_ids)).await?;
                while let Some(row) = rows.next().await? {
                    let issue_id = row.text(0)?;
                    if matches!(row.opt_text(1)?.as_deref(), Some(status)
                        if status != "merged" && status != "closed")
                    {
                        open_mr.insert(issue_id.clone());
                    }
                    if let Some(opened_at) = row.opt_i64(2)? {
                        newest_mr_opened_at
                            .entry(issue_id.clone())
                            .and_modify(|newest| *newest = (*newest).max(opened_at))
                            .or_insert(opened_at);
                    }
                    if let Some(job_id) = row.opt_text(3)? {
                        jobs_with_mr.insert(job_id);
                    }
                    any_mr.insert(issue_id);
                }

                let sql = review_artifact_facts_sql(review_ids.len());
                let mut rows = conn.query(&sql, text_params(&review_ids)).await?;
                while let Some(row) = rows.next().await? {
                    let issue_id = row.text(0)?;
                    match row.text(1)?.as_str() {
                        "create-pr" => {
                            let newest_mr =
                                newest_mr_opened_at.get(&issue_id).copied().unwrap_or(0);
                            let newer_than_newest_mr = row
                                .opt_i64(3)?
                                .is_some_and(|created_at| created_at > newest_mr);
                            let job_has_mr = jobs_with_mr.contains(&row.text(4)?);
                            if newer_than_newest_mr && !job_has_mr {
                                create_pr_awaiting_mr.insert(issue_id.clone());
                            }
                            create_pr.insert(issue_id);
                        }
                        _ if row.opt_text(5)?.is_none() => {
                            // WHY: delegated returns may be stored unconfirmed,
                            // so only top-level heads hold a review open.
                            if row.opt_i64(2)? == Some(0) {
                                unconfirmed_output.insert(issue_id.clone());
                            }
                            any_output.insert(issue_id);
                        }
                        _ => {}
                    }
                }
            }

            let question_ids = ids_for(Referent::Question);
            let mut open_question = HashSet::new();
            let mut any_question = HashSet::new();
            if !question_ids.is_empty() {
                let sql = format!(
                    "SELECT r.issue_id, p.response IS NULL AND p.withdrawn_at IS NULL
                       FROM runs r JOIN prompts p ON p.run_id = r.id
                      WHERE r.issue_id IN ({})",
                    placeholders(question_ids.len())
                );
                let mut rows = conn.query(&sql, text_params(&question_ids)).await?;
                while let Some(row) = rows.next().await? {
                    let issue_id = row.text(0)?;
                    if row.i64(1)? != 0 {
                        open_question.insert(issue_id.clone());
                    }
                    any_question.insert(issue_id);
                }
            }
            let permission_ids = ids_for(Referent::Permission);
            let mut open_permission = HashSet::new();
            let mut any_permission = HashSet::new();
            if !permission_ids.is_empty() {
                let sql = format!(
                    "SELECT r.issue_id, pr.status FROM runs r
                       JOIN permission_requests pr ON pr.run_id = r.id
                      WHERE r.issue_id IN ({})",
                    placeholders(permission_ids.len())
                );
                let mut rows = conn.query(&sql, text_params(&permission_ids)).await?;
                while let Some(row) = rows.next().await? {
                    let issue_id = row.text(0)?;
                    if row.opt_text(1)?.as_deref() == Some("pending") {
                        open_permission.insert(issue_id.clone());
                    }
                    any_permission.insert(issue_id);
                }
            }

            let mut out = HashMap::with_capacity(subjects.len());
            for subject in &subjects {
                let Some(issue_id) =
                    issue_id_of.get(&(subject.project_key.clone(), subject.number))
                else {
                    out.insert(subject.clone(), Verdict::Live);
                    continue;
                };
                let verdict = match subject.referent {
                    Referent::Review if resolved.contains(issue_id) => {
                        Verdict::Terminal(RetirementReason::ReviewResolved)
                    }
                    Referent::Review => {
                        if open_mr.contains(issue_id)
                            || unconfirmed_output.contains(issue_id)
                            || (create_pr.contains(issue_id) && !any_mr.contains(issue_id))
                        {
                            Verdict::Live
                        } else if create_pr_awaiting_mr.contains(issue_id) {
                            Verdict::Suspended
                        } else if any_mr.contains(issue_id) || any_output.contains(issue_id) {
                            Verdict::Terminal(RetirementReason::ReviewResolved)
                        } else {
                            Verdict::Suspended
                        }
                    }
                    Referent::Question => {
                        if !terminal.contains(issue_id) && open_question.contains(issue_id) {
                            Verdict::Live
                        } else if any_question.contains(issue_id)
                            && !open_question.contains(issue_id)
                        {
                            Verdict::Terminal(RetirementReason::QuestionResolved)
                        } else {
                            Verdict::Suspended
                        }
                    }
                    Referent::Permission => {
                        if !terminal.contains(issue_id) && open_permission.contains(issue_id) {
                            Verdict::Live
                        } else if any_permission.contains(issue_id)
                            && !open_permission.contains(issue_id)
                        {
                            Verdict::Terminal(RetirementReason::PermissionResolved)
                        } else {
                            Verdict::Suspended
                        }
                    }
                    Referent::Resolution => {
                        if terminal.contains(issue_id) {
                            Verdict::Live
                        } else {
                            Verdict::Suspended
                        }
                    }
                };
                out.insert(subject.clone(), verdict);
            }
            Ok::<HashMap<Subject, Verdict>, DbError>(out)
        })
    })
    .await
}

pub async fn has_open_pr_for_issue(db: &LocalDb, issue_id: &str) -> DbResult<bool> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            exists(
                conn,
                "SELECT 1 FROM merge_requests
                 WHERE issue_id=?1 AND status NOT IN ('merged','closed') LIMIT 1",
                &issue_id,
            )
            .await
        })
    })
    .await
}

#[track_caller]
pub(super) fn exists<'a, C: cairn_db::storage::QueryConn + ?Sized>(
    conn: &'a C,
    sql: &'a str,
    issue_id: &'a str,
) -> impl std::future::Future<Output = DbResult<bool>> + Send + 'a {
    let row = conn.query_first_row(sql, params![issue_id]);
    async move { Ok(row.await?.is_some()) }
}
