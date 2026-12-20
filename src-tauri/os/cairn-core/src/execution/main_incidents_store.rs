//! Durable incident intents and atomic issue/evidence filing.
//!
//! The journal commits before filing. A failed issue/comment transaction leaves
//! an inspectable, replayable intent; check-observation retention cannot erase it.

use crate::issues::crud::IssueCreationContext;
use crate::issues::{crud, relations};
use crate::models::CreateIssue;
use cairn_common::ids;
use cairn_core_base::issues::authorship::IssueAuthorship;
use cairn_core_base::issues::comments;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};

const NEW_ISSUES_PER_PASS: usize = 10;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct IncidentDraft {
    pub fingerprint: String,
    pub identity: String,
    pub signature: String,
    pub class: String,
    pub title: String,
    pub body: String,
    pub owner_uri: Option<String>,
    pub existing_issue_uri: Option<String>,
    pub event_key: String,
    pub observation_id: Option<String>,
    #[serde(default)]
    pub observed_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct IncidentLink {
    pub issue_uri: String,
    pub created: bool,
}

#[derive(Debug, Clone, Default)]
pub(super) struct PendingStatus {
    pub count: i64,
    pub last_error: Option<String>,
}

pub(super) async fn pending_status(db: &LocalDb, project_id: &str) -> DbResult<PendingStatus> {
    db.query_one(
        "SELECT COUNT(*), MAX(last_error) FROM main_incident_evidence
         WHERE project_id = ?1 AND filed_at IS NULL",
        params![project_id],
        |row| {
            Ok(PendingStatus {
                count: row.i64(0)?,
                last_error: row.opt_text(1)?,
            })
        },
    )
    .await
}

/// Commit intent before attempting to file; an empty batch still retries pending work.
/// Links include drained work and already-filed deliveries, deduplicated by issue.
pub(super) async fn ingest(
    db: &LocalDb,
    project_id: &str,
    drafts: Vec<IncidentDraft>,
    authorship: IssueAuthorship,
    now: i64,
) -> DbResult<Vec<IncidentLink>> {
    let (author, appearance) =
        cairn_core_base::issues::authorship::encode_issue_authorship(&authorship)?;
    let project_id = project_id.to_string();
    let intents = drafts
        .iter()
        .map(|draft| {
            serde_json::to_string(draft)
                .map(|json| (draft.clone(), json))
                .map_err(|e| DbError::Row(format!("incident draft serialization: {e}")))
        })
        .collect::<DbResult<Vec<_>>>()?;
    db.write(|conn| {
        let intents = intents.clone();
        let project_id = project_id.clone();
        let author = author.clone();
        let appearance = appearance.clone();
        Box::pin(async move {
            for (draft, json) in intents {
                conn.execute(
                    "INSERT INTO main_incident_evidence
                     (project_id, fingerprint, event_key, draft_json, body, observation_id,
                      author_principal_json, appearance_snapshot_json, created_at)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)
                     ON CONFLICT(project_id, fingerprint, event_key) DO NOTHING",
                    params![
                        project_id.as_str(),
                        draft.fingerprint,
                        draft.event_key,
                        json,
                        draft.body,
                        draft.observation_id,
                        author.as_str(),
                        appearance.as_str(),
                        now
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await?;
    let mut links = drain_pending_scoped(db, Some(&project_id), now).await?;
    // Historical duplicate events resolve to their original issue even after recurrence.
    for draft in drafts {
        let uri = db
            .query_opt(
                "SELECT issue_uri FROM main_incident_evidence
             WHERE project_id=?1 AND fingerprint=?2 AND event_key=?3 AND filed_at IS NOT NULL",
                params![project_id.as_str(), draft.fingerprint, draft.event_key],
                |row| row.text(0),
            )
            .await?;
        if let Some(issue_uri) = uri {
            merge_link(
                &mut links,
                IncidentLink {
                    issue_uri,
                    created: false,
                },
            );
        }
    }
    Ok(links)
}

fn merge_link(links: &mut Vec<IncidentLink>, link: IncidentLink) {
    if let Some(prior) = links
        .iter_mut()
        .find(|prior| prior.issue_uri == link.issue_uri)
    {
        prior.created |= link.created;
    } else {
        links.push(link);
    }
}

/// Startup/heartbeat replay uses stored provenance, not the retrying actor.
/// Every invocation may create at most ten issues across all projects.
pub(super) async fn drain_pending(db: &LocalDb, now: i64) -> DbResult<Vec<IncidentLink>> {
    drain_pending_scoped(db, None, now).await
}

async fn drain_pending_scoped(
    db: &LocalDb,
    project_id: Option<&str>,
    now: i64,
) -> DbResult<Vec<IncidentLink>> {
    let pending = db
        .query_all(
            concat!(
                "SELECT e.project_id, e.fingerprint, e.event_key FROM main_incident_evidence e
             WHERE e.filed_at IS NULL AND (?1 IS NULL OR e.project_id=?1)
             ORDER BY e.attempts, CASE WHEN
                 EXISTS (SELECT 1 FROM main_incidents m JOIN issues i ON i.id=m.issue_id
                     WHERE m.project_id=e.project_id AND m.fingerprint=e.fingerprint
                     AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL
                     AND i.status NOT IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                "))
                 OR json_extract(e.draft_json, '$.existing_issue_uri') IS NOT NULL
                 THEN 0 ELSE 1 END,
                 e.created_at, e.project_id, e.fingerprint, e.event_key LIMIT 100"
            ),
            params![project_id],
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await?;
    let mut links = Vec::new();
    let mut created = 0;
    let mut first_error = None;
    for (project_id, fingerprint, event_key) in pending {
        let result = db
            .write(|conn| {
                let project_id = project_id.clone();
                let fingerprint = fingerprint.clone();
                let event_key = event_key.clone();
                Box::pin(async move {
                    file_conn(
                        conn,
                        &project_id,
                        &fingerprint,
                        &event_key,
                        created < NEW_ISSUES_PER_PASS,
                        now,
                    )
                    .await
                })
            })
            .await;
        match result {
            Ok(Some(link)) => {
                created += usize::from(link.created);
                merge_link(&mut links, link);
            }
            Ok(None) => {}
            Err(error) => {
                // Filing rolled back, including issue allocation and comment. Keep
                // the original snapshot and expose why its durable intent is pending.
                db.execute(
                    "UPDATE main_incident_evidence SET last_error=?4, attempts=attempts+1
                     WHERE project_id=?1 AND fingerprint=?2 AND event_key=?3 AND filed_at IS NULL",
                    params![project_id, fingerprint, event_key, error.to_string()],
                )
                .await?;
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(links),
    }
}

/// Resolve a durable target before considering ownership claims. Delayed evidence
/// belongs to the first generation covering its observation time, even if a
/// newer generation is open.
async fn linked_target_conn(
    conn: &TrackedConnection,
    project_id: &str,
    fingerprint: &str,
    observed_at: Option<i64>,
) -> DbResult<(Option<(String, i64)>, i64)> {
    let mut rows = conn
        .query(
            "SELECT generation, issue_id FROM main_incidents
         WHERE project_id=?1 AND fingerprint=?2 ORDER BY generation DESC LIMIT 1",
            params![project_id, fingerprint],
        )
        .await?;
    let latest = rows
        .next()
        .await?
        .map(|row| Ok::<_, DbError>((row.i64(0)?, row.text(1)?)))
        .transpose()?;
    drop(rows);
    let generation = latest.as_ref().map_or(1, |(generation, _)| generation + 1);
    if let Some(observed_at) = observed_at {
        let mut rows = conn
            .query(
                COVERING_GENERATION_SQL,
                params![project_id, fingerprint, observed_at],
            )
            .await?;
        if let Some(row) = rows.next().await? {
            return Ok((Some((row.text(0)?, row.i64(1)?)), generation));
        }
    }
    if let Some((linked_generation, issue_id)) = latest {
        if issue_accepts_evidence(conn, project_id, &issue_id, observed_at).await? {
            return Ok((Some((issue_id, linked_generation)), generation));
        }
    }
    Ok((None, generation))
}

/// The first generation of a fingerprint whose issue resolved at or after `?3`.
/// `+i.project_id`: see [`OPEN_INCIDENT_ISSUE_SQL`].
const COVERING_GENERATION_SQL: &str = "SELECT m.issue_id,m.generation FROM main_incidents m
     JOIN issues i ON i.id=m.issue_id AND +i.project_id=m.project_id
     WHERE m.project_id=?1 AND m.fingerprint=?2
     AND ((i.closed_at IS NOT NULL AND ?3<=i.closed_at)
          OR (i.merged_at IS NOT NULL AND ?3<=i.merged_at)
          OR (i.done_at IS NOT NULL AND ?3<=i.done_at))
     ORDER BY m.generation LIMIT 1";

/// Test incidents are owned per test: while one is unresolved for a class and
/// test identity, every later red of that test is evidence on it, whatever its
/// signature. A changed signature is stated on the attached comment, not filed
/// as a new issue; after resolution the fingerprint alone decides recurrence.
/// Lane, infrastructure and disk-full incidents are not owned by identity here.
fn identity_owned(class: &str) -> bool {
    matches!(class, "test-failure" | "evidence-gap")
}

struct OpenIdentityIncident {
    issue_id: String,
    fingerprint: String,
    signature: String,
}

/// One active owning-fix link on a main incident's issue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixLinkRow {
    pub fix_issue_id: String,
    /// `cairn/9542`, as notes write an issue.
    pub label: String,
    /// Who stamped it: a thread's name, or `the operator`.
    pub by: String,
}

/// Who stamps a fix link, kept immutably on the row.
#[derive(Clone)]
pub(crate) struct FixStamp {
    pub by: String,
    pub authorship: IssueAuthorship,
}

impl FixStamp {
    fn json(&self) -> DbResult<String> {
        let (author, appearance) =
            cairn_core_base::issues::authorship::encode_issue_authorship(&self.authorship)?;
        let value = |json: &str| {
            serde_json::from_str::<serde_json::Value>(json)
                .map_err(|error| DbError::internal(error.to_string()))
        };
        Ok(serde_json::json!({
            "by": self.by,
            "author": value(&author)?,
            "appearance": value(&appearance)?,
        })
        .to_string())
    }
}

/// What a fix-link write changed, by `PROJECT/N` label.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FixLinkChange {
    pub added: Vec<String>,
    pub kept: Vec<String>,
    pub cleared: Vec<String>,
}

/// Replace the active owning-fix links on `incident_issue_id` with `fixes`
/// (`(issue id, label)` pairs), in one transaction. A link is accepted only
/// onto an issue with an open main incident the head-of-line tier serves,
/// from a fix issue of the same project that is open and is not the incident
/// itself; a refusal names why and applies nothing. An empty `fixes` clears.
pub(crate) async fn set_fix_links_conn(
    conn: &TrackedConnection,
    incident_issue_id: &str,
    incident_label: &str,
    fixes: &[(String, String)],
    stamp: &FixStamp,
    now: i64,
) -> DbResult<Result<FixLinkChange, String>> {
    use crate::execution::placement::head_of_line::{self, FixLink, HeadOfLine};
    let nothing = "nothing was applied";
    if !fixes.is_empty() {
        let own = head_of_line::main_break_conn(conn, &[incident_issue_id.to_string()])
            .await?
            .remove(incident_issue_id)
            .unwrap_or_default();
        if !own.iter().any(|head| {
            matches!(
                head,
                HeadOfLine::MainBreakFix {
                    link: FixLink::IncidentIssue,
                    ..
                }
            )
        }) {
            return Ok(Err(format!(
                "{incident_label} has no open main incident the run queue leads for (a no-verdict, or a lane failure with compiler diagnostics); {nothing}."
            )));
        }
    }
    let project = cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT project_id FROM issues WHERE id = ?1",
        params![incident_issue_id],
    )
    .await?
    .ok_or_else(|| DbError::internal(format!("{incident_label} not found")))?;
    for (fix, label) in fixes {
        if fix == incident_issue_id {
            return Ok(Err(format!(
                "{label} is the incident itself; its own work already leads while the incident is open. {nothing}."
            )));
        }
        let mut rows = conn
            .query(
                "SELECT project_id, status, closed_at IS NOT NULL OR merged_at IS NOT NULL OR done_at IS NOT NULL
                   FROM issues WHERE id = ?1",
                params![fix.as_str()],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(Err(format!(
                "{label} is not an issue of {incident_label}'s project; a fix is linked within one project. {nothing}."
            )));
        };
        let (fix_project, status, ended) = (row.text(0)?, row.text(1)?, row.i64(2)? != 0);
        drop(rows);
        if fix_project != project {
            return Ok(Err(format!(
                "{label} is not an issue of {incident_label}'s project; a fix is linked within one project. {nothing}."
            )));
        }
        if ended || matches!(status.as_str(), "merged" | "closed" | "done") {
            return Ok(Err(format!(
                "{label} is resolved; only open work is linked as a fix. {nothing}."
            )));
        }
    }
    let mut active: Vec<(String, String)> = Vec::new();
    let mut rows = conn
        .query(
            "SELECT f.fix_issue_id, p.key, i.number FROM main_incident_fixes f
               JOIN issues i ON i.id = f.fix_issue_id JOIN projects p ON p.id = i.project_id
              WHERE f.incident_issue_id = ?1 AND f.cleared_at IS NULL",
            params![incident_issue_id],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        let key = cairn_uri::canonical_project(&row.text(1)?);
        active.push((row.text(0)?, format!("{key}/{}", row.i64(2)?)));
    }
    drop(rows);
    let stamp_json = stamp.json()?;
    let mut change = FixLinkChange::default();
    for (fix, label) in &active {
        if fixes.iter().any(|(id, _)| id == fix) {
            change.kept.push(label.clone());
            continue;
        }
        conn.execute(
            "UPDATE main_incident_fixes SET cleared_at = ?1, cleared_by_json = ?2
              WHERE incident_issue_id = ?3 AND fix_issue_id = ?4 AND cleared_at IS NULL",
            params![now, stamp_json.as_str(), incident_issue_id, fix.as_str()],
        )
        .await?;
        change.cleared.push(label.clone());
    }
    for (fix, label) in fixes {
        if active.iter().any(|(id, _)| id == fix) || change.added.contains(label) {
            continue;
        }
        conn.execute(
            "INSERT INTO main_incident_fixes
               (id, project_id, incident_issue_id, fix_issue_id, stamped_by_json, stamped_at)
             VALUES (?6, ?1, ?2, ?3, ?4, ?5)",
            params![
                project.as_str(),
                incident_issue_id,
                fix.as_str(),
                stamp_json.as_str(),
                now,
                uuid::Uuid::new_v4().to_string()
            ],
        )
        .await?;
        change.added.push(label.clone());
    }
    Ok(Ok(change))
}

/// The active owning-fix links on a main incident's issue, lowest number first.
pub async fn fix_links(db: &LocalDb, incident_issue_id: &str) -> DbResult<Vec<FixLinkRow>> {
    db.query_all(
        "SELECT f.fix_issue_id, p.key, i.number, f.stamped_by_json FROM main_incident_fixes f
           JOIN issues i ON i.id = f.fix_issue_id JOIN projects p ON p.id = i.project_id
          WHERE f.incident_issue_id = ?1 AND f.cleared_at IS NULL
          ORDER BY i.number",
        params![incident_issue_id.to_string()],
        |row| {
            let key = cairn_uri::canonical_project(&row.text(1)?);
            let by = serde_json::from_str::<serde_json::Value>(&row.text(3)?)
                .ok()
                .and_then(|stamp| stamp["by"].as_str().map(str::to_string))
                .unwrap_or_default();
            Ok(FixLinkRow {
                fix_issue_id: row.text(0)?,
                label: format!("{key}/{}", row.i64(2)?),
                by,
            })
        },
    )
    .await
}

/// An incident is open while its issue, aliased `i`, is unresolved.
///
/// Every read here that finds an issue by its id and also states its project
/// writes that term as `+i.project_id`. Without statistics, Turso otherwise
/// seeks `idx_issues_project_number (project_id=?)` and walks every issue of
/// the project per joined row instead of `sqlite_autoindex_issues_1 (id=?)`:
/// minutes per read on a project with thousands of issues.
/// `filed_compile_observation_tests::every_issue_lookup_seeks_its_id` pins it.
pub(crate) const OPEN_INCIDENT_ISSUE_SQL: &str = concat!(
    "i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ") AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL"
);

/// The oldest unresolved issue holding an incident of this class and identity,
/// with the most recent signature recorded on it.
async fn open_identity_incident_conn(
    conn: &TrackedConnection,
    project_id: &str,
    class: &str,
    identity: &str,
) -> DbResult<Option<OpenIdentityIncident>> {
    if !identity_owned(class) {
        return Ok(None);
    }
    let mut rows = conn
        .query(
            open_identity_incident_sql(),
            params![project_id, class, identity],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| {
            Ok(OpenIdentityIncident {
                issue_id: row.text(0)?,
                fingerprint: row.text(1)?,
                signature: row.text(2)?,
            })
        })
        .transpose()
}

fn open_identity_incident_sql() -> String {
    format!(
        "SELECT m.issue_id, m.fingerprint, m.signature FROM main_incidents m
         JOIN issues i ON i.id=m.issue_id AND +i.project_id=m.project_id
         WHERE m.project_id=?1 AND m.class=?2 AND m.identity=?3
           AND {OPEN_INCIDENT_ISSUE_SQL}
         ORDER BY i.number, m.created_at DESC, m.generation DESC LIMIT 1"
    )
}

/// Attribution's view of the identity owner [`file_conn`] will attach to.
pub(super) async fn open_identity_issue_uri(
    db: &LocalDb,
    project_id: &str,
    class: &str,
    identity: &str,
) -> DbResult<Option<String>> {
    if !identity_owned(class) {
        return Ok(None);
    }
    let project_id = project_id.to_string();
    let class = class.to_string();
    let identity = identity.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        let class = class.clone();
        let identity = identity.clone();
        Box::pin(async move {
            match open_identity_incident_conn(conn, &project_id, &class, &identity).await? {
                Some(open) => Ok(Some(
                    relations::issue_uri_for_id(conn, &open.issue_id).await?,
                )),
                None => Ok(None),
            }
        })
    })
    .await
}

/// Link evidence to its open repair, if filing has caught up. An observation
/// is evidence without an issue, and closing the issue does not erase it.
pub(super) async fn open_repair_for_observation(
    db: &LocalDb,
    project: &str,
    observation_id: &str,
    observation_uri: &str,
) -> DbResult<Option<String>> {
    db.query_opt_text(
        OPEN_REPAIR_SQL,
        (
            project.to_string(),
            observation_id.to_string(),
            observation_uri.to_string(),
        ),
    )
    .await
}

const OPEN_REPAIR_SQL: &str = concat!(
    "SELECT e.issue_uri FROM main_incident_evidence e
     JOIN issues i ON i.id=e.issue_id AND +i.project_id=e.project_id
     WHERE e.project_id=?1 AND e.observation_id IN (?2,?3)
       AND e.issue_uri IS NOT NULL
       AND i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")
       AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL
     ORDER BY e.filed_at DESC LIMIT 1"
);

pub(super) struct FiledCompileObservation {
    pub(super) issue_id: String,
    pub(super) id: String,
    pub(super) commit: String,
    pub(super) platform: String,
    pub(super) ran_at: i64,
    pub(super) evidence: super::checks::StoredCompileEvidence,
}

/// Open incidents holding filed evidence, with the observation each names.
/// It never touches `check_result_observations`: that table holds every
/// check run the project has made, so joining it before knowing which
/// observations matter scans all of them.
fn open_filed_evidence_sql() -> String {
    format!(
        "SELECT DISTINCT e.issue_id,e.observation_id
         FROM main_incident_evidence e
         JOIN issues i ON i.id=e.issue_id AND +i.project_id=e.project_id
         WHERE e.project_id=?1 AND e.filed_at IS NOT NULL AND e.observation_id IS NOT NULL
           AND {OPEN_INCIDENT_ISSUE_SQL}"
    )
}

macro_rules! failed_compile_observation_sql {
    () => {
        "verdict='failed' AND exit_code!=0 AND failure_kind IS NULL
         AND verdict_platform IS NOT NULL AND compile_diagnostic_json IS NOT NULL"
    };
}

/// One failed compile observation an evidence row names, either by raw id
/// (`?2`) or by its address tail (`?3`), which resolves as the address does:
/// a positive number (`?4`), else the public handle, else the id. Every
/// branch is a point lookup on a unique index.
const FILED_COMPILE_OBSERVATION_SQL: &str = concat!(
    "SELECT id,commit_sha,verdict_platform,ran_at,compile_diagnostic_json FROM check_result_observations
     WHERE id=?2 AND project_id=?1 AND ",
    failed_compile_observation_sql!(),
    " UNION ALL SELECT id,commit_sha,verdict_platform,ran_at,compile_diagnostic_json FROM check_result_observations
     WHERE project_id=?1 AND number=?4 AND ",
    failed_compile_observation_sql!(),
    " UNION ALL SELECT id,commit_sha,verdict_platform,ran_at,compile_diagnostic_json FROM check_result_observations
     WHERE project_id=?1 AND public_handle=?3 AND (number IS NULL OR number<=0) AND ",
    failed_compile_observation_sql!(),
    " UNION ALL SELECT id,commit_sha,verdict_platform,ran_at,compile_diagnostic_json FROM check_result_observations
     WHERE id=?3 AND project_id=?1 AND (number IS NULL OR number<=0) AND public_handle IS NULL AND ",
    failed_compile_observation_sql!(),
);

/// The binds for [`FILED_COMPILE_OBSERVATION_SQL`]: the address tail when the
/// evidence names this project's check-observation address, and the number
/// when that tail is one as the address would print it.
fn filed_observation_binds(
    project: &str,
    project_key: &str,
    observation_id: &str,
) -> Vec<cairn_db::turso::Value> {
    use cairn_db::turso::Value;
    let tail = observation_id
        .strip_prefix(&format!("cairn://p/{project_key}/check-observations/"))
        .filter(|tail| !tail.is_empty());
    let number = tail
        .and_then(|tail| tail.parse::<i64>().ok())
        .filter(|n| *n > 0 && tail == Some(n.to_string().as_str()));
    vec![
        Value::Text(project.into()),
        Value::Text(observation_id.into()),
        tail.map_or(Value::Null, |tail| Value::Text(tail.into())),
        number.map_or(Value::Null, Value::Integer),
    ]
}

/// An incident's class describes how it was filed, not what its compiler saw.
pub(super) async fn filed_compile_observations(
    db: &LocalDb,
    project: &str,
    ancestry: &[String],
) -> DbResult<Vec<FiledCompileObservation>> {
    if ancestry.is_empty() {
        return Ok(Vec::new());
    }
    let project = project.to_string();
    let ancestry: std::collections::HashSet<String> = ancestry.iter().cloned().collect();
    let rows = db
        .read(move |conn| {
            Box::pin(async move {
                let mut evidence = conn
                    .query(open_filed_evidence_sql(), params![project.as_str()])
                    .await?;
                let mut issues_by_observation =
                    std::collections::BTreeMap::<String, Vec<String>>::new();
                while let Some(row) = evidence.next().await? {
                    issues_by_observation
                        .entry(row.text(1)?)
                        .or_default()
                        .push(row.text(0)?);
                }
                drop(evidence);
                if issues_by_observation.is_empty() {
                    return Ok(Vec::new());
                }
                let Some(project_key) = cairn_core_base::storage::query_opt_text_conn(
                    conn,
                    "SELECT lower(key) FROM projects WHERE id=?1",
                    params![project.as_str()],
                )
                .await?
                else {
                    return Ok(Vec::new());
                };
                // Sorted as the advisory reads them: newest first, then by
                // observation and issue; the set also drops duplicate pairs.
                let mut found = std::collections::BTreeSet::new();
                for (observation_id, issues) in &issues_by_observation {
                    let mut rows = conn
                        .query(
                            FILED_COMPILE_OBSERVATION_SQL,
                            filed_observation_binds(&project, &project_key, observation_id),
                        )
                        .await?;
                    while let Some(row) = rows.next().await? {
                        let commit = row.text(1)?;
                        if !ancestry.contains(&commit) {
                            continue;
                        }
                        let (id, platform, ran_at, json) =
                            (row.text(0)?, row.text(2)?, row.i64(3)?, row.text(4)?);
                        for issue_id in issues {
                            found.insert((
                                std::cmp::Reverse(ran_at),
                                id.clone(),
                                issue_id.clone(),
                                commit.clone(),
                                platform.clone(),
                                json.clone(),
                            ));
                        }
                    }
                }
                Ok(found
                    .into_iter()
                    .map(|(ran_at, id, issue_id, commit, platform, json)| {
                        (issue_id, id, commit, platform, ran_at.0, json)
                    })
                    .collect::<Vec<_>>())
            })
        })
        .await?;
    if rows.len() > 256 {
        return Err(DbError::Row(
            "filed compile evidence exceeded the advisory bound".into(),
        ));
    }
    Ok(rows
        .into_iter()
        .filter_map(|(issue_id, id, commit, platform, ran_at, json)| {
            let evidence = serde_json::from_str(&json).ok()?;
            if !matches!(
                evidence,
                super::checks::StoredCompileEvidence::Failed { .. }
            ) {
                return None;
            }
            Some(FiledCompileObservation {
                issue_id,
                id,
                commit,
                platform,
                ran_at,
                evidence,
            })
        })
        .collect())
}

#[derive(PartialEq, Eq)]
pub(super) struct CompileIncidentLinks {
    pub(super) uri: String,
    pub(super) fixes: Vec<String>,
    pub(super) landings: Vec<String>,
}

/// Read open state and owners together. Resolved owners are not shown, but
/// their recorded landings can still prove that the branch has the repair.
pub(super) async fn compile_incident_links(
    db: &LocalDb,
    project: &str,
    issue: &str,
) -> DbResult<Option<CompileIncidentLinks>> {
    let (project, issue) = (project.to_string(), issue.to_string());
    db.read(|conn| {
        let (project, issue) = (project.clone(), issue.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    compile_incident_owners_sql(),
                    params![project.as_str(), issue.as_str()],
                )
                .await?;
            let Some(incident) = rows.next().await? else {
                return Ok(None);
            };
            if incident.i64(0)? != 0 || incident.i64(2)? == 0 {
                return Ok(None);
            }
            let uri = relations::issue_uri_for_id(conn, &issue).await?;
            let mut fixes = Vec::new();
            let mut owners = vec![issue];
            while let Some(fix) = rows.next().await? {
                let id = fix.text(1)?;
                if fix.i64(2)? != 0 {
                    fixes.push(relations::issue_uri_for_id(conn, &id).await?);
                }
                owners.push(id);
            }
            fixes.sort_unstable();
            let owners = serde_json::to_string(&owners).map_err(|e| DbError::Row(e.to_string()))?;
            let mut rows = conn
                .query(
                    "SELECT DISTINCT m.merged_commit FROM merge_requests m
                 LEFT JOIN jobs j ON j.project_id=m.project_id AND j.id=COALESCE(
                     (SELECT a.parent_job_id FROM action_runs a WHERE a.id=m.job_id),m.job_id)
                 WHERE m.project_id=?1 AND m.status='merged'
                   AND m.merged_commit IS NOT NULL
                   AND COALESCE(m.issue_id,j.issue_id) IN (SELECT value FROM json_each(?2))
                 ORDER BY m.merged_commit LIMIT 129",
                    params![project.as_str(), owners.as_str()],
                )
                .await?;
            let mut landings = Vec::new();
            while let Some(row) = rows.next().await? {
                landings.push(row.text(0)?);
                if landings.len() > 128 {
                    return Err(DbError::Row(
                        "repair landings exceeded the advisory bound".into(),
                    ));
                }
            }
            Ok(Some(CompileIncidentLinks {
                uri,
                fixes,
                landings,
            }))
        })
    })
    .await
}

/// The incident issue `?2` and its stamped fixes, each with whether it is open.
fn compile_incident_owners_sql() -> String {
    format!(
        "SELECT 0,i.id,{OPEN_INCIDENT_ISSUE_SQL} FROM issues i WHERE +i.project_id=?1 AND i.id=?2
         UNION ALL
         SELECT 1,i.id,{OPEN_INCIDENT_ISSUE_SQL} FROM main_incident_fixes f
         JOIN issues i ON i.id=f.fix_issue_id
         WHERE f.project_id=?1 AND f.incident_issue_id=?2 AND f.cleared_at IS NULL
         ORDER BY 1,2"
    )
}

fn signature_change_note(prior: &OpenIdentityIncident, draft: &IncidentDraft) -> String {
    fn excerpt(signature: &str) -> String {
        const LIMIT: usize = 2000;
        match signature.char_indices().nth(LIMIT) {
            Some((end, _)) => format!("{}\n[signature truncated]", &signature[..end]),
            None => signature.to_string(),
        }
    }
    let mut note = format!(
        "\n\nThis red is attached to the open incident for `{}` ({}) rather than filed as a new issue: an open incident owns its test identity. Fingerprint changed from `{}` to `{}`.",
        draft.identity, draft.class, prior.fingerprint, draft.fingerprint
    );
    if prior.signature == draft.signature {
        note.push_str(" The assertion signature is unchanged.");
    } else {
        note.push_str(&format!(
            "\n\nSignature changed from:\n~~~text\n{}\n~~~\nto:\n~~~text\n{}\n~~~",
            excerpt(&prior.signature),
            excerpt(&draft.signature)
        ));
    }
    note
}

/// Attribution and filing share the same historical/current-link precedence.
pub(super) async fn linked_issue_uri(
    db: &LocalDb,
    project_id: &str,
    fingerprint: &str,
    observed_at: Option<i64>,
) -> DbResult<Option<String>> {
    let project_id = project_id.to_string();
    let fingerprint = fingerprint.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        let fingerprint = fingerprint.clone();
        Box::pin(async move {
            let (target, _) =
                linked_target_conn(conn, &project_id, &fingerprint, observed_at).await?;
            let Some((issue_id, _)) = target else {
                return Ok(None);
            };
            let mut rows = conn
                .query(LINKED_ISSUE_KEY_SQL, params![issue_id, project_id])
                .await?;
            rows.next()
                .await?
                .map(|row| {
                    Ok(format!(
                        "cairn://p/{}/{}",
                        row.text(0)?.to_ascii_lowercase(),
                        row.i64(1)?
                    ))
                })
                .transpose()
        })
    })
    .await
}

const LINKED_ISSUE_KEY_SQL: &str = "SELECT p.key,i.number FROM issues i
     JOIN projects p ON p.id=i.project_id WHERE i.id=?1 AND +i.project_id=?2";

const LEGACY_INFRASTRUCTURE_OWNER_SQL: &str = concat!(
    "SELECT DISTINCT i.id,i.number FROM main_incidents m
     JOIN issues i ON i.id=m.issue_id AND +i.project_id=m.project_id
     WHERE m.project_id=?1 AND m.class='infrastructure' AND m.identity=?2
       AND m.signature NOT LIKE 'infra-shape-v1:%'
       AND i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")
       AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL
       AND NOT EXISTS (
           SELECT 1 FROM main_incidents s
           WHERE s.project_id=m.project_id AND s.issue_id=m.issue_id
             AND s.class=m.class AND s.identity=m.identity
             AND s.signature LIKE 'infra-shape-v1:%'
       )
     ORDER BY i.number,i.id LIMIT 1"
);

/// Legacy prose ownership is upgraded once, within the filing transaction.
/// An issue that already owns a structured shape cannot claim another through
/// its old row. Duplicate legacy owners choose the lowest open issue number,
/// matching test-identity ownership, rather than leaving evidence unfiled.
/// Explicit ownership selected by the caller remains authoritative.
async fn legacy_infrastructure_owner_conn(
    conn: &TrackedConnection,
    project_id: &str,
    draft: &IncidentDraft,
) -> DbResult<Option<String>> {
    if draft.class != "infrastructure" || !draft.signature.starts_with("infra-shape-v1:") {
        return Ok(None);
    }
    let mut rows = conn
        .query(
            LEGACY_INFRASTRUCTURE_OWNER_SQL,
            params![project_id, draft.identity.as_str()],
        )
        .await?;
    rows.next().await?.map(|r| r.text(0)).transpose()
}

async fn file_conn(
    conn: &TrackedConnection,
    project_id: &str,
    fingerprint: &str,
    event_key: &str,
    may_create: bool,
    now: i64,
) -> DbResult<Option<IncidentLink>> {
    let mut rows = conn
        .query(
            "SELECT draft_json, author_principal_json, appearance_snapshot_json, issue_uri
         FROM main_incident_evidence WHERE project_id=?1 AND fingerprint=?2 AND event_key=?3",
            params![project_id, fingerprint, event_key],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row("incident intent missing".into()))?;
    // This must precede looking at the current issue's resolution.
    if let Some(issue_uri) = row.opt_text(3)? {
        return Ok(Some(IncidentLink {
            issue_uri,
            created: false,
        }));
    }
    let draft: IncidentDraft = serde_json::from_str(&row.text(0)?)
        .map_err(|e| DbError::Row(format!("unreadable incident intent: {e}")))?;
    let authorship = cairn_core_base::issues::authorship::decode_issue_authorship(
        row.opt_text(1)?,
        row.opt_text(2)?,
    )?
    .ok_or_else(|| DbError::Row("incident intent has no authorship".into()))?;
    drop(rows);

    let (mut target, generation) =
        linked_target_conn(conn, project_id, fingerprint, draft.observed_at).await?;
    // Decided here, not only when the draft was written: intents queued behind
    // the creation budget were drafted before any of them had filed.
    let mut identity_owner = None;
    if target.is_none() {
        identity_owner =
            open_identity_incident_conn(conn, project_id, &draft.class, &draft.identity).await?;
        if let Some(owner) = &identity_owner {
            target = Some((owner.issue_id.clone(), generation));
        }
    }
    if target.is_none() {
        if let Some(uri) = draft.existing_issue_uri.as_deref() {
            if let Some(issue) = relations::resolve_issue_uri(conn, uri).await? {
                if issue_accepts_evidence(conn, project_id, &issue.issue_id, draft.observed_at)
                    .await?
                {
                    target = Some((issue.issue_id, generation));
                }
            }
        }
    }
    if target.is_none() {
        target = legacy_infrastructure_owner_conn(conn, project_id, &draft)
            .await?
            .map(|issue_id| (issue_id, generation));
    }
    let mut created = false;
    let (issue_id, target_generation) = match target {
        Some(target) => target,
        None if !may_create => {
            conn.execute(
                "UPDATE main_incident_evidence SET attempts=attempts+1,last_error='Issue creation limit reached; queued for retry'
                 WHERE project_id=?1 AND fingerprint=?2 AND event_key=?3 AND filed_at IS NULL",
                params![project_id, fingerprint, event_key],
            ).await?;
            return Ok(None);
        }
        None => {
            // A shared primary-key row, not COUNT-then-insert, protects the rate
            // budget against concurrent hosts and survives process restarts.
            conn.execute(
                "INSERT INTO main_incident_budget(project_id,window_started,created_count)
                 VALUES (?1,?2,0) ON CONFLICT(project_id) DO NOTHING",
                params![project_id, now],
            )
            .await?;
            let mut rows = conn.query(
                "SELECT window_started,created_count FROM main_incident_budget WHERE project_id=?1",
                params![project_id],
            ).await?;
            let budget = rows
                .next()
                .await?
                .ok_or_else(|| DbError::Row("incident budget missing".into()))?;
            let started = budget.i64(0)?;
            let count = if now.saturating_sub(started) >= 3600 {
                0
            } else {
                budget.i64(1)?
            };
            drop(rows);
            if count >= NEW_ISSUES_PER_PASS as i64 {
                conn.execute(
                    "UPDATE main_incident_evidence SET attempts=attempts+1,last_error='Hourly issue creation limit reached; queued for retry'
                     WHERE project_id=?1 AND fingerprint=?2 AND event_key=?3 AND filed_at IS NULL",
                    params![project_id, fingerprint, event_key],
                ).await?;
                return Ok(None);
            }
            conn.execute(
                "UPDATE main_incident_budget SET window_started=?2,created_count=?3 WHERE project_id=?1",
                params![project_id, if count == 0 { now } else { started }, count + 1],
            ).await?;
            let id = ids::mint_child(project_id);
            let (issue, _) = crud::create_conn(
                conn,
                &id,
                CreateIssue {
                    project_id: project_id.to_string(),
                    title: draft.title.clone(),
                    description: Some(draft.body.clone()),
                    backend_override: None,
                    label_ids: None,
                },
                authorship,
                IssueCreationContext {
                    parent_uri: draft.owner_uri.clone(),
                    ..Default::default()
                },
                now,
            )
            .await?;
            created = true;
            (issue.id, generation)
        }
    };
    let change = identity_owner
        .as_ref()
        .map(|owner| signature_change_note(owner, &draft))
        .unwrap_or_default();
    if target_generation == generation {
        conn.execute(
            "INSERT INTO main_incidents
             (project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                project_id,
                fingerprint,
                target_generation,
                draft.identity,
                draft.signature,
                draft.class,
                issue_id.as_str(),
                now
            ],
        )
        .await?;
        conn.announce_on_commit(
            cairn_db::storage::merge_queue::CHANGED_PROJECTION,
            project_id,
        );
    }
    let issue_uri = relations::issue_uri_for_id(conn, &issue_id).await?;
    let comment_id = ids::mint_child(&issue_id);
    let content = if created {
        match draft.observation_id.as_deref() {
            Some(observation) => format!("Initial incident evidence is recorded in the issue description.\n\nObservation: `{observation}`"),
            None => "Initial incident evidence is recorded in the issue description.".into(),
        }
    } else {
        match draft.observation_id.as_deref() {
            Some(observation) => {
                format!("{}{change}\n\nObservation: `{}`", draft.body, observation)
            }
            None => format!("{}{change}", draft.body),
        }
    };
    comments::insert_conn(conn, &comment_id, &issue_id, &content, "agent", now).await?;
    conn.execute(
        "UPDATE main_incident_evidence SET issue_id=?4, issue_uri=?5, generation=?6,
         comment_id=?7, filed_at=?8, last_error=NULL, attempts=attempts+1
         WHERE project_id=?1 AND fingerprint=?2 AND event_key=?3 AND filed_at IS NULL",
        params![
            project_id,
            fingerprint,
            event_key,
            issue_id,
            issue_uri.as_str(),
            target_generation,
            comment_id,
            now
        ],
    )
    .await?;
    Ok(Some(IncidentLink { issue_uri, created }))
}

const ISSUE_RESOLUTION_SQL: &str = "SELECT status, COALESCE(closed_at, done_at), merged_at
     FROM issues WHERE id=?1 AND +project_id=?2";

async fn issue_accepts_evidence(
    conn: &TrackedConnection,
    project_id: &str,
    id: &str,
    observed_at: Option<i64>,
) -> DbResult<bool> {
    let mut rows = conn
        .query(ISSUE_RESOLUTION_SQL, params![id, project_id])
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(false);
    };
    let closed_at = row.opt_i64(1)?;
    let merged_at = row.opt_i64(2)?;
    let open = closed_at.is_none()
        && merged_at.is_none()
        && !matches!(row.text(0)?.as_str(), "closed" | "merged" | "done");
    // A delayed observation predating resolution adds history, not recurrence.
    // Missing time is not evidence that a new event preceded the fix.
    let historical = observed_at
        .zip(closed_at.into_iter().chain(merged_at).max())
        .is_some_and(|(observed, resolved)| observed <= resolved);
    Ok(open || historical)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn fixture() -> (tempfile::TempDir, LocalDb) {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("incidents.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','Project','proj','/tmp/repo',1,1);",
        )
        .await
        .unwrap();
        (temp, db)
    }

    fn author() -> IssueAuthorship {
        cairn_core_base::issues::authorship::installation_machine_authorship("test-device", 1)
            .unwrap()
    }

    fn draft(fingerprint: &str, event: &str) -> IncidentDraft {
        IncidentDraft {
            fingerprint: fingerprint.into(),
            event_key: event.into(),
            identity: format!("crate::test_{fingerprint}"),
            signature: fingerprint.into(),
            class: "test-failure".into(),
            title: "Main test failure".into(),
            body: format!("immutable snapshot for {fingerprint}/{event}"),
            owner_uri: None,
            existing_issue_uri: None,
            observation_id: Some(format!("observation-{event}")),
            observed_at: None,
        }
    }

    async fn count(db: &LocalDb, table: &str) -> i64 {
        db.query_one(format!("SELECT COUNT(*) FROM {table}"), (), |row| {
            row.i64(0)
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn duplicate_event_preserves_snapshot_comment_and_backlog() {
        let (_temp, db) = fixture().await;
        let first = ingest(&db, "p", vec![draft("a", "e")], author(), 2)
            .await
            .unwrap();
        assert!(first[0].created);
        let mut replay = draft("a", "e");
        replay.body = "different redelivery body".into();
        let duplicate = ingest(&db, "p", vec![replay], author(), 3).await.unwrap();
        assert_eq!(duplicate[0].issue_uri, first[0].issue_uri);
        assert!(!duplicate[0].created);
        assert_eq!(count(&db, "issues").await, 1);
        assert_eq!(count(&db, "comments").await, 1);
        assert_eq!(count(&db, "executions").await, 0);
        assert_eq!(count(&db, "main_incident_evidence").await, 1);
        let (status, body) = db.query_one(
            "SELECT i.status,e.body FROM issues i JOIN main_incident_evidence e ON e.issue_id=i.id",
            (), |row| Ok((row.text(0)?,row.text(1)?)),
        ).await.unwrap();
        assert_eq!(status, "backlog");
        assert_eq!(body, "immutable snapshot for a/e");
        assert!(db
            .execute("UPDATE main_incident_evidence SET body='changed'", ())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn concurrent_deliveries_create_one_issue_and_one_comment() {
        let (_temp, db) = fixture().await;
        let projects = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = projects.clone();
        db.announcements()
            .set(std::sync::Arc::new(move |projection, project_id| {
                if projection == cairn_db::storage::merge_queue::CHANGED_PROJECTION {
                    captured.lock().unwrap().push(project_id.to_owned());
                }
            }));
        let (a, b) = tokio::join!(
            ingest(&db, "p", vec![draft("a", "e")], author(), 2),
            ingest(&db, "p", vec![draft("a", "e")], author(), 2)
        );
        assert_eq!(a.unwrap()[0].issue_uri, b.unwrap()[0].issue_uri);
        assert_eq!(count(&db, "issues").await, 1);
        assert_eq!(count(&db, "comments").await, 1);
        assert_eq!(count(&db, "main_incidents").await, 1);
        assert_eq!(*projects.lock().unwrap(), ["p"]);
        // The store files the incident only; which recipe fixes it is the
        // owning thread's to choose.
        assert_eq!(count(&db, "executions").await, 0);
    }

    #[tokio::test]
    async fn changed_signature_of_an_open_test_attaches_under_its_own_fingerprint() {
        let (_temp, db) = fixture().await;
        let same_test = |fingerprint: &str, event: &str| IncidentDraft {
            identity: "crate::test".into(),
            ..draft(fingerprint, event)
        };
        ingest(
            &db,
            "p",
            vec![same_test("sig-a", "e"), same_test("sig-b", "e")],
            author(),
            2,
        )
        .await
        .unwrap();
        assert_eq!(count(&db, "issues").await, 1);
        assert_eq!(count(&db, "main_incidents").await, 2);
        db.query_one(
            "SELECT content FROM comments WHERE content LIKE '%Signature changed from%'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
        // After resolution the fingerprint alone decides: a recurrence files anew.
        db.execute("UPDATE issues SET status='closed',closed_at=3", ())
            .await
            .unwrap();
        let recurrence = ingest(&db, "p", vec![same_test("sig-b", "later")], author(), 4)
            .await
            .unwrap();
        assert!(recurrence[0].created);
        assert_eq!(count(&db, "issues").await, 2);
    }

    #[tokio::test]
    async fn intents_queued_behind_the_budget_for_one_test_file_one_incident() {
        let (_temp, db) = fixture().await;
        ingest(
            &db,
            "p",
            (0..10).map(|n| draft(&format!("other-{n}"), "e")).collect(),
            author(),
            2,
        )
        .await
        .unwrap();
        assert_eq!(count(&db, "issues").await, 10);
        // Two main rows of one carried red, each drafted before either filed and
        // each with a run nonce in its signature.
        let carried = |fingerprint: &str| IncidentDraft {
            identity: "crate::carried".into(),
            ..draft(fingerprint, fingerprint)
        };
        ingest(&db, "p", vec![carried("row-1")], author(), 3)
            .await
            .unwrap();
        ingest(&db, "p", vec![carried("row-2")], author(), 4)
            .await
            .unwrap();
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 2);
        let links = drain_pending(&db, 3603).await.unwrap();
        assert_eq!(links.iter().filter(|link| link.created).count(), 1);
        assert_eq!(count(&db, "issues").await, 11);
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 0);
        let owners = db
            .query_all(
                "SELECT DISTINCT issue_uri FROM main_incident_evidence
                 WHERE fingerprint IN ('row-1','row-2')",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(owners.len(), 1, "{owners:?}");
    }

    #[tokio::test]
    async fn closed_recurrence_keeps_historical_events_on_the_old_issue() {
        let (_temp, db) = fixture().await;
        let first = ingest(&db, "p", vec![draft("a", "old")], author(), 2)
            .await
            .unwrap();
        db.execute("UPDATE issues SET status='closed',closed_at=3", ())
            .await
            .unwrap();
        let duplicate = ingest(&db, "p", vec![draft("a", "old")], author(), 4)
            .await
            .unwrap();
        assert_eq!(duplicate[0].issue_uri, first[0].issue_uri);
        assert_eq!(count(&db, "issues").await, 1);
        let next = ingest(&db, "p", vec![draft("a", "new")], author(), 5)
            .await
            .unwrap();
        assert_ne!(next[0].issue_uri, first[0].issue_uri);
        assert!(next[0].created);
        let duplicate = ingest(&db, "p", vec![draft("a", "old")], author(), 6)
            .await
            .unwrap();
        assert_eq!(duplicate[0].issue_uri, first[0].issue_uri);
        assert_eq!(count(&db, "issues").await, 2);
        assert_eq!(count(&db, "main_incidents").await, 2);
        assert_eq!(count(&db, "comments").await, 2);
        let mut delayed = draft("a", "unseen-delayed");
        delayed.observed_at = Some(2);
        let historical = ingest(&db, "p", vec![delayed], author(), 7).await.unwrap();
        assert_eq!(historical[0].issue_uri, first[0].issue_uri);
        assert!(!historical[0].created);
        assert_eq!(count(&db, "issues").await, 2);
        assert_eq!(count(&db, "comments").await, 3);
    }

    #[tokio::test]
    async fn creation_limit_is_global_and_pending_survives_restart() {
        let (temp, db) = fixture().await;
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p2','w','Second','second','/tmp/second',1,1);",
        )
        .await
        .unwrap();
        ingest(
            &db,
            "p",
            (0..12).map(|n| draft(&format!("fp-{n:02}"), "e")).collect(),
            author(),
            2,
        )
        .await
        .unwrap();
        assert_eq!(count(&db, "issues").await, 10);
        let pending = pending_status(&db, "p").await.unwrap();
        assert_eq!(pending.count, 2);
        drop(db);
        let db = LocalDb::open_migrated_for_test(temp.path().join("incidents.db"))
            .await
            .unwrap();
        // A report drains only its project; unrelated issue links never leak.
        let links = ingest(
            &db,
            "p2",
            (0..12).map(|n| draft(&format!("fp-{n:02}"), "e")).collect(),
            author(),
            3,
        )
        .await
        .unwrap();
        assert_eq!(links.iter().filter(|link| link.created).count(), 10);
        assert_eq!(count(&db, "issues").await, 20);
        assert!(links
            .iter()
            .all(|link| link.issue_uri.starts_with("cairn://p/second/")));
        assert_eq!(pending_status(&db, "p2").await.unwrap().count, 2);
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 2);
        assert!(drain_pending(&db, 4).await.unwrap().is_empty());
        drain_pending(&db, 3604).await.unwrap();
        assert_eq!(count(&db, "issues").await, 24);
        assert_eq!(pending_status(&db, "p2").await.unwrap().count, 0);
    }

    #[tokio::test]
    async fn filing_failure_rolls_back_issue_allocation_but_retries_durable_intent() {
        let (temp, db) = fixture().await;
        db.execute_batch(
            "CREATE TRIGGER reject_incident_comment BEFORE INSERT ON comments
             BEGIN SELECT RAISE(ABORT,'injected comment failure'); END;",
        )
        .await
        .unwrap();
        assert!(ingest(&db, "p", vec![draft("a", "e")], author(), 2)
            .await
            .is_err());
        assert_eq!(count(&db, "issues").await, 0);
        assert_eq!(count(&db, "comments").await, 0);
        assert_eq!(count(&db, "main_incidents").await, 0);
        let pending = pending_status(&db, "p").await.unwrap();
        assert_eq!(pending.count, 1);
        assert!(pending.last_error.unwrap().contains("injected"));
        assert_eq!(
            db.query_one(
                "SELECT next_issue_number FROM projects WHERE id='p'",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
            1
        );
        db.execute_batch("DROP TRIGGER reject_incident_comment;")
            .await
            .unwrap();
        drop(db);
        let db = LocalDb::open_migrated_for_test(temp.path().join("incidents.db"))
            .await
            .unwrap();
        let links = drain_pending(&db, 3).await.unwrap();
        assert!(links[0].created);
        assert_eq!(count(&db, "issues").await, 1);
        assert_eq!(count(&db, "comments").await, 1);
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 0);
    }

    #[tokio::test]
    async fn resolved_generation_reuses_open_issue_naming_fingerprint() {
        let (_temp, db) = fixture().await;
        let first = ingest(&db, "p", vec![draft("F", "old")], author(), 2)
            .await
            .unwrap();
        assert_eq!(first[0].issue_uri, "cairn://p/proj/1");
        db.execute_script(
            "UPDATE issues SET status='closed',closed_at=3;
             INSERT INTO issues(id,project_id,number,title,description,status,progress,attention,created_at,updated_at)
             VALUES('human-opened','p',2,'Recurring failure F','Fingerprint: F','backlog','backlog','none',4,4);
             UPDATE projects SET next_issue_number=3 WHERE id='p';",
        )
        .await
        .unwrap();

        let mut recurrence = draft("F", "new");
        recurrence.observed_at = Some(5);
        recurrence.existing_issue_uri = Some("cairn://p/proj/2".into());
        let links = ingest(&db, "p", vec![recurrence], author(), 5)
            .await
            .unwrap();
        assert_eq!(
            links,
            vec![IncidentLink {
                issue_uri: "cairn://p/proj/2".into(),
                created: false,
            }]
        );
        assert_eq!(count(&db, "issues").await, 2);
        assert_eq!(
            db.query_all(
                "SELECT generation,issue_id FROM main_incidents WHERE fingerprint='F' ORDER BY generation",
                (),
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
            .await
            .unwrap(),
            vec![
                (1, db.query_one("SELECT id FROM issues WHERE number=1", (), |row| row.text(0)).await.unwrap()),
                (2, "human-opened".into()),
            ]
        );

        // Once linked, the new generation remains authoritative without a hint.
        let followup = ingest(&db, "p", vec![draft("F", "followup")], author(), 6)
            .await
            .unwrap();
        assert_eq!(followup, links);
        assert_eq!(count(&db, "issues").await, 2);
        assert_eq!(count(&db, "comments").await, 3);
        assert_eq!(
            db.query_all(
                "SELECT event_key,issue_uri,generation FROM main_incident_evidence ORDER BY event_key",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
            )
            .await
            .unwrap(),
            vec![
                ("followup".into(), "cairn://p/proj/2".into(), 2),
                ("new".into(), "cairn://p/proj/2".into(), 2),
                ("old".into(), "cairn://p/proj/1".into(), 1),
            ]
        );
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 0);
    }

    #[tokio::test]
    async fn existing_issue_is_same_project_and_fingerprint_wins() {
        let (_temp, db) = fixture().await;
        ingest(
            &db,
            "p",
            vec![draft("a", "first"), draft("b", "first")],
            author(),
            2,
        )
        .await
        .unwrap();
        let mut attachment = draft("c", "attached");
        attachment.existing_issue_uri = Some("cairn://p/proj/1".into());
        let links = ingest(&db, "p", vec![attachment], author(), 3)
            .await
            .unwrap();
        assert_eq!(links[0].issue_uri, "cairn://p/proj/1");
        assert!(!links[0].created);
        let mut same = draft("a", "second");
        same.existing_issue_uri = Some("cairn://p/proj/2".into());
        let links = ingest(&db, "p", vec![same], author(), 4).await.unwrap();
        assert_eq!(links[0].issue_uri, "cairn://p/proj/1");
        assert_eq!(count(&db, "issues").await, 2);
        assert_eq!(count(&db, "comments").await, 4);
    }
}

#[cfg(test)]
mod rate_tests {
    use super::*;

    #[tokio::test]
    async fn concurrent_host_rows_share_one_durable_creation_budget() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("rate.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','Project','proj','/tmp/repo',1,1);",
        )
        .await
        .unwrap();
        let drafts = |host: &str| {
            (0..8)
                .map(|n| IncidentDraft {
                    fingerprint: format!("{host}-{n}"),
                    identity: format!("test-{n}"),
                    signature: "sig".into(),
                    class: "failure".into(),
                    title: "Incident".into(),
                    body: "snapshot".into(),
                    owner_uri: None,
                    existing_issue_uri: None,
                    event_key: format!("{host}-event"),
                    observation_id: None,
                    observed_at: None,
                })
                .collect()
        };
        let author = || {
            cairn_core_base::issues::authorship::installation_machine_authorship("machine", 1)
                .unwrap()
        };
        let (a, b) = tokio::join!(
            ingest(&db, "p", drafts("host-a"), author(), 2),
            ingest(&db, "p", drafts("host-b"), author(), 2)
        );
        a.unwrap();
        b.unwrap();
        let issues = db
            .query_one("SELECT COUNT(*) FROM issues", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(issues, 10);
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 6);
        drain_pending(&db, 3).await.unwrap();
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 6);
        drain_pending(&db, 3602).await.unwrap();
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 0);
    }
}

#[cfg(test)]
mod boundary_tests {
    use super::*;

    #[tokio::test]
    async fn attachments_bypass_a_full_overflow_page_and_cross_project_hints_do_not_attach() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("boundaries.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','Project','proj','/tmp/repo',1,1),
                   ('other','w','Other','other','/tmp/other',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
             VALUES('external','other',1,'Existing','backlog','backlog','none',1,1);",
        ).await.unwrap();
        let author = || {
            cairn_core_base::issues::authorship::installation_machine_authorship("machine", 1)
                .unwrap()
        };
        let draft = |fingerprint: String, event: &str| IncidentDraft {
            fingerprint,
            identity: "test".into(),
            signature: "sig".into(),
            class: "failure".into(),
            title: "Incident".into(),
            body: "snapshot".into(),
            owner_uri: None,
            existing_issue_uri: None,
            event_key: event.into(),
            observation_id: None,
            observed_at: None,
        };
        let mut cross_project = draft("000".into(), "first");
        cross_project.existing_issue_uri = Some("cairn://p/other/1".into());
        let first = ingest(&db, "p", vec![cross_project], author(), 2)
            .await
            .unwrap();
        assert!(first[0].created);
        assert_eq!(first[0].issue_uri, "cairn://p/proj/1");
        ingest(
            &db,
            "p",
            (1..112)
                .map(|n| draft(format!("{n:03}"), "first"))
                .collect(),
            author(),
            3,
        )
        .await
        .unwrap();
        assert!(pending_status(&db, "p").await.unwrap().count > 100);
        let links = ingest(
            &db,
            "p",
            vec![draft("000".into(), "attachment")],
            author(),
            4,
        )
        .await
        .unwrap();
        assert_eq!(
            links,
            vec![IncidentLink {
                issue_uri: "cairn://p/proj/1".into(),
                created: false
            }]
        );
        let comments = db.query_one(
            "SELECT COUNT(*) FROM comments WHERE issue_id=(SELECT id FROM issues WHERE project_id='p' AND number=1)",
            (), |row|row.i64(0),
        ).await.unwrap();
        assert_eq!(comments, 2);
        for sql in [
            "UPDATE main_incident_evidence SET observation_id='changed'",
            "UPDATE main_incident_evidence SET issue_id='external' WHERE filed_at IS NOT NULL",
            "UPDATE main_incident_evidence SET comment_id='changed' WHERE filed_at IS NOT NULL",
            "UPDATE main_incidents SET issue_id='external'",
        ] {
            assert!(db.execute(sql, ()).await.is_err(), "{sql}");
        }
    }

    #[tokio::test]
    async fn merged_issue_recurrence_does_not_move_old_evidence() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("merged.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','Project','proj','/tmp/repo',1,1);",
        )
        .await
        .unwrap();
        let draft = |event: &str| IncidentDraft {
            fingerprint: "fp".into(),
            identity: "test".into(),
            signature: "sig".into(),
            class: "failure".into(),
            title: "Incident".into(),
            body: "saved output".into(),
            owner_uri: None,
            existing_issue_uri: None,
            event_key: event.into(),
            observation_id: Some("already-retained-away".into()),
            observed_at: None,
        };
        let author = || {
            cairn_core_base::issues::authorship::installation_machine_authorship("machine", 1)
                .unwrap()
        };
        ingest(&db, "p", vec![draft("first")], author(), 2)
            .await
            .unwrap();
        db.execute("UPDATE issues SET status='merged',merged_at=3", ())
            .await
            .unwrap();
        ingest(&db, "p", vec![draft("second")], author(), 4)
            .await
            .unwrap();
        let uris = db
            .query_all(
                "SELECT issue_uri,body FROM main_incident_evidence ORDER BY event_key",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(uris[0], ("cairn://p/proj/1".into(), "saved output".into()));
        assert_eq!(uris[1], ("cairn://p/proj/2".into(), "saved output".into()));
    }
}

/// A durable report source references canonical observations, never a second verdict.
#[derive(Debug, Clone)]
pub(super) struct SourceDraft {
    pub event_key: String,
    pub observation_id: Option<String>,
    pub check_name: String,
    pub platform: String,
    pub commit_sha: Option<String>,
    pub notify: Option<String>,
    pub lane_kind: Option<String>,
    pub cause_class: Option<String>,
    pub cause: Option<String>,
}

#[derive(Debug, Clone)]
pub(super) struct IncidentSource {
    pub project_id: String,
    pub draft: SourceDraft,
    pub created_at: i64,
}

/// For reports with no canonical observation (for example, a launch failure).
pub(super) async fn enqueue_source(
    db: &LocalDb,
    project_id: &str,
    draft: &SourceDraft,
    now: i64,
) -> DbResult<()> {
    db.execute(
        "INSERT INTO main_incident_sources
         (project_id,event_key,observation_id,check_name,platform,commit_sha,
          notify,lane_kind,cause_class,cause,created_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)
         ON CONFLICT(project_id,event_key) DO NOTHING",
        params![
            project_id,
            draft.event_key.as_str(),
            draft.observation_id.as_deref(),
            draft.check_name.as_str(),
            draft.platform.as_str(),
            draft.commit_sha.as_deref(),
            draft.notify.as_deref(),
            draft.lane_kind.as_deref(),
            draft.cause_class.as_deref(),
            draft.cause.as_deref(),
            now
        ],
    )
    .await?;
    Ok(())
}

const SOURCE_COLUMNS: &str = "project_id,event_key,observation_id,check_name,platform,commit_sha,
                notify,lane_kind,cause_class,cause,created_at";

fn source_row(row: &cairn_db::turso::Row) -> DbResult<IncidentSource> {
    Ok(IncidentSource {
        project_id: row.text(0)?,
        draft: SourceDraft {
            event_key: row.text(1)?,
            observation_id: row.opt_text(2)?,
            check_name: row.text(3)?,
            platform: row.text(4)?,
            commit_sha: row.opt_text(5)?,
            notify: row.opt_text(6)?,
            lane_kind: row.opt_text(7)?,
            cause_class: row.opt_text(8)?,
            cause: row.opt_text(9)?,
        },
        created_at: row.i64(10)?,
    })
}

/// Unacknowledged sources due for preparation at `now`: every one that is not
/// held for corroboration, and every held one whose wait has ended.
pub(super) async fn pending_sources(
    db: &LocalDb,
    limit: i64,
    now: i64,
) -> DbResult<Vec<IncidentSource>> {
    db.query_all(
        format!(
            "SELECT {SOURCE_COLUMNS} FROM main_incident_sources
             WHERE processed_at IS NULL AND (held_until IS NULL OR held_until<=?2)
             ORDER BY attempts,created_at,project_id,event_key LIMIT ?1"
        ),
        params![limit.clamp(1, 1000), now],
        source_row,
    )
    .await
}

/// The sources on one lane whose observations hold reds for corroboration,
/// oldest first: a new row on the lane may decide them.
pub(super) async fn held_sources(
    db: &LocalDb,
    project_id: &str,
    check: &str,
    platform: &str,
) -> DbResult<Vec<IncidentSource>> {
    db.query_all(
        format!(
            "SELECT {SOURCE_COLUMNS} FROM main_incident_sources
             WHERE processed_at IS NULL AND held_until IS NOT NULL
               AND project_id=?1 AND check_name=?2 AND platform=?3
             ORDER BY created_at,event_key LIMIT 50"
        ),
        params![project_id, check, platform],
        source_row,
    )
    .await
}

/// Leave a prepared source unacknowledged because its observation holds reds
/// for corroboration until `until` (Unix seconds). It is not a failure: no
/// attempt is counted, and the retention guard keeps the observation.
pub(super) async fn hold_source(
    db: &LocalDb,
    project_id: &str,
    event_key: &str,
    until: i64,
) -> DbResult<()> {
    db.execute(
        "UPDATE main_incident_sources SET held_until=?3,error=NULL
         WHERE project_id=?1 AND event_key=?2 AND processed_at IS NULL",
        params![project_id, event_key, until],
    )
    .await?;
    Ok(())
}

/// A source is acknowledged only after its evidence intents are durable.
/// Failure remains pending and records a visible retry reason; either way the
/// source is no longer held, so a failure is retried at once.
pub(super) async fn finish_source(
    db: &LocalDb,
    project_id: &str,
    event_key: &str,
    error: Option<String>,
    now: i64,
) -> DbResult<()> {
    db.execute(
        "UPDATE main_incident_sources SET processed_at=?3,error=?4,attempts=attempts+1,held_until=NULL
         WHERE project_id=?1 AND event_key=?2 AND processed_at IS NULL",
        params![
            project_id,
            event_key,
            if error.is_none() { Some(now) } else { None },
            error
        ],
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod retry_tests {
    use super::*;

    #[tokio::test]
    async fn stale_owner_does_not_starve_later_valid_intents() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("retry.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','Project','proj','/tmp/repo',1,1);",
        )
        .await
        .unwrap();
        let draft = |fp: &str, owner_uri| IncidentDraft {
            fingerprint: fp.into(),
            identity: "test".into(),
            signature: "sig".into(),
            class: "failure".into(),
            title: "Incident".into(),
            body: "saved snapshot".into(),
            owner_uri,
            existing_issue_uri: None,
            event_key: "event".into(),
            observation_id: None,
            observed_at: None,
        };
        let author =
            cairn_core_base::issues::authorship::installation_machine_authorship("machine", 1)
                .unwrap();
        let result = ingest(
            &db,
            "p",
            vec![
                draft("a-stale", Some("cairn://p/proj/9999".into())),
                draft("b-valid", None),
            ],
            author,
            2,
        )
        .await;
        assert!(result.is_err());
        let issues = db
            .query_one("SELECT COUNT(*) FROM issues", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(issues, 1, "a stale owner must not starve later valid work");
        assert_eq!(pending_status(&db, "p").await.unwrap().count, 1);
        let filed = db.query_one(
            "SELECT COUNT(*) FROM main_incident_evidence WHERE fingerprint='b-valid' AND filed_at IS NOT NULL",
            (),|row|row.i64(0),
        ).await.unwrap();
        assert_eq!(filed, 1);

        // Hinted but invalid work must not monopolize a full retry page.
        let bad = (0..100)
            .map(|n| {
                let mut bad = draft(&format!("bad-{n:03}"), Some("cairn://p/proj/9999".into()));
                bad.existing_issue_uri = Some("cairn://p/proj/9999".into());
                bad
            })
            .collect();
        let author = || {
            cairn_core_base::issues::authorship::installation_machine_authorship("machine", 1)
                .unwrap()
        };
        assert!(ingest(&db, "p", bad, author(), 3).await.is_err());
        assert!(
            ingest(&db, "p", vec![draft("z-unblocked", None)], author(), 4)
                .await
                .is_err()
        );
        let filed = db.query_one(
            "SELECT COUNT(*) FROM main_incident_evidence WHERE fingerprint='z-unblocked' AND filed_at IS NOT NULL",
            (),|row|row.i64(0),
        ).await.unwrap();
        assert_eq!(filed, 1, "attempt fairness outranks invalid hinted work");
    }
}

/// The bound names an operational failure, not permission to discard its source.
const SOURCE_STUCK_ATTEMPTS: i64 = 3;
const SOURCE_STUCK_AGE_S: i64 = 3600;
/// How long an unattempted source may be in flight before it counts as
/// backlog. Every lane's report prepares its own source moments after the
/// observation lands, so a report composed while another lane is finishing
/// would otherwise count that lane's source; healthy sources are acknowledged
/// within a few seconds, and a slow one rarely takes more than this.
pub(crate) const SOURCE_GRACE_S: i64 = 30;

#[derive(Debug)]
pub struct SourceHealth {
    /// Overdue for preparation: due (not held, or held past the end of its
    /// wait) and either already attempted or due for longer than
    /// [`SOURCE_GRACE_S`]. A source still in flight is not backlog.
    pub pending: i64,
    /// Waiting for corroboration ([`hold_source`]); not a failure.
    pub held_for_corroboration: i64,
    pub held_observations: i64,
    pub stuck: i64,
    examples: Vec<String>,
}

impl SourceHealth {
    /// Sources the cadence has failed to prepare: what a report should name.
    pub(crate) fn backlogged(&self) -> bool {
        self.pending > 0 || self.stuck > 0
    }

    /// A backlog, or reds waiting for corroboration: what retention should log.
    pub(crate) fn holds_anything(&self) -> bool {
        self.backlogged() || self.held_for_corroboration > 0
    }
}

impl std::fmt::Display for SourceHealth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "main incident preparation: {} pending source events overdue (already attempted, or unacknowledged past {}s)",
            self.pending, SOURCE_GRACE_S
        )?;
        if self.held_for_corroboration > 0 {
            write!(
                f,
                "; {} held for corroboration",
                self.held_for_corroboration
            )?;
        }
        write!(
            f,
            "; retention holds {} canonical observations until durable filing acknowledgement",
            self.held_observations
        )?;
        if self.stuck > 0 {
            write!(
                f,
                "; FAIL-TO-FILE: {} sources at {} attempts or {}s age",
                self.stuck, SOURCE_STUCK_ATTEMPTS, SOURCE_STUCK_AGE_S
            )?;
            for example in &self.examples {
                write!(f, "\n- {example}")?;
            }
            if self.stuck > self.examples.len() as i64 {
                write!(
                    f,
                    "\n- {} more stuck sources retained in main_incident_sources",
                    self.stuck - self.examples.len() as i64
                )?;
            }
        }
        Ok(())
    }
}

/// Incident-source health for `project` (every project when `None`). `own` is
/// the source of the report this health is printed beneath: that report
/// already says what became of it, so it is never counted as backlog.
pub async fn source_health(
    db: &LocalDb,
    project: Option<&str>,
    own: Option<&str>,
    now: i64,
) -> DbResult<SourceHealth> {
    // A held source is waiting, not failing: it is neither pending nor stuck
    // until its wait ends, and its age counts from then.
    let (pending, held_for_corroboration, held_observations, stuck) = db
        .query_one(
            "SELECT COALESCE(SUM(CASE WHEN (held_until IS NULL OR held_until<=?4)
                    AND (?5 IS NULL OR event_key<>?5)
                    AND (attempts>0 OR COALESCE(held_until,created_at)<=?6) THEN 1 ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN held_until>?4 THEN 1 ELSE 0 END),0),
                COUNT(DISTINCT observation_id),
                COALESCE(SUM(CASE WHEN (held_until IS NULL OR held_until<=?4)
                    AND (attempts>=?3 OR COALESCE(held_until,created_at)<=?2) THEN 1 ELSE 0 END),0)
         FROM main_incident_sources WHERE processed_at IS NULL AND (?1 IS NULL OR project_id=?1)",
            params![
                project,
                now - SOURCE_STUCK_AGE_S,
                SOURCE_STUCK_ATTEMPTS,
                now,
                own,
                now - SOURCE_GRACE_S
            ],
            |r| Ok((r.i64(0)?, r.i64(1)?, r.i64(2)?, r.i64(3)?)),
        )
        .await?;
    let examples = if stuck > 0 {
        db.query_all(
            "SELECT s.event_key,s.observation_id,s.attempts,s.created_at,s.error,
                    o.number,p.key
               FROM main_incident_sources s
               LEFT JOIN check_result_observations o ON o.id=s.observation_id
               LEFT JOIN projects p ON p.id=s.project_id
             WHERE s.processed_at IS NULL AND (?1 IS NULL OR s.project_id=?1)
               AND (s.held_until IS NULL OR s.held_until<=?4)
               AND (s.attempts>=?3 OR COALESCE(s.held_until,s.created_at)<=?2)
             ORDER BY s.created_at,s.project_id,s.event_key LIMIT 10",
            params![
                project,
                now - SOURCE_STUCK_AGE_S,
                SOURCE_STUCK_ATTEMPTS,
                now
            ],
            move |r| {
                let error = r.opt_text(4)?.unwrap_or_else(|| "pending delivery".into());
                let error: String = error.chars().take(200).collect();
                // The observation is cited by its number.
                let observation = match (r.opt_text(1)?, r.opt_i64(5)?, r.opt_text(6)?) {
                    (None, ..) => "none (row-less attempt)".to_string(),
                    (Some(_), Some(number), Some(key)) => {
                        cairn_uri::build_project_check_observation_uri(&key, number as u64)
                    }
                    (Some(_), Some(number), None) => format!("number {number}"),
                    (Some(_), None, _) => "none (unnumbered)".to_string(),
                };
                Ok(format!(
                    "source `{}`; held observation {observation}; attempts {}; age {}s; reason: {}",
                    r.text(0)?,
                    r.i64(2)?,
                    now.saturating_sub(r.i64(3)?),
                    error
                ))
            },
        )
        .await?
    } else {
        Vec::new()
    };
    Ok(SourceHealth {
        pending,
        held_for_corroboration,
        held_observations,
        stuck,
        examples,
    })
}

#[cfg(test)]
mod incident_health_tests {
    use super::*;

    #[tokio::test]
    async fn stuck_incident_delivery_reports_its_retention_hold_until_acknowledged() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("hold.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','Project','proj','/tmp/repo',1,1);
             INSERT INTO check_result_observations
               (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,cadence,output_tail)
               VALUES('held-red','p','commit','tree','rust-tests','input','env',1,'failed',0,0,1,1,1000,1,'main','raw failure');"
        ).await.unwrap();
        // In flight (created at 1, never attempted) is not backlog until the
        // grace ends, and the source's own report never counts it.
        let in_flight = source_health(&db, Some("p"), None, 1 + SOURCE_GRACE_S - 1)
            .await
            .unwrap();
        assert!(!in_flight.backlogged(), "{in_flight}");
        let overdue = source_health(&db, Some("p"), None, 1 + SOURCE_GRACE_S)
            .await
            .unwrap();
        assert_eq!((overdue.pending, overdue.stuck), (1, 0), "{overdue}");
        let own = source_health(
            &db,
            Some("p"),
            Some("observation:held-red"),
            1 + SOURCE_GRACE_S,
        )
        .await
        .unwrap();
        assert!(!own.backlogged(), "{own}");
        for _ in 0..SOURCE_STUCK_ATTEMPTS {
            finish_source(
                &db,
                "p",
                "observation:held-red",
                Some("injected repeated filing failure".into()),
                2,
            )
            .await
            .unwrap();
        }
        db.execute(
            "DELETE FROM check_result_observations WHERE id='held-red'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            db.query_one("SELECT COUNT(*) FROM check_result_observations", (), |r| r
                .i64(0))
                .await
                .unwrap(),
            1
        );
        // Attempted counts at once, whatever its age.
        let health = source_health(&db, Some("p"), None, 3).await.unwrap();
        assert_eq!(
            (health.pending, health.held_observations, health.stuck),
            (1, 1, 1)
        );
        finish_source(&db, "p", "observation:held-red", None, 4)
            .await
            .unwrap();
        db.execute(
            "DELETE FROM check_result_observations WHERE id='held-red'",
            (),
        )
        .await
        .unwrap();
        let health = source_health(&db, None, None, 5).await.unwrap();
        assert_eq!(
            (health.pending, health.held_observations, health.stuck),
            (0, 0, 0)
        );
        assert_eq!(
            db.query_one("SELECT COUNT(*) FROM check_result_observations", (), |r| r
                .i64(0))
                .await
                .unwrap(),
            0
        );
    }
}

#[cfg(test)]
mod filed_compile_observation_tests {
    use super::*;

    const URI: &str = "cairn://p/proj/check-observations/";

    async fn fixture() -> (tempfile::TempDir, LocalDb) {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("filed.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','Project','Proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
             VALUES('open-a','p',1,'A','active','active','none',1,1),
                   ('open-b','p',2,'B','active','active','none',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at,closed_at)
             VALUES('closed','p',3,'C','closed','active','none',1,1,2);",
        )
        .await
        .unwrap();
        (temp, db)
    }

    /// A failed compile observation; `number` must be given explicitly, since
    /// an insert without one is numbered by trigger.
    fn observation_sql(
        id: &str,
        number: i64,
        handle: Option<&str>,
        commit: &str,
        verdict: &str,
        ran_at: i64,
    ) -> String {
        let handle = handle.map_or("NULL".to_string(), |h| format!("'{h}'"));
        let exit = if verdict == "failed" { 101 } else { 0 };
        format!(
            "INSERT INTO check_result_observations
               (id,project_id,number,public_handle,commit_sha,tree_hash,check_name,input_hash,
                environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                result_schema_version,ran_at,duration_ms,cadence,output_tail,verdict_platform,
                compile_diagnostic_json)
             VALUES('{id}','p',{number},{handle},'{commit}','tree','rust-lint','{id}','env',{exit},
                '{verdict}',1,1,1,1,{ran_at},5,'branch','','linux',
                '{{\"kind\":\"failed\",\"command\":\"cargo check\"}}');"
        )
    }

    fn evidence_sql(event: &str, issue: &str, observation: &str) -> String {
        format!(
            "INSERT INTO main_incident_evidence(project_id,fingerprint,event_key,draft_json,body,
                observation_id,author_principal_json,appearance_snapshot_json,created_at,issue_id,
                issue_uri,generation,comment_id,filed_at)
             VALUES('p','compile','{event}','{{}}','','{observation}','{{}}','{{}}',1,'{issue}',
                'cairn://p/proj/1',1,'c',1);"
        )
    }

    async fn filed(db: &LocalDb, ancestry: &[&str]) -> DbResult<Vec<(String, String)>> {
        let ancestry = ancestry.iter().map(|c| c.to_string()).collect::<Vec<_>>();
        Ok(filed_compile_observations(db, "p", &ancestry)
            .await?
            .into_iter()
            .map(|o| (o.issue_id, o.id))
            .collect())
    }

    #[tokio::test]
    async fn evidence_resolves_every_address_form_the_join_did() {
        let (_temp, db) = fixture().await;
        let mut script = [
            observation_sql("raw", 1, None, "c1", "failed", 100),
            observation_sql("numbered", 7, None, "c1", "failed", 200),
            observation_sql("handled", 0, Some("h-1"), "c1", "failed", 300),
            observation_sql("bare", -1, None, "c1", "failed", 400),
            // Addressed by its number, so its handle is not its address.
            observation_sql("numbered-handle", 11, Some("h-2"), "c1", "failed", 500),
            observation_sql("off-chain", 8, None, "c9", "failed", 600),
            observation_sql("passed", 9, None, "c1", "passed", 700),
        ]
        .concat();
        for (event, issue, observation) in [
            ("e1", "open-a", "raw".to_string()),
            ("e2", "open-a", format!("{URI}7")),
            ("e3", "open-a", format!("{URI}h-1")),
            ("e4", "open-a", format!("{URI}bare")),
            ("e5", "open-a", format!("{URI}h-2")),
            ("e6", "open-a", format!("{URI}07")),
            ("e7", "open-a", format!("{URI}8")),
            ("e8", "open-a", format!("{URI}9")),
            (
                "e9",
                "open-a",
                "cairn://p/other/check-observations/7".to_string(),
            ),
            // A second issue and a duplicate row on the first share one lookup.
            ("e10", "open-b", format!("{URI}7")),
            ("e11", "open-a", format!("{URI}7")),
            ("e12", "open-b", "numbered".to_string()),
            ("e13", "closed", format!("{URI}11")),
        ] {
            script.push_str(&evidence_sql(event, issue, &observation));
        }
        db.execute_script(&script).await.unwrap();

        assert_eq!(
            filed(&db, &["c1", "c2"]).await.unwrap(),
            [
                ("open-a", "bare"),
                ("open-a", "handled"),
                ("open-a", "numbered"),
                ("open-b", "numbered"),
                ("open-a", "raw"),
            ]
            .map(|(i, o)| (i.to_string(), o.to_string()))
        );
        assert!(filed(&db, &[]).await.unwrap().is_empty());
        assert_eq!(
            filed(&db, &["c9"]).await.unwrap(),
            [("open-a".to_string(), "off-chain".to_string())]
        );
    }

    #[tokio::test]
    async fn resolved_incidents_hold_no_filed_evidence() {
        let (_temp, db) = fixture().await;
        db.execute_script(
            [
                observation_sql("raw", 1, None, "c1", "failed", 100),
                evidence_sql("e1", "closed", "raw"),
                evidence_sql("e2", "closed", &format!("{URI}1")),
            ]
            .concat(),
        )
        .await
        .unwrap();
        assert!(filed(&db, &["c1"]).await.unwrap().is_empty());
        let open = db
            .query_all(open_filed_evidence_sql(), params!["p"], |row| row.text(0))
            .await
            .unwrap();
        assert!(open.is_empty());
    }

    #[tokio::test]
    async fn more_than_the_advisory_bound_is_an_error() {
        let (_temp, db) = fixture().await;
        let mut script = String::new();
        for n in 1..=256 {
            script.push_str(&observation_sql(
                &format!("o{n}"),
                n,
                None,
                "c1",
                "failed",
                n,
            ));
            script.push_str(&evidence_sql(&format!("e{n}"), "open-a", &format!("o{n}")));
        }
        db.execute_script(&script).await.unwrap();
        assert_eq!(filed(&db, &["c1"]).await.unwrap().len(), 256);
        db.execute_script(evidence_sql("extra", "open-b", "o1"))
            .await
            .unwrap();
        let error = filed(&db, &["c1"]).await.unwrap_err();
        assert!(error.to_string().contains("advisory bound"), "{error}");
    }

    /// Every read that finds an issue by id beside its project seeks the
    /// primary key, never a project-prefixed index of `issues`.
    #[tokio::test]
    async fn every_issue_lookup_seeks_its_id() {
        use cairn_db::turso::Value;
        let (_temp, db) = fixture().await;
        let text = |v: &str| Value::Text(v.into());
        let reads: [(&str, String, Vec<Value>); 8] = [
            (
                "covering generation",
                COVERING_GENERATION_SQL.into(),
                vec![text("p"), text("fp"), Value::Integer(1)],
            ),
            (
                "identity owner",
                open_identity_incident_sql(),
                vec![text("p"), text("test-failure"), text("crate::t")],
            ),
            (
                "open repair",
                OPEN_REPAIR_SQL.into(),
                vec![
                    text("p"),
                    text("o"),
                    text("cairn://p/proj/check-observations/o"),
                ],
            ),
            ("filed evidence", open_filed_evidence_sql(), vec![text("p")]),
            (
                "compile owners",
                compile_incident_owners_sql(),
                vec![text("p"), text("open-a")],
            ),
            (
                "linked issue key",
                LINKED_ISSUE_KEY_SQL.into(),
                vec![text("open-a"), text("p")],
            ),
            (
                "legacy infrastructure owner",
                LEGACY_INFRASTRUCTURE_OWNER_SQL.into(),
                vec![text("p"), text("lane")],
            ),
            (
                "issue resolution",
                ISSUE_RESOLUTION_SQL.into(),
                vec![text("open-a"), text("p")],
            ),
        ];
        for (name, sql, binds) in reads {
            let plan = db
                .query_all(format!("EXPLAIN QUERY PLAN {sql}"), binds, |row| {
                    row.text(3)
                })
                .await
                .unwrap();
            assert!(
                plan.iter()
                    .any(|line| line.contains("sqlite_autoindex_issues_1 (id=?)")),
                "{name}: {plan:#?}"
            );
            assert!(
                !plan.iter().any(|line| line.contains("idx_issues_project")),
                "{name}: {plan:#?}"
            );
        }
    }

    #[tokio::test]
    async fn every_observation_lookup_seeks_a_unique_index() {
        let (_temp, db) = fixture().await;
        let plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {FILED_COMPILE_OBSERVATION_SQL}"),
                filed_observation_binds("p", "proj", &format!("{URI}7")),
                |row| row.text(3),
            )
            .await
            .unwrap();
        let lookups = plan
            .iter()
            .filter(|line| line.contains("check_result_observations"))
            .collect::<Vec<_>>();
        assert_eq!(lookups.len(), 4, "{plan:#?}");
        for line in lookups {
            assert!(
                line.starts_with("SEARCH")
                    && ["(id=?", "number=?", "public_handle=?"]
                        .iter()
                        .any(|seek| line.contains(seek)),
                "{plan:#?}"
            );
        }
    }
}
